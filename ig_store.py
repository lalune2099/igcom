"""SQLite history and audit log for the scheduled jobs (all database times UTC)."""

import hashlib
import json
import logging
import sqlite3
import time
from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path


SCHEMA = """
CREATE TABLE IF NOT EXISTS runs (
    slot INTEGER PRIMARY KEY, window_start INTEGER, fetch_start INTEGER, state TEXT,
    products TEXT, updated INTEGER);
CREATE TABLE IF NOT EXISTS tasks (
    slot INTEGER, epic TEXT, resolution TEXT, profile TEXT, offset_hours REAL,
    raw TEXT, points INTEGER, PRIMARY KEY (slot, epic, resolution));
CREATE TABLE IF NOT EXISTS prices (
    slot INTEGER, epic TEXT, resolution TEXT, utc INTEGER, bid REAL, ask REAL,
    PRIMARY KEY (slot, epic, resolution, utc));
CREATE INDEX IF NOT EXISTS prices_time ON prices(utc, slot);
CREATE TABLE IF NOT EXISTS accounts (
    identity TEXT PRIMARY KEY, profile TEXT, reason TEXT, resume_at INTEGER,
    remaining INTEGER, total INTEGER, checked INTEGER);
CREATE TABLE IF NOT EXISTS events (
    at INTEGER, slot INTEGER, profile TEXT, stage TEXT, detail TEXT);
CREATE TABLE IF NOT EXISTS allowances (
    at INTEGER, slot INTEGER, profile TEXT, remaining INTEGER, total INTEGER, reset_at INTEGER);
CREATE TABLE IF NOT EXISTS mail (
    id INTEGER PRIMARY KEY, at INTEGER, kind TEXT, slot INTEGER, files TEXT, status TEXT);
"""


@contextmanager
def database(root):
    path = Path(root) / "state"
    path.mkdir(mode=0o700, parents=True, exist_ok=True)
    db = sqlite3.connect(str(path / "ig.sqlite3"), timeout=15)
    try:
        db.executescript(SCHEMA)
        yield db
    finally:
        db.close()


def identity(account):
    # Reassigning an ACCOUNT number must not transfer the previous user's hold.
    return hashlib.sha256(account.username.casefold().encode()).hexdigest()


def now():
    return int(time.time())


class Store:
    def __init__(self, db, end):
        self.db = db
        self.slot = int(end.timestamp())

    def begin(self, window_start, products):
        db, slot = self.db, self.slot
        signature = json.dumps(sorted(products))
        lower = int(window_start.timestamp())
        row = db.execute("SELECT window_start, fetch_start, products FROM runs WHERE slot=?",
                         (slot,)).fetchone()
        if row:
            if row[2] != signature or row[0] != lower:
                raise RuntimeError("Different task already exists in this slot")
            start = row[1]
        else:
            previous = db.execute(
                "SELECT max(slot) FROM runs WHERE state='ready' AND products=? "
                "AND slot < ? AND slot > ? AND window_start <= ?",
                (signature, slot, lower, lower)).fetchone()[0]
            # Refresh open bars, including any time missed since the last successful run.
            start = max(lower, min(previous - 3600, slot - 3 * 3600)) if previous else lower
            with db:
                db.execute("INSERT INTO runs VALUES (?,?,?,?,?,?)",
                           (slot, lower, start, "fetching", signature, now()))
        return datetime.fromtimestamp(start, timezone.utc)

    def finish(self, state):
        with self.db:
            self.db.execute("UPDATE runs SET state=?, updated=? WHERE slot=? AND state!='ready'",
                            (state, now(), self.slot))

    def event(self, profile, stage, detail):
        with self.db:
            self.db.execute("INSERT INTO events VALUES (?,?,?,?,?)",
                            (now(), self.slot, profile, stage, detail))
        logging.log(logging.INFO if detail == "CFD" else logging.WARNING,
                    "%s %s: %s", profile, stage, detail)

    def paused(self, name, account):
        row = self.db.execute("SELECT reason,resume_at FROM accounts WHERE identity=?",
                              (identity(account),)).fetchone()
        if row and row[0] and (row[1] is None or row[1] > now()):
            self.event(name, "skip", row[0])
            return True
        return False

    def pause(self, name, account, reason, until=None):
        with self.db:
            self.db.execute("INSERT OR REPLACE INTO accounts VALUES (?,?,?,?,?,?,?)",
                            (identity(account), name, reason, until, None, None, now()))

    def exhausted(self, name, account):
        row = self.db.execute("SELECT resume_at FROM accounts WHERE identity=?",
                              (identity(account),)).fetchone()
        # A 403 without metadata does not tell us when IG will reset the allowance.
        until = row[0] if row and row[0] and row[0] > now() else now() + 3600
        self.pause(name, account, "historical-quota", until)

    def allowance(self, name, account, data):
        remaining, total = data.get("remainingAllowance"), data.get("totalAllowance")
        expiry = data.get("allowanceExpiry")
        until = now() + int(expiry) if expiry is not None else None
        reason = None
        if remaining == 0:
            reason = "historical-quota"
            until = until or now() + 3600
            self.event(name, "allowance", reason)
        with self.db:
            self.db.execute("INSERT OR REPLACE INTO accounts VALUES (?,?,?,?,?,?,?)",
                            (identity(account), name, reason, until, remaining, total, now()))
            self.db.execute("INSERT INTO allowances VALUES (?,?,?,?,?,?)",
                            (now(), self.slot, name, remaining, total, until))

    def checkpoint(self, epic, resolution, profile, offset, raw, bars):
        key = (self.slot, epic, resolution)
        with self.db:
            self.db.executemany("INSERT INTO prices VALUES (?,?,?,?,?,?)",
                                (key + bar for bar in bars))
            self.db.execute("INSERT INTO tasks VALUES (?,?,?,?,?,?,?)",
                            key + (profile, offset, json.dumps(raw), len(bars)))

    def completed(self):
        return {(epic, res): (profile, offset, json.loads(raw), points)
                for epic, res, profile, offset, raw, points in self.db.execute(
                    "SELECT epic,resolution,profile,offset_hours,raw,points FROM tasks WHERE slot=?",
                    (self.slot,))}

    def rows(self, start):
        return self.db.execute(
            "SELECT p.slot,p.epic,p.resolution,p.utc,p.bid,p.ask FROM prices p "
            "JOIN runs r ON r.slot=p.slot WHERE p.utc BETWEEN ? AND ? "
            "AND ((p.slot < ? AND r.state='ready') OR p.slot=?) ORDER BY p.slot",
            (int(start.timestamp()), self.slot, self.slot, self.slot)).fetchall()


def recorded_send(db, kind, slot, sender, **kwargs):
    """Persist intent before SMTP: after an ambiguous disconnect never retry automatically."""
    paths = json.dumps([Path(p).name for p in kwargs["attachment_paths"]], ensure_ascii=False)
    with db:
        if kind == "daily" and db.execute(
                "SELECT 1 FROM mail WHERE kind=? AND slot=?", (kind, slot)).fetchone():
            raise RuntimeError("Mail already attempted for this slot; check the mail log")
        ident = db.execute("INSERT INTO mail(at,kind,slot,files,status) VALUES (?,?,?,?,?)",
                           (now(), kind, slot, paths, "sending")).lastrowid
    status = "failed_or_unconfirmed"
    try:
        if not sender(**kwargs):
            raise RuntimeError("Email not fully confirmed; check SMTP logs before resending")
        status = "smtp_accepted"
    finally:
        with db:
            db.execute("UPDATE mail SET status=? WHERE id=?", (status, ident))


def show_status(root):
    path = (Path(root) / "state/ig.sqlite3").resolve()
    if not path.is_file():
        raise RuntimeError("No scheduled run database: " + str(path))
    queries = {
        "近期任务（北京时间、状态、完成请求数、有效点数）":
            """SELECT datetime(r.slot,'unixepoch','+8 hours'),r.state,count(t.epic),sum(t.points)
               FROM runs r LEFT JOIN tasks t ON r.slot=t.slot
               GROUP BY r.slot ORDER BY r.slot DESC LIMIT 10""",
        "账号上次记录（编号、检查时间、剩余、上限、暂停原因、预计重置或复查时间）":
            """SELECT profile,datetime(checked,'unixepoch','+8 hours'),remaining,total,reason,
                      datetime(resume_at,'unixepoch','+8 hours') FROM accounts ORDER BY checked DESC""",
        "近期事件（北京时间、账号、阶段、结果）":
            """SELECT datetime(at,'unixepoch','+8 hours'),profile,stage,detail
               FROM events ORDER BY rowid DESC LIMIT 20""",
        "邮件记录（北京时间、任务、状态、附件）":
            """SELECT datetime(at,'unixepoch','+8 hours'),kind,status,files
               FROM mail ORDER BY id DESC LIMIT 10""",
    }
    db = sqlite3.connect(path.as_uri() + "?mode=ro", uri=True)
    try:
        for title, sql in queries.items():
            print(title)
            for row in db.execute(sql):
                print(" | ".join("-" if item is None else str(item) for item in row))
    finally:
        db.close()
