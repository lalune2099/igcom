"""Offline tests: use fake IG/SMTP and the actual daily Excel template."""

import os
import tempfile
import unittest
from contextlib import closing
from datetime import datetime, timedelta, timezone
from pathlib import Path
from unittest.mock import Mock, patch

import requests
from openpyxl import load_workbook

import all as app
from config import GmailConfig, IGAccount, scheduled_accounts
from ig_cfd import CFDPool, CFDSession, IGError, QUOTA
from ig_store import Store, database, recorded_send
from scheduled_history import normalize_bars


END = app.TZ_BEIJING.localize(datetime(2026, 12, 12, 5, 5))
START = END - timedelta(hours=3)
ACCOUNTS = {"ACCOUNT%d" % i: IGAccount("user%d" % i, "dummy", "dummy%d" % i)
            for i in range(1, 4)}


def bar(hour, minute, price):
    return {"snapshotTimeUTC": "2026-12-11T%02d:%02d:00" % (hour, minute),
            "closePrice": {"bid": price - 1, "ask": price + 1}}


def response(body, headers=None):
    result = Mock(status_code=200, headers=headers or {}, content=b"json")
    result.json.return_value = body
    return result


class ScheduledTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)

    def test_single_entry_scheduled_and_backfill_modes(self):
        with patch.object(app, "run_daily") as daily:
            with patch("sys.argv", ["all.py"]):
                app.main()
            self.assertTrue(daily.call_args.args[1])
            with patch("sys.argv", ["all.py", "--at", "2026-12-12 05:05"]):
                app.main()
            daily.assert_called_with(END, False, app.OUTPUT_ROOT_DIR)

    def test_profile_order(self):
        with patch.dict(os.environ, {}, clear=True), patch("config._load_dotenv_files"):
            for profile, account in ACCOUNTS.items():
                for key, value in vars(account).items():
                    os.environ["IG_" + profile + "_" + key.upper()] = value
            self.assertEqual(scheduled_accounts(), ACCOUNTS)
            os.environ["IG_PROFILES"] = "ACCOUNT2,ACCOUNT1"
            self.assertEqual(list(scheduled_accounts()), ["ACCOUNT2", "ACCOUNT1"])
            os.environ["IG_PROFILE"] = "ACCOUNT3"
            self.assertEqual(list(scheduled_accounts()), ["ACCOUNT3"])

    @patch("ig_cfd.time.sleep")
    def test_switch_verifies_tokens_and_local_window(self, sleep):
        client = CFDSession(ACCOUNTS["ACCOUNT1"])
        self.addCleanup(client.http.close)
        client.http.request = Mock(side_effect=[
            response({"currentAccountId": "s", "accountType": "SPREADBET"},
                     {"CST": "first", "X-SECURITY-TOKEN": "first"}),
            response({"accounts": [{"accountId": "c", "accountType": "CFD"}]}),
            response({}, {"CST": "new", "X-SECURITY-TOKEN": "new"}),
            response({"accountId": "c", "timezoneOffset": 0}),
            response({"prices": []})])
        client.login()
        client.history("EPIC", "30Min", START, END)
        calls = client.http.request.call_args_list
        self.assertEqual(calls[2].kwargs["json"], {"accountId": "c", "defaultAccount": False})
        self.assertEqual(client.http.headers["CST"], "new")
        self.assertEqual(client.http.headers["X-SECURITY-TOKEN"], "new")
        self.assertEqual(calls[-1].kwargs["params"]["to"], "2026-12-11T21:05:00")
        self.assertEqual(calls[-1].kwargs["params"]["resolution"], "MINUTE_30")

    def test_mismatched_session_cannot_request_prices(self):
        client = CFDSession(ACCOUNTS["ACCOUNT1"])
        self.addCleanup(client.http.close)
        client._request = Mock(side_effect=[{"currentAccountId": "a", "accountType": "CFD"},
                                            {"accountId": "b", "timezoneOffset": 0}])
        with self.assertRaises(IGError):
            client.login()
        with self.assertRaises(ValueError):
            client.history("EPIC", "1h", START, END)

    @patch("ig_cfd.time.sleep")
    def test_timeout_bounded_and_no_login_retry(self, sleep):
        client = CFDSession(ACCOUNTS["ACCOUNT1"])
        self.addCleanup(client.http.close)
        client.http.request = Mock(side_effect=requests.Timeout)
        with self.assertRaises(IGError):
            client.login()
        self.assertEqual(client.http.request.call_count, 1)
        client.zone = timezone.utc
        with self.assertRaises(IGError):
            client.history("EPIC", "1h", START, END)
        self.assertEqual(client.http.request.call_count, 4)

    def test_login_hold_and_history_quota_resume_same_request(self):
        docs, limited, good = Mock(), Mock(), Mock(zone=timezone.utc)
        docs.login.side_effect = IGError("service.security.authentication.failure-client-documents-required", 401)
        limited.history.side_effect = IGError(QUOTA, 403)
        good.history.return_value = ([bar(20, 0, 12)], {"remainingAllowance": 38, "allowanceExpiry": 300})
        with database(self.root) as db:
            store = Store(db, END)
            with closing(CFDPool(ACCOUNTS, store, Mock(side_effect=[docs, limited, good]))) as pool:
                self.assertEqual(pool.fetch("EPIC", "1h", START, END)[0], "ACCOUNT3")
            self.assertEqual(limited.history.call_args, good.history.call_args)
            for client in (docs, limited, good):
                client.close.assert_called_once()
            self.assertTrue(store.paused("ACCOUNT1", ACCOUNTS["ACCOUNT1"]))
            self.assertFalse(store.paused("ACCOUNT1", ACCOUNTS["ACCOUNT3"]))
            self.assertTrue(store.paused("ACCOUNT2", ACCOUNTS["ACCOUNT2"]))
            self.assertFalse(store.paused("ACCOUNT3", ACCOUNTS["ACCOUNT3"]))
            self.assertNotIn("dummy", "\n".join(db.iterdump()))

    def test_global_throttle_does_not_rotate(self):
        session = Mock()
        session.history.side_effect = IGError("HTTP-429", 429)
        factory = Mock(return_value=session)
        with database(self.root) as db, closing(CFDPool(ACCOUNTS, Store(db, END), factory)) as pool:
            with self.assertRaises(IGError):
                pool.fetch("EPIC", "1h", START, END)
        factory.assert_called_once()

    def test_off_grid_timestamp_or_invalid_quote_rejected(self):
        for row in (bar(20, 30, 10), bar(14, 0, 10), bar(20, 0, float("nan"))):
            with self.assertRaises(ValueError):
                normalize_bars([row], 0, START, END, "1h")

    def test_ig_rounded_first_bar_is_not_a_new_price(self):
        rows = [bar(18, 0, 10), bar(18, 30, 20)]
        bars = normalize_bars(rows, 8, START, END, "30Min")
        self.assertEqual(len(bars), 1)
        self.assertEqual(bars[0][1:], (19, 21))

    def test_reset_reenables_profile_and_preserves_quota_log(self):
        with database(self.root) as db:
            store = Store(db, END)
            with patch("ig_store.now", return_value=100):
                store.allowance("ACCOUNT2", ACCOUNTS["ACCOUNT2"],
                                {"remainingAllowance": 0, "totalAllowance": 10000, "allowanceExpiry": 20})
                self.assertTrue(store.paused("ACCOUNT2", ACCOUNTS["ACCOUNT2"]))
            with patch("ig_store.now", return_value=121):
                self.assertFalse(store.paused("ACCOUNT2", ACCOUNTS["ACCOUNT2"]))
            self.assertEqual(db.execute("SELECT remaining,reset_at FROM allowances").fetchone(), (0, 120))

    def test_all_products_resume_without_redownload_and_send_once(self):
        calls = []

        def fetch(epic, res, start, end):
            calls.append((epic, res))
            if len(calls) == 8:
                raise IGError("network-unavailable")
            rows = [bar(20, 0, 100)] if res == "1h" else [
                bar(18, 0, 20), bar(18, 30, 30), bar(20, 0, 500)]
            return "ACCOUNT2", 8, rows

        config = GmailConfig("sender", "dummy", ["recipient"])
        with patch.object(app, "scheduled_accounts", return_value=ACCOUNTS), \
                patch.object(app.CFDPool, "fetch", side_effect=fetch), \
                patch.object(app, "get_gmail_config", return_value=config), \
                patch.object(app, "send_gmail_with_attachments", return_value=True) as smtp:
            with self.assertRaises(IGError):
                app.run_daily(END, root=self.root)
            smtp.assert_not_called()
            self.assertFalse(list(self.root.rglob("*.xlsx")))
            final = app.run_daily(END, root=self.root)
            self.assertEqual(len(set(calls)), 34)
            self.assertEqual(len(calls), 35)
            self.assertEqual(calls[7], calls[8])
            with closing(load_workbook(final)) as wb:
                self.assertEqual(len(wb.sheetnames), 8)
                sheet = wb["20时"]
                self.assertEqual([sheet["B" + str(i)].value for i in (10, 11, 14)], [30, 20, 100])
                self.assertEqual(sheet["AV14"].value, 100)
                self.assertEqual(sheet["A14"].value, "2026/12/11-20时Close")
                self.assertEqual(len([cell for cell in sheet[14] if cell.value == 100]), 17)
            with self.assertRaisesRegex(RuntimeError, "already attempted"):
                app.run_daily(END + timedelta(seconds=5), root=self.root)
            smtp.assert_called_once()
            self.assertEqual(len(calls), 35)
        with database(self.root) as db:
            self.assertEqual(db.execute("SELECT count(*) FROM tasks").fetchone()[0], 34)
            self.assertEqual(db.execute("SELECT status FROM mail").fetchone()[0], "smtp_accepted")
        with patch("builtins.print") as output:
            app.show_status(self.root)
            self.assertIn("smtp_accepted", str(output.call_args_list))
            self.assertNotIn("dummy", str(output.call_args_list))

    def test_unconfirmed_mail_is_logged(self):
        with database(self.root) as db:
            with self.assertRaises(RuntimeError):
                recorded_send(db, "combined", 1, Mock(return_value=False), attachment_paths=["a", "b"])
            self.assertEqual(db.execute("SELECT status FROM mail").fetchone()[0], "failed_or_unconfirmed")
