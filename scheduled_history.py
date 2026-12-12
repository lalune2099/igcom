"""Collect independent CFD series, then build the existing Excel export from SQLite."""

import json
import logging
import math
from datetime import datetime, timedelta, timezone

import pandas as pd

from cumulative_runs import save_fetch_audit
from ig_cfd import RESOLUTIONS


def normalize_bars(raw, offset, start, end, resolution):
    zone = timezone(timedelta(hours=offset))
    period = 3600 if resolution == "1h" else 1800
    first = int(start.timestamp()) // period * period
    bars = {}
    in_range = 0
    for row in raw:
        text = row.get("snapshotTimeUTC") or row["snapshotTime"]
        stamp = datetime.fromisoformat(text.replace("/", "-").replace("Z", "+00:00"))
        if stamp.tzinfo is None:
            stamp = stamp.replace(tzinfo=timezone.utc if row.get("snapshotTimeUTC") else zone)
        utc = int(stamp.timestamp())
        if not first <= stamp.timestamp() <= end.timestamp() or utc % period or stamp.microsecond:
            raise ValueError("Price timestamp outside request or off resolution grid")
        # IG may include the candle straddling the requested lower bound.
        if stamp < start:
            continue
        in_range += 1
        close = row.get("closePrice") or {}
        bid, ask = close.get("bid"), close.get("ask")
        if all(isinstance(x, (float, int)) and math.isfinite(x) for x in (bid, ask)) and 0 < bid <= ask:
            bars[utc] = (utc, bid, ask)
    if in_range and not bars:
        raise ValueError("No valid bid/ask pairs")
    return list(bars.values())


def _frame(rows, products):
    df = pd.DataFrame(rows, columns=["slot", "Epic", "Resolution", "utc", "Bid", "Ask"])
    df = df.drop_duplicates(["Epic", "Resolution", "utc"], keep="last").copy()
    df["Close"] = (df.Bid + df.Ask) / 2
    df["Product Name"] = df.Epic.map(products)
    utc = pd.to_datetime(df.utc, unit="s", utc=True)
    df["DateTime (UTC)"] = utc.dt.tz_localize(None)
    df.index = pd.DatetimeIndex(utc).tz_convert("Europe/London").tz_localize(None)
    df.index.name = "DateTime (London)"
    return df[["Close", "Resolution", "Product Name", "Epic", "Bid", "Ask", "DateTime (UTC)"]].sort_index()


def collect_history(store, pool, products, lower, end, work):
    start = store.begin(lower, products)
    raw_dir = work / "api_raw"
    raw_dir.mkdir(parents=True, exist_ok=True)
    done = store.completed()
    status = []
    for epic in products:
        for resolution in RESOLUTIONS:
            key = (epic, resolution)
            if key not in done:
                profile, offset, raw = pool.fetch(epic, resolution, start, end)
                try:
                    bars = normalize_bars(raw, offset, start, end, resolution)
                except (KeyError, TypeError, ValueError) as exc:
                    store.event(profile, epic + "/" + resolution, "invalid-price-response")
                    raise RuntimeError("Invalid prices for {} {}".format(epic, resolution)) from exc
                store.checkpoint(epic, resolution, profile, offset, raw, bars)
                done[key] = (profile, offset, raw, len(bars))
            profile, offset, raw, count = done[key]
            zone = timezone(timedelta(hours=offset))
            state = "empty" if not count else ("ok" if count == len(raw) else "partial")
            if state != "ok":
                logging.warning("%s %s: %s (%d/%d valid)", epic, resolution, state, count, len(raw))
            status.append(dict(epic=epic, resolution=resolution, profile=profile,
                               account_timezone_offset_hours=offset, status=state,
                               request_from=start.astimezone(zone).isoformat(),
                               request_to=end.astimezone(zone).isoformat(),
                               received_points=len(raw), valid_points=count))
            (raw_dir / (epic + "_" + resolution + ".json")).write_text(json.dumps(raw), encoding="utf-8")
    (raw_dir / "fetch_status.json").write_text(json.dumps(status, indent=2), encoding="utf-8")
    metadata = {"account_type": "CFD", "start_utc": start.isoformat(),
                "end_utc": end.astimezone(timezone.utc).isoformat()}
    (raw_dir / "request_metadata.json").write_text(json.dumps(metadata, indent=2), encoding="utf-8")
    rows = [r for r in store.rows(lower) if r[1] in products]
    fresh = [r for r in rows if r[0] == store.slot]
    if not fresh:
        # Do not permanently checkpoint an all-empty response.
        with store.db:
            store.db.execute("DELETE FROM tasks WHERE slot=?", (store.slot,))
        raise RuntimeError("No valid new prices; refusing to send an old-only report")
    previous = [r for r in rows if r[0] != store.slot]
    save_fetch_audit(work, _frame(fresh, products), _frame(previous, products) if previous else None,
                     start, end)
    return _frame(rows, products)
