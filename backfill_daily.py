# -*- coding: utf-8 -*-
"""
补跑缺失日期的数据。

默认只需要修改 BEIJING_TIME，然后运行：
    python3 backfill_daily.py
"""

import os
from datetime import datetime as RealDateTime
from datetime import timedelta, timezone
from typing import Optional


# 只改这里：填要模拟的北京时间，格式必须是 YYYY-MM-DD HH:MM:SS
BEIJING_TIME = "2026-08-18 02:05:00"

BEIJING_TIME_FORMAT = "%Y-%m-%d %H:%M:%S"


def _localize_datetime(naive_dt: RealDateTime, tzinfo) -> RealDateTime:
    if hasattr(tzinfo, "localize"):
        return tzinfo.localize(naive_dt)
    return naive_dt.replace(tzinfo=tzinfo)


def parse_beijing_time(value: str, tzinfo=None) -> RealDateTime:
    try:
        parsed = RealDateTime.strptime(value.strip(), BEIJING_TIME_FORMAT)
    except ValueError as exc:
        raise ValueError(
            "BEIJING_TIME must use format YYYY-MM-DD HH:MM:SS, "
            'for example "2026-05-09 04:05:00"'
        ) from exc

    if tzinfo is None:
        tzinfo = timezone(timedelta(hours=8))
    return _localize_datetime(parsed, tzinfo)


def run_backfill(beijing_time: Optional[str] = None) -> str:
    import all as job
    time_text = beijing_time or os.getenv("BACKFILL_BEIJING_TIME", BEIJING_TIME)
    simulated_beijing_time = parse_beijing_time(time_text, job.TZ_BEIJING)
    run_date = simulated_beijing_time.strftime("%Y%m%d")

    print("=" * 70)
    print("Backfill mode: email disabled")
    print("Script       : all.py")
    print(f"Beijing time : {simulated_beijing_time.strftime('%Y-%m-%d %H:%M:%S')}")
    print(f"Output date  : {run_date}")
    print("=" * 70)

    job.run_daily(simulated_beijing_time, send_email=False)
    return run_date


def main() -> None:
    run_backfill()


if __name__ == "__main__":
    main()
