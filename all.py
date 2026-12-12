"""Scheduled CFD history and daily comparison workbook."""

import argparse
import logging
from contextlib import closing
from datetime import datetime, timedelta
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace

import pandas as pd
import pytz
from openpyxl import load_workbook
from pandas import json_normalize

from config import get_gmail_config, scheduled_accounts
from cumulative_runs import (fetch_prices_with_audit, get_run_output_directory,
                             write_complete_historical_outputs)
from ig_cfd import CFDPool
from ig_store import Store, database, recorded_send, show_status
from monthly_report import send_gmail_with_attachments
from scheduled_history import collect_history


BASE_DIR = Path(__file__).resolve().parent
OUTPUT_ROOT_DIR = BASE_DIR / "outputs"
TEMPLATE_FILE = BASE_DIR / "IG变化率表格(英区).xlsx"
logger = logging.getLogger(__name__)

PRODUCT_SHEET_MAP = {
    "US500": "US_500_Cash_(USD1)",
    "HK50": "Hong_Kong_HS50_Cash_(USD1)",
    "NIKKEI(Japan225)": "Japan_225_Cash_(USD1)",
    "USD/JPY(Yen)": "USD_JPY",
    "USD/SGD": "USD_SGD",
    "UK100(FTSE英国)": "UK_100_Cash_(USD1)",
    "GBP/USD": "GBP_USD",
    "France40(CAC法国)": "France_40_Cash_(USD1)",
    "EUR/USD": "EUR_USD",
    "USD/INR": "USD_INR_(USD1_Mini_Contract)",
    "Germany40": "Germany_40_Cash_(USD1)",
    "USD/CNH": "USD_CNH",
    "USD/TWD": "USD_TWD_(USD1_Mini_Contract)",
    "Australia200": "Australia_200_Cash_(USD1)",
    "AUD/USD": "AUD_USD",
    "USDKRW": "USD_KRW_(USD1_Mini_Contract)",
    "USDMXN": "USD_MXN",
}

TIME_SHEETS = ["05时", "07时", "15时", "20时"]
CHANGE_SHEETS = ["05变化率", "07变化率", "15变化率", "20变化率"]

FILTER_1H_HOURS = {5, 7, 15, 19, 20}
FILTER_30MIN_TIMES = {"18:00", "18:30"}

TZ_BEIJING = pytz.timezone("Asia/Shanghai")
TZ_LONDON = pytz.timezone("Europe/London")
EPIC_TO_NAME = {
    "IX.D.SPTRD.IFMM.IP": "US 500 Cash ($1)",
    "IX.D.HANGSENG.IFU.IP": "Hong Kong HS50 Cash ($1)",
    "IX.D.NIKKEI.IFM.IP": "Japan 225 Cash ($1)",
    "CS.D.USDJPY.CFD.IP": "USD/JPY",
    "CS.D.USDSGD.CFD.IP": "USD/SGD",
    "IX.D.FTSE.IFMM.IP": "UK 100 Cash ($1)",
    "CS.D.GBPUSD.CFD.IP": "GBP/USD",
    "IX.D.CAC.IFMM.IP": "France 40 Cash ($1)",
    "CS.D.EURUSD.CFD.IP": "EUR/USD",
    "CS.D.USDINR.MINI.IP": "USD/INR ($1 Mini Contract)",
    "IX.D.DAX.IFMS.IP": "Germany 40 Cash ($1)",
    "CS.D.USDCNH.CFD.IP": "USD/CNH",
    "CS.D.USDTWD.MINI.IP": "USD/TWD ($1 Mini Contract)",
    "IX.D.ASX.IFMM.IP": "Australia 200 Cash ($1)",
    "CS.D.AUDUSD.CFD.IP": "AUD/USD",
    "CS.D.USDKRW.MINI.IP": "USD/KRW ($1 Mini Contract)",
    "CS.D.USDMXN.CFD.IP": "USD/MXN",
}


def safe_sheet_name(name: str) -> str:
    invalid_chars = r'\/:*?"<>|'
    for char in invalid_chars:
        name = name.replace(char, "_")
    return name[:31]


def safe_mid_prices(prices, version, account_timezone=None):
    """Compatibility formatter for the standalone one-point validation tools."""
    if len(prices) == 0:
        raise Exception("Historical price data not found")

    df = json_normalize(prices)

    if "snapshotTimeUTC" in df.columns:
        df = df.set_index("snapshotTimeUTC")
        df = df.drop(columns=["snapshotTime"], errors="ignore")
        df.index = pd.to_datetime(df.index, utc=True)
    elif "snapshotTime" in df.columns:
        df = df.set_index("snapshotTime")
        df.index = pd.to_datetime(df.index)
        if df.index.tz is None:
            if account_timezone is None:
                raise ValueError("snapshotTime requires the account timezone when snapshotTimeUTC is missing")
            df.index = df.index.tz_localize(account_timezone)
    else:
        raise ValueError("Historical prices have no timestamp field")

    df.index = df.index.tz_convert(TZ_LONDON).tz_localize(None)

    df.index.name = "DateTime (London)"

    # 计算中间价
    df["Close"] = df[["closePrice.bid", "closePrice.ask"]].apply(
        pd.to_numeric, errors="coerce").mean(axis=1, skipna=False)

    return df[["Close"]]


def fetch_data_by_resolution(ig_service, epic: str, resolution: str, start_date_str: str, end_date_str: str) -> pd.DataFrame:
    """按指定粒度抓取单个产品数据，并标注粒度（你的原逻辑）"""
    return fetch_prices_with_audit(
        ig_service, epic, resolution, start_date_str, end_date_str, safe_mid_prices, logger)


def parse_timestamp_label(label: str) -> datetime:
    """解析模板中的时间标签为datetime对象"""
    label = str(label).strip()
    date_part, time_part = label.split("-")
    date_obj = datetime.strptime(date_part.strip(), "%Y/%m/%d")

    time_str = time_part.split("时")[0]
    if ":" in time_str:
        hour_str, minute_str = time_str.split(":")
        hour = int(hour_str)
        minute = int(minute_str)
    else:
        hour = int(time_str)
        minute = 0

    return date_obj.replace(hour=hour, minute=minute, second=0, microsecond=0)


def get_scalar_close(df, ts) -> float:
    resolution = "30Min" if ts.hour == 18 and ts.minute in (0, 30) else "1h"
    rows = df.loc[(df.index == ts) & (df["Resolution"] == resolution)]
    values = pd.to_numeric(rows["Close"], errors="coerce").replace(
        [float("inf"), -float("inf")], float("nan")).dropna()
    if values.empty:
        raise KeyError("Missing valid {} price at {}".format(resolution, ts))
    return float(values.iloc[-1])


def update_template_dates_uk(template, output, uk_now):
    days = [(uk_now - timedelta(days=3 if uk_now.weekday() == 0 else 1)), uk_now]
    with closing(load_workbook(template)) as wb:
        for day, first in zip(days, (3, 9)):
            text = day.strftime("%Y/%m/%d")
            for title in TIME_SHEETS:
                for row in range(first, first + 6):
                    cell = wb[title].cell(row, 1)
                    parse_timestamp_label(cell.value)
                    cell.value = text + "-" + cell.value.split("-", 1)[1]
            for title in CHANGE_SHEETS:
                wb[title].cell(first, 1).value = text
        wb.save(output)


def filter_historical_data_full_to_template_times(input_excel_path, output_excel_path):
    df = pd.read_excel(input_excel_path, sheet_name="All_Full_Data",
                       index_col="DateTime (London)", parse_dates=["DateTime (London)"])
    hourly = (df.Resolution == "1h") & df.index.hour.isin(FILTER_1H_HOURS) & (df.index.minute == 0)
    half = (df.Resolution == "30Min") & df.index.strftime("%H:%M").isin(FILTER_30MIN_TIMES)
    filtered = df.loc[hourly | half]
    if filtered.empty:
        raise RuntimeError("No valid template prices")
    with pd.ExcelWriter(output_excel_path, engine="openpyxl") as writer:
        filtered.to_excel(writer, sheet_name="Filtered_Full_Data")
        for product, group in filtered.groupby("Product Name"):
            name = safe_sheet_name(product.replace("$", "USD").replace(" ", "_"))
            group.to_excel(writer, sheet_name=name)
    return output_excel_path


def fill_template_with_close_data(source_file, template_file, output_file):
    products = {}
    with pd.ExcelFile(source_file) as book:
        for header, sheet in PRODUCT_SHEET_MAP.items():
            if sheet in book.sheet_names:
                products[header] = book.parse(sheet, index_col="DateTime (London)",
                                              parse_dates=["DateTime (London)"])
    with closing(load_workbook(template_file)) as wb:
        for title in TIME_SHEETS:
            if title not in wb.sheetnames:
                continue
            sheet = wb[title]
            columns = [(cell.column, cell.value) for cell in sheet[1] if cell.value in PRODUCT_SHEET_MAP]
            for row in range(3, sheet.max_row + 1):
                label = sheet.cell(row, 1).value
                if not label or "时Close" not in str(label):
                    continue
                ts = parse_timestamp_label(label)
                if ts.hour == 18 and ts.minute in (0, 30):
                    ts = ts.replace(minute=30 - ts.minute)
                for column, header in columns:
                    try:
                        value = get_scalar_close(products[header], ts)
                    except KeyError:
                        value = None
                    sheet.cell(row, column).value = value
        wb.save(output_file)
    return output_file


def build_archive(store, end, root, pool, template):
    day = end.strftime("%Y%m%d")
    folder = Path(get_run_output_directory(str(root), end))
    final = folder / ("IG变化率_" + day + ".xlsx")
    if folder.exists():
        if final.is_file() and store.db.execute(
                "SELECT 1 FROM runs WHERE slot=? AND state='ready'", (store.slot,)).fetchone():
            return final
        raise RuntimeError("Refusing to overwrite existing archive: " + str(folder))
    folder.parent.mkdir(parents=True, exist_ok=True)
    uk = end.astimezone(TZ_LONDON)
    start = end - timedelta(days=4 if uk.weekday() == 0 else 2)
    job = SimpleNamespace(RUN_DATE=day, EPIC_TO_NAME=EPIC_TO_NAME, safe_sheet_name=safe_sheet_name)
    # Both archive scanners ignore this staging prefix until the atomic rename.
    with TemporaryDirectory(dir=str(root), prefix=".pending-") as pending:
        work = Path(pending)
        merged = collect_history(store, pool, EPIC_TO_NAME, start, end, work)
        _, _, full = write_complete_historical_outputs(job, merged, pending)
        updated = work / ("IG变化率_模版更新_" + day + ".xlsx")
        filtered = work / "All_Products_Full_1h_30min_filtered.xlsx"
        update_template_dates_uk(template, updated, uk)
        filter_historical_data_full_to_template_times(full, filtered)
        fill_template_with_close_data(filtered, updated, work / final.name)
        work.rename(folder)
    store.finish("ready")
    return final


def run_daily(end, send_email=True, root=OUTPUT_ROOT_DIR, template=TEMPLATE_FILE):
    import fcntl

    if end.tzinfo is None:
        raise ValueError("Expected an aware run time")
    end = end.astimezone(TZ_BEIJING).replace(second=0, microsecond=0)
    root = Path(root)
    if not Path(template).is_file():
        raise FileNotFoundError(template)
    with database(root) as db, (root / "state/daily.lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        store = Store(db, end)
        try:
            with closing(CFDPool(scheduled_accounts(), store)) as pool:
                final = build_archive(store, end, root, pool, template)
        except Exception as exc:
            store.finish("failed")
            store.event(None, "daily", type(exc).__name__)
            raise
        if send_email:
            config = get_gmail_config()
            recorded_send(db, "daily", store.slot, send_gmail_with_attachments,
                          send_usr=config.send_usr, send_pwd=config.send_pwd,
                          receive_usr_list=config.receive_usr_list, attachment_paths=[str(final)],
                          email_title="Excel数据附件 - {} - 变化率表格".format(end.strftime("%Y%m%d")),
                          content="附件为每日变化率表格，请查收。",
                          email_server=config.email_server, email_port=config.email_port)
        print("Daily report ready:", final)
        return final


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--no-email", action="store_true")
    parser.add_argument("--status", action="store_true", help="Show local run and SMTP history only")
    parser.add_argument("--at", help="Resume a Beijing slot YYYY-MM-DD HH:MM without sending mail")
    parser.add_argument("--output-root-dir", type=Path, default=OUTPUT_ROOT_DIR)
    args = parser.parse_args()
    if args.status:
        show_status(args.output_root_dir)
        return
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    end = datetime.now(TZ_BEIJING)
    if args.at:
        end = TZ_BEIJING.localize(datetime.strptime(args.at, "%Y-%m-%d %H:%M"))
    run_daily(end, not (args.no_email or args.at), args.output_root_dir)


if __name__ == "__main__":
    main()
