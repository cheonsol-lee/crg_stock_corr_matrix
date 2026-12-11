"""시세 적재 진입점."""

from __future__ import annotations

from pathlib import Path
from time import perf_counter

import pandas as pd

from crg_stock_corr_matrix.common.log import (
    PIPELINE_LOGGER,
    format_elapsed_hms,
    get_daily_log_path,
    setup_logging,
    with_daily_file_log,
)
from crg_stock_corr_matrix.config.settings import PROJECT_ROOT, load_project_env
from crg_stock_corr_matrix.pipeline.collection.stock_price import API_DATA_KRX, build_stock_price

load_project_env()
setup_logging()

DATA_DIR = PROJECT_ROOT / "data"


def save_stock_price_csv(
    df: pd.DataFrame,
    start_dt: str,
    end_dt: str,
    data_dir: Path = DATA_DIR,
) -> Path:
    """수집한 시세를 ``data/stock_price_{STOCK_START_DT}_{STOCK_END_DT}.csv`` 로 쓴다."""
    data_dir.mkdir(parents=True, exist_ok=True)
    path = data_dir / f"stock_price_{start_dt}_{end_dt}.csv"
    frame = df if df is not None else pd.DataFrame()
    frame.to_csv(path, index=False, encoding="utf-8-sig")
    return path


@with_daily_file_log
def run_stock_price(
    start_dt: str,
    end_dt: str,
    *,
    persist: bool = True,
) -> None:
    """개장일 시세를 ``source.stock_price`` 에 적재하고 기간 CSV로 남긴다."""
    start = str(start_dt or "").strip()
    end = str(end_dt or "").strip()
    if not start or not end:
        raise ValueError("STOCK_START_DT 와 STOCK_END_DT 를 입력하세요. 예: 20260901")

    log_path = get_daily_log_path()
    print(
        f"[stock_price 시작] start_dt={start} end_dt={end} persist={persist} "
        f"API={API_DATA_KRX} log={log_path}",
        flush=True,
    )
    PIPELINE_LOGGER.info(
        "stock_price 시작 start_dt=%s end_dt=%s persist=%s API=%s",
        start,
        end,
        persist,
        API_DATA_KRX,
    )
    started = perf_counter()
    df = build_stock_price(start, end, persist=persist)
    rows = 0 if df is None else len(df)
    csv_path = save_stock_price_csv(df, start, end)
    elapsed = format_elapsed_hms(perf_counter() - started)
    print(
        f"[stock_price 완료] rows={rows:,} csv={csv_path} "
        f"(총 실행시간: {elapsed})",
        flush=True,
    )
    PIPELINE_LOGGER.info(
        "stock_price 완료 rows=%s csv=%s elapsed=%s log=%s",
        f"{rows:,}",
        csv_path.name,
        elapsed,
        log_path.name,
    )
