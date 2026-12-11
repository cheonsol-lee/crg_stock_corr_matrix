"""전종목 수익률 상관 → ``data/stock_corr_matrix_{START_DATE}_{END_DATE}.csv``."""

from __future__ import annotations

from datetime import datetime
from pathlib import Path
from zoneinfo import ZoneInfo

import pandas as pd

from crg_stock_corr_matrix.config.settings import PROJECT_ROOT
from crg_stock_corr_matrix.pipeline.analysis.edge_relates_to import (
    calculate_return_corr_matrix,
    corr_matrices_to_long_df,
    stock_codes_from_price_df,
)
from crg_stock_corr_matrix.pipeline.collection.stock_price import clean_stock_price

METRIC_RETURN_CORR = "return_corr"
DATA_DIR = PROJECT_ROOT / "data"
CORR_LONG_COLUMNS = (
    "src_company_name",
    "dst_company_name",
    "src_company_id",
    "dst_company_id",
    "score",
    "metric_type",
    "collected_at",
)


def _date_token(value: str) -> str:
    """``YYYYMMDD`` 또는 ``YYYY-MM-DD`` 를 파일명용 ``YYYYMMDD`` 로 맞춘다."""
    text = str(value or "").strip().replace("-", "").replace(".", "").replace("/", "")
    if len(text) != 8 or not text.isdigit():
        raise ValueError(f"날짜는 YYYYMMDD 형식이어야 합니다: {value!r}")
    datetime.strptime(text, "%Y%m%d")
    return text


def _iso_date(token: str) -> str:
    return f"{token[:4]}-{token[4:6]}-{token[6:8]}"


def stock_price_csv_path(start_date: str, end_date: str, data_dir: Path = DATA_DIR) -> Path:
    start = _date_token(start_date)
    end = _date_token(end_date)
    return data_dir / f"stock_price_{start}_{end}.csv"


def stock_corr_matrix_csv_path(
    start_date: str,
    end_date: str,
    data_dir: Path = DATA_DIR,
) -> Path:
    start = _date_token(start_date)
    end = _date_token(end_date)
    return data_dir / f"stock_corr_matrix_{start}_{end}.csv"


def load_stock_price_csv(start_date: str, end_date: str) -> pd.DataFrame:
    """``data/stock_price_{START_DATE}_{END_DATE}.csv`` 를 읽는다."""
    path = stock_price_csv_path(start_date, end_date)
    if not path.is_file():
        raise FileNotFoundError(
            f"시세 파일이 없습니다: {path}. "
            f"data/stock_price_{_date_token(start_date)}_{_date_token(end_date)}.csv 가 필요합니다."
        )
    return pd.read_csv(path, dtype=str, encoding="utf-8-sig")


def build_corr_long_df(
    stock_price_df: pd.DataFrame,
    *,
    start_date: str,
    end_date: str,
) -> pd.DataFrame:
    """모든 종목의 수익률 상관(``return_corr``)만 long DataFrame으로 만든다."""
    all_stock_codes = stock_codes_from_price_df(stock_price_df)
    matrices = {
        METRIC_RETURN_CORR: calculate_return_corr_matrix(
            stock_price_df,
            stock_codes=all_stock_codes,
            start_date=start_date,
            end_date=end_date,
        ),
    }
    corr_long_df = corr_matrices_to_long_df(
        matrices,
        stock_price_df,
        stock_codes=all_stock_codes,
    )
    corr_long_df["collected_at"] = datetime.now(ZoneInfo("Asia/Seoul")).replace(
        tzinfo=None
    )
    return corr_long_df.loc[:, list(CORR_LONG_COLUMNS)]


def save_corr_long_csv(
    corr_long_df: pd.DataFrame,
    start_date: str,
    end_date: str,
    data_dir: Path = DATA_DIR,
) -> Path:
    """상관행렬 CSV를 쓴다.

    컬럼은 ``src_company_name``, ``dst_company_name``, ``src_company_id``,
    ``dst_company_id``, ``score``, ``metric_type``, ``collected_at`` 이다.
    """
    path = stock_corr_matrix_csv_path(start_date, end_date, data_dir)
    path.parent.mkdir(parents=True, exist_ok=True)
    frame = corr_long_df if corr_long_df is not None else pd.DataFrame()
    if frame.empty:
        pd.DataFrame(columns=list(CORR_LONG_COLUMNS)).to_csv(
            path, index=False, encoding="utf-8-sig"
        )
        return path

    missing = [column for column in CORR_LONG_COLUMNS if column not in frame.columns]
    if missing:
        raise ValueError(f"corr_long_df 필수 컬럼이 없습니다: {missing}")

    work = frame.loc[:, list(CORR_LONG_COLUMNS)].copy()
    text_columns = [
        column
        for column in CORR_LONG_COLUMNS
        if column not in {"score", "collected_at"}
    ]
    work[text_columns] = work[text_columns].fillna("")
    work["score"] = pd.to_numeric(work["score"], errors="coerce").fillna(0)
    work = work.drop_duplicates(
        subset=["src_company_id", "dst_company_id", "metric_type"],
        keep="last",
    )
    work.to_csv(path, index=False, encoding="utf-8-sig")
    return path


def run_stock_corr_matrix(start_date: str, end_date: str) -> pd.DataFrame:
    """``data/stock_price_{START_DATE}_{END_DATE}.csv`` 로 상관행렬 CSV를 만든다.

    ``start_date`` 와 ``end_date`` 는 모두 포함한다.
    """
    start_token = _date_token(start_date)
    end_token = _date_token(end_date)
    if start_token > end_token:
        raise ValueError(
            "START_DATE 는 END_DATE 보다 늦을 수 없습니다. "
            f"{start_token} > {end_token}"
        )
    start_iso = _iso_date(start_token)
    end_iso = _iso_date(end_token)
    price_path = stock_price_csv_path(start_token, end_token)
    print(
        f"[stock_corr_matrix 시작] start={start_token} end={end_token} "
        f"price_csv={price_path}",
        flush=True,
    )
    stock_price_df = clean_stock_price(load_stock_price_csv(start_token, end_token))
    corr_long_df = build_corr_long_df(
        stock_price_df,
        start_date=start_iso,
        end_date=end_iso,
    )
    csv_path = save_corr_long_csv(corr_long_df, start_token, end_token)
    print(
        f"[stock_corr_matrix 완료] rows={len(corr_long_df):,} csv={csv_path}",
        flush=True,
    )
    return corr_long_df
