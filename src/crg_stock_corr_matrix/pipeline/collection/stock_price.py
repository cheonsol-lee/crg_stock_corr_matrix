"""data.krx 전종목 시세 → ``source.stock_price``."""

from __future__ import annotations

import os
import time
from collections.abc import Sequence
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import numpy as np
import pandas as pd
import requests
from psycopg import sql
from tqdm import tqdm

from crg_stock_corr_matrix.config.settings import get_settings
from crg_stock_corr_matrix.db.setting.db_connection import (
    ensure_table_columns,
    source_schema,
    source_session,
    source_table_ident,
    table_exists,
)
from crg_stock_corr_matrix.db.setting.db_models import (
    STOCK_PRICE_COLUMN_TYPES,
    STOCK_PRICE_TABLE,
)
from crg_stock_corr_matrix.common.log import PIPELINE_LOGGER, log_elapsed

DATA_KRX_JSON_URL = "https://data.krx.co.kr/comm/bldAttendant/getJsonData.cmd"
DATA_KRX_QUOTE_BLD = "dbms/MDC/STAT/standard/MDCSTAT01501"
DATA_KRX_INDEX_BLD = "dbms/MDC/STAT/standard/MDCSTAT00301"
DATA_KRX_MKT_ID = "ALL"  # STK=KOSPI, KSQ=KOSDAQ, KNX=KONEX, ALL=전 시장
# KOSPI 종합지수. pykrx 티커 1001 = indIdx 1 + indIdx2 001
KOSPI_INDEX_IND_IDX = "1"
KOSPI_INDEX_IND_IDX2 = "001"
DATA_KRX_LOGIN_PAGE = "https://data.krx.co.kr/contents/MDC/COMS/client/MDCCOMS001.cmd"
DATA_KRX_LOGIN_JSP = "https://data.krx.co.kr/contents/MDC/COMS/client/view/login.jsp?site=mdc"
DATA_KRX_LOGIN_URL = "https://data.krx.co.kr/contents/MDC/COMS/client/MDCCOMS001D1.cmd"
DATA_KRX_USER_AGENT = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
    "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
)
API_DATA_KRX = "data.krx API"
_NUMERIC_DB_COLUMNS = {
    "close_price",
    "open_price",
    "high_price",
    "low_price",
    "trade_volume",
    "trade_value",
    "change_rate",
    "market_cap",
    "listed_shares",
}
_data_krx_session: requests.Session | None = None
_announced_api: str | None = None

KRX_TO_DB_COLUMNS: dict[str, str] = {
    "BAS_DD": "base_dt",
    "ISU_CD": "stock_code",
    "ISU_NM": "stock_name",
    "MKT_NM": "market_name",
    "TDD_CLSPRC": "close_price",
    "TDD_OPNPRC": "open_price",
    "TDD_HGPRC": "high_price",
    "TDD_LWPRC": "low_price",
    "ACC_TRDVOL": "trade_volume",
    "ACC_TRDVAL": "trade_value",
    "FLUC_RT": "change_rate",
    "MKTCAP": "market_cap",
    "LIST_SHRS": "listed_shares",
}

STOCK_PRICE_COLUMNS = (
    "base_dt",
    "stock_code",
    "stock_name",
    "market_name",
    "close_price",
    "open_price",
    "high_price",
    "low_price",
    "trade_volume",
    "trade_value",
    "change_rate",
    "market_cap",
    "listed_shares",
    "collected_at",
)


def _as_text(value: object, *, strip_comma: bool = False) -> str:
    if value is None:
        return ""
    if isinstance(value, float) and pd.isna(value):
        return ""
    text = str(value).strip()
    if text.lower() in {"nan", "none", "null"}:
        return ""
    if strip_comma:
        text = text.replace(",", "")
    return text


def _parse_ymd(value: object) -> date:
    text = _as_text(value).replace(".", "").replace("-", "").replace("/", "")
    if len(text) != 8 or not text.isdigit():
        raise ValueError(f"날짜는 YYYYMMDD 형식이어야 합니다: {value!r}")
    return date(int(text[:4]), int(text[4:6]), int(text[6:8]))


def _format_ymd(value: date) -> str:
    return value.strftime("%Y%m%d")


def _announce_api(source: str, *, detail: str = "") -> None:
    """실제로 쓰기 시작한 API를 콘솔·로그에 한 번만 표기한다."""
    global _announced_api
    label = f"{source} ({detail})" if detail else source
    if _announced_api == source:
        return
    PIPELINE_LOGGER.info("API 호출: %s", label)
    print(f"[stock_price API] {label}", flush=True)
    _announced_api = source


def _ssl_verify() -> bool:
    return bool(get_settings().llm_verify_ssl)


def _data_krx_credentials() -> tuple[str, str]:
    settings = get_settings()
    login_id = str(settings.krx_id or os.getenv("KRX_ID", "")).strip()
    login_pw = str(settings.krx_pw or os.getenv("KRX_PW", "")).strip()
    return login_id, login_pw


def _login_data_krx(session: requests.Session, *, timeout: float) -> None:
    login_id, login_pw = _data_krx_credentials()
    if not login_id or not login_pw:
        raise PermissionError(
            "data.krx.co.kr 로그인이 필요합니다. .env 에 KRX_ID/KRX_PW 를 넣으세요."
        )
    headers = {"User-Agent": DATA_KRX_USER_AGENT}
    session.get(DATA_KRX_LOGIN_PAGE, headers=headers, timeout=timeout)
    session.get(
        DATA_KRX_LOGIN_JSP,
        headers={**headers, "Referer": DATA_KRX_LOGIN_PAGE},
        timeout=timeout,
    )
    payload = {
        "mbrNm": "",
        "telNo": "",
        "di": "",
        "certType": "",
        "mbrId": login_id,
        "pw": login_pw,
    }
    login_headers = {**headers, "Referer": DATA_KRX_LOGIN_PAGE}
    response = session.post(
        DATA_KRX_LOGIN_URL, data=payload, headers=login_headers, timeout=timeout
    )
    response.raise_for_status()
    data = response.json()
    error_code = str(data.get("_error_code") or "")
    if error_code == "CD010":
        raise PermissionError(
            "KRX 정보데이터시스템 비밀번호 변경이 필요합니다. "
            "https://data.krx.co.kr 에서 변경한 뒤 다시 실행하세요."
        )
    if error_code == "CD011":
        payload["skipDup"] = "Y"
        response = session.post(
            DATA_KRX_LOGIN_URL, data=payload, headers=login_headers, timeout=timeout
        )
        response.raise_for_status()
        data = response.json()
        error_code = str(data.get("_error_code") or "")
    if error_code != "CD001":
        raise PermissionError(
            "data.krx.co.kr 로그인에 실패했습니다. KRX_ID/KRX_PW 를 확인하세요."
        )


def _get_data_krx_session(*, timeout: float) -> requests.Session:
    global _data_krx_session
    if _data_krx_session is not None:
        return _data_krx_session
    session = requests.Session()
    session.verify = _ssl_verify()
    _login_data_krx(session, timeout=min(timeout, 30.0))
    _data_krx_session = session
    PIPELINE_LOGGER.info("[%s] 로그인 완료", API_DATA_KRX)
    return session


def _data_krx_row_to_record(row: dict, bas_dd: str) -> dict:
    stock_code = _as_text(row.get("ISU_SRT_CD")) or _as_text(row.get("ISU_CD"))
    return {
        "BAS_DD": bas_dd,
        "ISU_CD": stock_code,
        "ISU_NM": _as_text(row.get("ISU_ABBRV") or row.get("ISU_NM")),
        "MKT_NM": _as_text(row.get("MKT_NM")),
        "TDD_CLSPRC": _as_text(row.get("TDD_CLSPRC"), strip_comma=True),
        "TDD_OPNPRC": _as_text(row.get("TDD_OPNPRC"), strip_comma=True),
        "TDD_HGPRC": _as_text(row.get("TDD_HGPRC"), strip_comma=True),
        "TDD_LWPRC": _as_text(row.get("TDD_LWPRC"), strip_comma=True),
        "ACC_TRDVOL": _as_text(row.get("ACC_TRDVOL"), strip_comma=True),
        "ACC_TRDVAL": _as_text(row.get("ACC_TRDVAL"), strip_comma=True),
        "FLUC_RT": _as_text(row.get("FLUC_RT"), strip_comma=True),
        "MKTCAP": _as_text(row.get("MKTCAP"), strip_comma=True),
        "LIST_SHRS": _as_text(row.get("LIST_SHRS"), strip_comma=True),
    }


def _fetch_data_krx_stock_daily(bas_dd: str, *, timeout: float) -> list[dict]:
    global _data_krx_session
    session = _get_data_krx_session(timeout=timeout)
    headers = {
        "User-Agent": DATA_KRX_USER_AGENT,
        "Referer": "https://data.krx.co.kr/contents/MDC/MDI/outerLoader/index.cmd",
        "X-Requested-With": "XMLHttpRequest",
    }
    payload = {
        "bld": DATA_KRX_QUOTE_BLD,
        "mktId": DATA_KRX_MKT_ID,
        "trdDd": bas_dd,
    }
    last_error: Exception | None = None
    for attempt in range(3):
        try:
            response = session.post(
                DATA_KRX_JSON_URL,
                headers=headers,
                data=payload,
                timeout=timeout,
            )
            if response.status_code in {401, 403} or (response.text or "").strip() == "LOGOUT":
                _data_krx_session = None
                session = _get_data_krx_session(timeout=timeout)
                response = session.post(
                    DATA_KRX_JSON_URL,
                    headers=headers,
                    data=payload,
                    timeout=timeout,
                )
            if response.status_code in {429, 500, 502, 503, 504} and attempt < 2:
                time.sleep(1.5 * (attempt + 1))
                continue
            response.raise_for_status()
            data = response.json()
            rows = data.get("OutBlock_1")
            if rows is None:
                return []
            if not isinstance(rows, list):
                raise RuntimeError("data.krx OutBlock_1 이 배열이 아닙니다.")
            return [
                _data_krx_row_to_record(row, bas_dd)
                for row in rows
                if isinstance(row, dict)
            ]
        except PermissionError:
            raise
        except (requests.RequestException, ValueError) as exc:
            last_error = exc
            if attempt < 2:
                time.sleep(1.5 * (attempt + 1))
                continue
            raise
    raise RuntimeError(f"data.krx 시세 호출 실패({bas_dd}): {last_error}")


def fetch_krx_stock_daily(bas_dd: str, *, timeout: float = 60.0) -> list[dict]:
    """전 시장 일별 시세를 한 기준일자로 호출한다."""
    bas_dd = _format_ymd(_parse_ymd(bas_dd))
    _announce_api(API_DATA_KRX, detail=f"MDCSTAT01501/{DATA_KRX_MKT_ID}")
    return _fetch_data_krx_stock_daily(bas_dd, timeout=timeout)


def iter_krx_session_dates(start_dt: str, end_dt: str) -> list[str]:
    """주말(토·일)을 제외한 개장 후보일(YYYYMMDD) 목록.

    공휴일·임시 휴장은 API 응답이 비면 호출 측에서 건너뛴다.
    """
    start = _parse_ymd(start_dt)
    end = _parse_ymd(end_dt)
    if end < start:
        raise ValueError(f"종료일이 시작일보다 앞입니다: {start_dt} ~ {end_dt}")
    days = pd.bdate_range(start=start, end=end, freq="B")
    return [_format_ymd(d.date()) for d in days]


def krx_rows_to_stock_price_df(
    rows: list[dict],
    *,
    collected_at: str | None = None,
) -> pd.DataFrame:
    """KRX ``OutBlock_1`` 행을 ``stock_price`` 컬럼으로 변환한다."""
    stamp = collected_at or datetime.now(timezone.utc).isoformat()
    records: list[dict[str, str]] = []
    for row in rows:
        record = {
            db_col: _as_text(row.get(krx_col), strip_comma=db_col in _NUMERIC_DB_COLUMNS)
            for krx_col, db_col in KRX_TO_DB_COLUMNS.items()
        }
        if not record["base_dt"] or not record["stock_code"]:
            continue
        record["collected_at"] = stamp
        records.append(record)
    if not records:
        return pd.DataFrame(columns=list(STOCK_PRICE_COLUMNS))
    return pd.DataFrame(records, columns=list(STOCK_PRICE_COLUMNS))


def persist_stock_price(df: pd.DataFrame, *, quiet: bool = False) -> int:
    """``DB_SCHEMA_1.stock_price`` 에 일별 시세를 upsert 한다.

    PK ``(stock_code, base_dt)`` 가 있으면 나머지 컬럼을 갱신한다.
    """
    if df is None or df.empty:
        return 0

    missing = [col for col in ("base_dt", "stock_code") if col not in df.columns]
    if missing:
        raise ValueError(f"stock_price 필수 컬럼이 없습니다: {missing}")

    work = df.copy()
    for col in STOCK_PRICE_COLUMNS:
        if col not in work.columns:
            work[col] = ""
        work[col] = work[col].map(
            lambda v: ""
            if v is None or (isinstance(v, float) and pd.isna(v))
            else str(v)
        )
    work = work.loc[
        work["base_dt"].str.strip().ne("") & work["stock_code"].str.strip().ne("")
    ]
    if work.empty:
        return 0
    work = work.drop_duplicates(subset=["stock_code", "base_dt"], keep="last")
    rows = [
        tuple(row)
        for row in work[list(STOCK_PRICE_COLUMNS)].itertuples(index=False, name=None)
    ]

    insert_columns = sql.SQL(", ").join(sql.Identifier(c) for c in STOCK_PRICE_COLUMNS)
    values_placeholders = sql.SQL(", ").join(
        sql.Placeholder() for _ in STOCK_PRICE_COLUMNS
    )
    update_assignments = sql.SQL(", ").join(
        sql.SQL("{} = EXCLUDED.{}").format(sql.Identifier(col), sql.Identifier(col))
        for col in STOCK_PRICE_COLUMNS
        if col not in {"stock_code", "base_dt"}
    )
    insert_query = sql.SQL(
        """
        INSERT INTO {table} ({columns})
        VALUES ({values})
        ON CONFLICT (stock_code, base_dt) DO UPDATE SET {updates}
        """
    ).format(
        table=source_table_ident(STOCK_PRICE_TABLE),
        columns=insert_columns,
        values=values_placeholders,
        updates=update_assignments,
    )

    with source_session() as conn:
        with conn.cursor() as cur:
            if not table_exists(cur, STOCK_PRICE_TABLE):
                raise RuntimeError(
                    f"{source_schema()}.{STOCK_PRICE_TABLE} 테이블이 없습니다. "
                    "scripts/run/create_ddl_tables.py 에서 stock_price 를 실행하세요."
                )
            ensure_table_columns(cur, STOCK_PRICE_TABLE, STOCK_PRICE_COLUMN_TYPES)
            cur.executemany(insert_query, rows)
        conn.commit()

    if not quiet:
        PIPELINE_LOGGER.info(
            "stock_price 저장 완료: %s rows (schema=%s)",
            len(rows),
            source_schema(),
        )
    return len(rows)


def load_stock_price() -> pd.DataFrame:
    """``DB_SCHEMA_1.stock_price`` 전 행을 DataFrame으로 조회한다."""
    expected_columns = list(STOCK_PRICE_COLUMNS)
    with source_session() as conn:
        with conn.cursor() as cur:
            if not table_exists(cur, STOCK_PRICE_TABLE):
                return pd.DataFrame(columns=expected_columns)
            select_list = sql.SQL(", ").join(
                sql.Identifier(column) for column in expected_columns
            )
            cur.execute(
                sql.SQL(
                    "SELECT {columns} FROM {table} ORDER BY base_dt, stock_code"
                ).format(
                    columns=select_list,
                    table=source_table_ident(STOCK_PRICE_TABLE),
                )
            )
            rows = cur.fetchall()
            column_names = [description.name for description in cur.description]
        conn.commit()
    return pd.DataFrame(rows, columns=column_names)


def load_stock_price_closes(
    *,
    start_date: str | None = None,
    lookback_days: int = 21,
) -> pd.DataFrame:
    """상관 계산용 ``stock_code``, ``base_dt``, ``close_price`` 만 조회한다."""
    columns = ["stock_code", "base_dt", "close_price"]
    where = [
        sql.SQL("close_price IS NOT NULL"),
        sql.SQL("BTRIM(close_price) <> ''"),
        sql.SQL("BTRIM(close_price) <> '-'"),
    ]
    params: list[Any] = []
    if start_date:
        ts = pd.Timestamp(start_date) - pd.Timedelta(days=max(int(lookback_days), 0))
        where.append(sql.SQL("(base_dt >= %s OR base_dt >= %s)"))
        params.extend([ts.strftime("%Y%m%d"), ts.strftime("%Y-%m-%d")])
    query = sql.SQL("SELECT {cols} FROM {table} WHERE {where}").format(
        cols=sql.SQL(", ").join(sql.Identifier(col) for col in columns),
        table=source_table_ident(STOCK_PRICE_TABLE),
        where=sql.SQL(" AND ").join(where),
    )
    with source_session() as conn:
        with conn.cursor() as cur:
            if not table_exists(cur, STOCK_PRICE_TABLE):
                return pd.DataFrame(columns=columns)
            cur.execute(query, params)
            rows = cur.fetchall()
        conn.commit()
    if not rows:
        return pd.DataFrame(columns=columns)
    return pd.DataFrame.from_records(rows, columns=columns)


def _fetch_data_krx_index_daily(
    start_ymd: str,
    end_ymd: str,
    *,
    ind_idx: str,
    ind_idx2: str,
    timeout: float,
) -> list[dict]:
    """지수 일별 시세(``MDCSTAT00301``)를 조회한다. ``end_ymd`` 는 포함한다."""
    global _data_krx_session
    session = _get_data_krx_session(timeout=timeout)
    headers = {
        "User-Agent": DATA_KRX_USER_AGENT,
        "Referer": "https://data.krx.co.kr/contents/MDC/MDI/outerLoader/index.cmd",
        "X-Requested-With": "XMLHttpRequest",
    }
    payload = {
        "bld": DATA_KRX_INDEX_BLD,
        "locale": "ko_KR",
        "indIdx": ind_idx,
        "indIdx2": ind_idx2,
        "strtDd": start_ymd,
        "endDd": end_ymd,
        "share": "1",
        "money": "1",
        "csvxls_isNo": "false",
    }
    last_error: Exception | None = None
    for attempt in range(3):
        try:
            response = session.post(
                DATA_KRX_JSON_URL,
                headers=headers,
                data=payload,
                timeout=timeout,
            )
            if response.status_code in {401, 403} or (response.text or "").strip() == "LOGOUT":
                _data_krx_session = None
                session = _get_data_krx_session(timeout=timeout)
                response = session.post(
                    DATA_KRX_JSON_URL,
                    headers=headers,
                    data=payload,
                    timeout=timeout,
                )
            if response.status_code in {429, 500, 502, 503, 504} and attempt < 2:
                time.sleep(1.5 * (attempt + 1))
                continue
            response.raise_for_status()
            data = response.json()
            rows = data.get("output")
            if rows is None:
                rows = data.get("OutBlock_1")
            if rows is None:
                return []
            if not isinstance(rows, list):
                raise RuntimeError("data.krx 지수 시세가 배열이 아닙니다.")
            return [row for row in rows if isinstance(row, dict)]
        except PermissionError:
            raise
        except (requests.RequestException, ValueError) as exc:
            last_error = exc
            if attempt < 2:
                time.sleep(1.5 * (attempt + 1))
                continue
            raise
    raise RuntimeError(f"data.krx 지수 시세 호출 실패({start_ymd}~{end_ymd}): {last_error}")


def load_kospi(
    start: str = "2026-02-20",
    end: str | None = None,
    ticker: str = "^KS11",
) -> pd.DataFrame:
    """data.krx로 KOSPI 종합지수 일별 종가를 조회한다.

    ``end`` 는 종료일을 포함하지 않는다. 반환은 ``Date`` 인덱스와 ``Close`` 컬럼이다.
    ``ticker`` 는 ``^KS11`` 또는 ``1001`` (KOSPI 종합지수)만 받는다.
    """
    if ticker not in {"^KS11", "1001"}:
        raise ValueError(f"KOSPI 종합지수만 조회합니다: {ticker!r}")
    start_day = _parse_ymd(start)
    if end is None:
        end_day = date.today()
    else:
        end_day = _parse_ymd(end) - timedelta(days=1)
    if end_day < start_day:
        raise ValueError(
            "KOSPI 조회 종료일이 시작일보다 앞입니다. "
            f"{_format_ymd(start_day)} ~ {_format_ymd(end_day)}"
        )
    start_ymd = _format_ymd(start_day)
    end_ymd = _format_ymd(end_day)
    _announce_api(API_DATA_KRX, detail="MDCSTAT00301/KOSPI")
    rows = _fetch_data_krx_index_daily(
        start_ymd,
        end_ymd,
        ind_idx=KOSPI_INDEX_IND_IDX,
        ind_idx2=KOSPI_INDEX_IND_IDX2,
        timeout=60.0,
    )
    if not rows:
        raise ValueError(
            "KOSPI 지수 데이터를 조회하지 못했습니다. "
            f"({start_ymd}~{end_ymd})"
        )
    kospi_df = pd.DataFrame(rows)
    kospi_df["Date"] = pd.to_datetime(kospi_df["TRD_DD"], errors="coerce")
    kospi_df["Close"] = pd.to_numeric(
        kospi_df["CLSPRC_IDX"].map(lambda value: _as_text(value, strip_comma=True)),
        errors="coerce",
    )
    kospi_df = (
        kospi_df.dropna(subset=["Date", "Close"])
        .sort_values("Date")
        .drop_duplicates(subset=["Date"], keep="last")
        .set_index("Date")
    )
    kospi_df.index.name = "Date"
    kospi_df = kospi_df.loc[:, ["Close"]]
    if kospi_df.empty:
        raise ValueError(
            "KOSPI 지수 데이터를 조회하지 못했습니다. "
            f"({start_ymd}~{end_ymd})"
        )
    print(f"kospi_df shape={kospi_df.shape}", flush=True)
    return kospi_df


def load_stock_price_existing_base_dts(base_dts: list[str] | None = None) -> set[str]:
    """``stock_price`` 에 이미 행이 있는 ``base_dt`` (YYYYMMDD) 집합."""
    wanted: list[str] = []
    for value in base_dts or []:
        try:
            wanted.append(_format_ymd(_parse_ymd(value)))
        except ValueError:
            continue
    wanted = list(dict.fromkeys(wanted))
    with source_session() as conn:
        with conn.cursor() as cur:
            if not table_exists(cur, STOCK_PRICE_TABLE):
                return set()
            if wanted:
                variants = list(
                    dict.fromkeys(
                        wanted
                        + [f"{day[:4]}-{day[4:6]}-{day[6:8]}" for day in wanted]
                    )
                )
                cur.execute(
                    sql.SQL(
                        "SELECT DISTINCT base_dt FROM {} WHERE base_dt = ANY(%s)"
                    ).format(source_table_ident(STOCK_PRICE_TABLE)),
                    (variants,),
                )
            else:
                cur.execute(
                    sql.SQL("SELECT DISTINCT base_dt FROM {}").format(
                        source_table_ident(STOCK_PRICE_TABLE)
                    )
                )
            rows = cur.fetchall()
        conn.commit()
    existing: set[str] = set()
    for row in rows:
        try:
            existing.add(_format_ymd(_parse_ymd(row[0])))
        except ValueError:
            continue
    return existing


def build_stock_price(
    start_dt: str,
    end_dt: str,
    *,
    persist: bool = True,
    sleep_seconds: float = 0.2,
) -> pd.DataFrame:
    """시작일~종료일의 개장일 시세를 수집하고 ``source.stock_price`` 에 적재한다."""
    session_dates = iter_krx_session_dates(start_dt, end_dt)
    if not session_dates:
        PIPELINE_LOGGER.info("개장 후보일이 없습니다: %s ~ %s", start_dt, end_dt)
        return pd.DataFrame(columns=list(STOCK_PRICE_COLUMNS))

    existing_dates: set[str] = set()
    if persist:
        existing_dates = load_stock_price_existing_base_dts(session_dates)

    PIPELINE_LOGGER.info(
        "stock_price 수집 시작: %s ~ %s days=%s existing=%s persist=%s api=%s",
        start_dt,
        end_dt,
        len(session_dates),
        len(existing_dates),
        persist,
        API_DATA_KRX,
    )
    frames: list[pd.DataFrame] = []
    skipped_holidays = 0
    skipped_existing = 0
    progress = tqdm(
        session_dates,
        desc="stock_price",
        unit="day",
        dynamic_ncols=True,
    )
    for bas_dd in progress:
        progress.set_postfix_str(bas_dd, refresh=True)
        if persist and bas_dd in existing_dates:
            skipped_existing += 1
            progress.set_postfix_str(f"{bas_dd} exists", refresh=True)
            PIPELINE_LOGGER.info("[%s] %s: 이미 저장됨 — 건너뜀", API_DATA_KRX, bas_dd)
            continue
        rows = fetch_krx_stock_daily(bas_dd)
        day_df = krx_rows_to_stock_price_df(rows)
        if day_df.empty:
            skipped_holidays += 1
            progress.set_postfix_str(f"{API_DATA_KRX} | {bas_dd} skip", refresh=True)
            PIPELINE_LOGGER.info(
                "[%s] %s: 휴장 또는 데이터 없음 — 건너뜀", API_DATA_KRX, bas_dd
            )
            continue
        if persist:
            persist_stock_price(day_df, quiet=True)
        frames.append(day_df)
        progress.set_postfix_str(
            f"{API_DATA_KRX} | {bas_dd} {len(day_df):,}건", refresh=True
        )
        PIPELINE_LOGGER.info(
            "[%s] %s: %s건 적재", API_DATA_KRX, bas_dd, f"{len(day_df):,}"
        )
        if sleep_seconds > 0:
            time.sleep(sleep_seconds)

    out = (
        pd.concat(frames, ignore_index=True)
        if frames
        else pd.DataFrame(columns=list(STOCK_PRICE_COLUMNS))
    )
    PIPELINE_LOGGER.info(
        "stock_price 수집 완료: api=%s days=%s rows=%s existing_skipped=%s "
        "holidays_skipped=%s persist=%s",
        API_DATA_KRX,
        len(frames),
        f"{len(out):,}",
        skipped_existing,
        skipped_holidays,
        persist,
    )
    return out


DEFAULT_PRICE_START_DATE = "2026-03-02"


def _as_stock_codes(stock_codes: Sequence[str] | None) -> list[str] | None:
    if stock_codes is None:
        return None
    return [str(code).zfill(6) for code in dict.fromkeys(stock_codes)]


def _wide_close_prices(
    stock_price_df: pd.DataFrame,
    *,
    stock_codes: Sequence[str] | None = None,
    start_date: str = DEFAULT_PRICE_START_DATE,
    end_date: str | None = None,
) -> pd.DataFrame:
    """종가 시계열을 ``base_dt`` × ``stock_code`` wide DataFrame으로 만든다."""
    required = {"base_dt", "stock_code", "close_price"}
    missing = required - set(stock_price_df.columns)
    if missing:
        raise ValueError(f"필수 컬럼이 없습니다: {sorted(missing)}")

    df = stock_price_df.copy()
    df["base_dt"] = pd.to_datetime(df["base_dt"], errors="coerce")
    df["stock_code"] = df["stock_code"].astype(str).str.zfill(6)
    df["close_price"] = pd.to_numeric(df["close_price"], errors="coerce")
    df = df.dropna(subset=["base_dt", "stock_code", "close_price"])
    df = df[df["base_dt"] >= pd.to_datetime(start_date)]
    if end_date is not None:
        df = df[df["base_dt"] <= pd.to_datetime(end_date)]

    codes = _as_stock_codes(stock_codes)
    if codes is not None:
        df = df[df["stock_code"].isin(codes)]

    price_df = (
        df.pivot_table(
            index="base_dt",
            columns="stock_code",
            values="close_price",
            aggfunc="last",
        )
        .sort_index()
        .dropna(axis=1, how="all")
        .dropna(how="all")
    )
    if price_df.empty:
        raise ValueError("분석할 주가 데이터가 없습니다.")

    if codes is not None:
        available = [code for code in codes if code in price_df.columns]
        missing_codes = [code for code in codes if code not in price_df.columns]
        if missing_codes:
            print("데이터가 존재하지 않는 종목:", missing_codes, flush=True)
        if not available:
            raise ValueError("선택한 종목의 주가 데이터가 없습니다.")
        price_df = price_df[available]
    return price_df


def _stock_name_map(stock_price_df: pd.DataFrame) -> dict[str, str]:
    if "stock_name" not in stock_price_df.columns:
        return {}
    names = stock_price_df.loc[
        stock_price_df["stock_name"].notna(),
        ["stock_code", "stock_name"],
    ].copy()
    names["stock_code"] = names["stock_code"].astype(str).str.zfill(6)
    names["stock_name"] = names["stock_name"].astype(str).str.strip()
    return (
        names.drop_duplicates("stock_code", keep="last")
        .set_index("stock_code")["stock_name"]
        .to_dict()
    )


def _legend_label(code: str, name_map: dict[str, str]) -> str:
    name = name_map.get(code)
    return f"{code} {name}" if name else code


def _axis_stock_names(
    codes: Sequence[object],
    name_map: dict[str, str],
) -> list[str]:
    """축 라벨용 종목명. 이름이 없거나 중복이면 코드를 함께 붙인다."""
    labels: list[str] = []
    used: set[str] = set()
    for raw in codes:
        code = str(raw).zfill(6)
        name = name_map.get(code) or code
        if name in used:
            name = f"{name} ({code})"
        used.add(name)
        labels.append(name)
    return labels


def get_normalized_stock_prices(
    stock_price_df: pd.DataFrame,
    stock_codes: Sequence[str] | None = None,
    start_date: str = DEFAULT_PRICE_START_DATE,
    end_date: str | None = None,
    base_value: float = 100,
) -> pd.DataFrame:
    """종가 시계열을 기간 내 첫 유효 가격 기준으로 정규화한다."""
    price_df = _wide_close_prices(
        stock_price_df,
        stock_codes=stock_codes,
        start_date=start_date,
        end_date=end_date,
    )
    first_prices = price_df.bfill().iloc[0]
    return price_df.divide(first_prices).multiply(base_value)


def setup_korean_matplotlib_font() -> str:
    """Nanum Gothic을 matplotlib 기본 폰트로 등록한다."""
    from matplotlib import font_manager, rcParams

    candidates = [
        Path.home() / "AppData/Local/Microsoft/Windows/Fonts/NanumGothic.ttf",
        Path(r"C:\Windows\Fonts\NanumGothic.ttf"),
    ]
    font_path = next((path for path in candidates if path.is_file()), None)
    if font_path is None:
        raise FileNotFoundError(
            "Nanum Gothic 폰트(NanumGothic.ttf)를 찾지 못했습니다. "
            r"%LOCALAPPDATA%\Microsoft\Windows\Fonts 또는 C:\Windows\Fonts 를 확인하세요."
        )
    font_manager.fontManager.addfont(str(font_path))
    font_name = font_manager.FontProperties(fname=str(font_path)).get_name()
    rcParams["font.family"] = "NanumGothic"
    rcParams["font.sans-serif"] = ["NanumGothic", font_name, "Nanum Gothic", "DejaVu Sans"]
    rcParams["axes.unicode_minus"] = False
    return "NanumGothic"


def plot_stock_prices(
    stock_price_df: pd.DataFrame,
    stock_codes: Sequence[str],
    kospi_df: pd.DataFrame | None = None,
    start_date: str = DEFAULT_PRICE_START_DATE,
    end_date: str | None = None,
    scale: str | None = "normalize",
    figsize: tuple[float, float] = (22.0, 7.0),
) -> pd.DataFrame:
    """여러 종목 종가 추이를 seaborn 선형 그래프로 그린다.

    ``kospi_df``가 있으면 왼쪽 축은 종목 정규화 주가, 오른쪽 축은 KOSPI 원지수를 사용한다.
    """
    import matplotlib.dates as mdates
    import matplotlib.pyplot as plt
    import seaborn as sns

    if not stock_codes:
        raise ValueError("stock_codes에 최소 1개의 종목 코드가 필요합니다.")
    if scale not in {None, "normalize", "minmax"}:
        raise ValueError("scale은 None, 'normalize', 'minmax' 중 하나여야 합니다.")

    price_df = _wide_close_prices(
        stock_price_df,
        stock_codes=stock_codes,
        start_date=start_date,
        end_date=end_date,
    )
    kospi_label = "KOSPI"
    kospi_color = "#111827"
    kospi_raw: pd.Series | None = None
    if kospi_df is not None:
        kospi_close = _kospi_close_series(kospi_df)
        kospi_close = kospi_close[kospi_close.index >= pd.to_datetime(start_date)]
        if end_date is not None:
            kospi_close = kospi_close[kospi_close.index <= pd.to_datetime(end_date)]
        aligned = kospi_close.reindex(price_df.index)
        if aligned.notna().sum() == 0:
            print("KOSPI와 겹치는 날짜가 없어 지수 시계열을 그리지 않습니다.", flush=True)
        else:
            kospi_raw = aligned

    plot_df = price_df.copy()
    if scale == "normalize":
        first_prices = plot_df.bfill().iloc[0]
        plot_df = plot_df.divide(first_prices).multiply(100)
        ylabel = "정규화 주가 (시작일 = 100)"
        scale_name = "시작가 = 100"
        baseline = 100.0
    elif scale == "minmax":
        ranges = (plot_df.max() - plot_df.min()).replace(0, np.nan)
        plot_df = (plot_df - plot_df.min()) / ranges
        ylabel = "Min-Max 스케일 (0 ~ 1)"
        scale_name = "Min-Max"
        baseline = None
    else:
        ylabel = "종가"
        scale_name = "종가"
        baseline = None

    name_map = _stock_name_map(stock_price_df)
    labels = [_legend_label(str(code), name_map) for code in plot_df.columns]
    palette = sns.color_palette("husl", n_colors=max(len(labels), 1))
    stock_long = (
        plot_df.set_axis(labels, axis=1)
        .rename_axis("base_dt")
        .reset_index()
        .melt(id_vars="base_dt", var_name="종목", value_name="price")
        .dropna(subset=["price"])
    )
    if kospi_raw is None:
        kospi_long = pd.DataFrame(columns=["base_dt", "종목", "price"])
    else:
        kospi_long = (
            kospi_raw.rename("price")
            .rename_axis("base_dt")
            .reset_index()
            .assign(**{"종목": kospi_label})
            .dropna(subset=["price"])
        )
    use_twin_axis = not kospi_long.empty

    sns.set_theme(
        style="whitegrid",
        context="notebook",
        rc={
            "axes.titlesize": 16,
            "axes.titleweight": "bold",
            "axes.labelsize": 12,
            "axes.labelcolor": "#344054",
            "axes.edgecolor": "#d0d5dd",
            "axes.facecolor": "#f8fafc",
            "figure.facecolor": "white",
            "grid.color": "#e4e7ec",
            "grid.linestyle": "--",
            "xtick.color": "#475467",
            "ytick.color": "#475467",
            "legend.frameon": False,
        },
    )
    setup_korean_matplotlib_font()

    fig, ax = plt.subplots(figsize=figsize)
    sns.lineplot(
        data=stock_long,
        x="base_dt",
        y="price",
        hue="종목",
        hue_order=labels,
        palette=palette,
        linewidth=2.6,
        estimator=None,
        errorbar=None,
        legend=False,
        ax=ax,
        zorder=3,
    )
    last_points = (
        stock_long.sort_values("base_dt")
        .groupby("종목", sort=False, as_index=False)
        .last()
    )
    sns.scatterplot(
        data=last_points,
        x="base_dt",
        y="price",
        hue="종목",
        hue_order=labels,
        palette=palette,
        s=72,
        legend=False,
        zorder=4,
        edgecolor="white",
        linewidth=1.1,
        ax=ax,
    )
    kospi_ax = ax
    if use_twin_axis:
        kospi_ax = ax.twinx()
        kospi_ax.set_ylabel("KOSPI 지수", color=kospi_color)
        kospi_ax.tick_params(axis="y", colors=kospi_color)
        kospi_ax.spines["right"].set_color(kospi_color)
        kospi_ax.grid(False)
        sns.lineplot(
            data=kospi_long,
            x="base_dt",
            y="price",
            color=kospi_color,
            linewidth=2.4,
            linestyle="--",
            estimator=None,
            errorbar=None,
            legend=False,
            ax=kospi_ax,
            zorder=5,
        )
        last_kospi = kospi_long.sort_values("base_dt").iloc[-1]
        kospi_ax.scatter(
            [last_kospi["base_dt"]],
            [last_kospi["price"]],
            s=72,
            color=kospi_color,
            zorder=6,
            edgecolor="white",
            linewidth=1.1,
        )
    if baseline is not None:
        ax.axhline(
            y=baseline,
            color="#98a2b3",
            linestyle="--",
            linewidth=1.1,
            zorder=1,
        )
    elif scale == "minmax":
        ax.axhline(y=0, color="#d0d5dd", linestyle="--", linewidth=0.9, zorder=1)
        ax.axhline(y=1, color="#d0d5dd", linestyle="--", linewidth=0.9, zorder=1)

    handles = [
        plt.Line2D(
            [0],
            [0],
            color=palette[index],
            linewidth=2.6,
            marker="o",
            markersize=7,
            markerfacecolor=palette[index],
            markeredgecolor="white",
            markeredgewidth=1.0,
            label=label,
        )
        for index, label in enumerate(labels)
    ]
    if use_twin_axis:
        handles.append(
            plt.Line2D(
                [0],
                [0],
                color=kospi_color,
                linewidth=2.4,
                linestyle="--",
                marker="o",
                markersize=7,
                markerfacecolor=kospi_color,
                markeredgecolor="white",
                markeredgewidth=1.0,
                label=kospi_label,
            )
        )
    ax.legend(
        handles=handles,
        title="종목 / 지수" if use_twin_axis else "종목",
        loc="upper left",
        frameon=False,
        labelspacing=0.7,
    )
    comparison_title = "종목·KOSPI 비교" if use_twin_axis else "종목 주가 비교"
    ax.set_title(f"{comparison_title}  ·  {scale_name}", pad=14)
    ax.set_xlabel("날짜")
    ax.set_ylabel(ylabel)
    ax.xaxis.set_major_locator(mdates.AutoDateLocator())
    locator = ax.xaxis.get_major_locator()
    ax.xaxis.set_major_formatter(mdates.ConciseDateFormatter(locator))
    sns.despine(ax=ax, right=not use_twin_axis, offset=4, trim=False)
    if use_twin_axis:
        kospi_ax.spines["top"].set_visible(False)
    fig.tight_layout()
    plt.show()
    return plot_df


def _filter_by_date(
    df: pd.DataFrame,
    *,
    start_date: str | None,
    end_date: str | None,
) -> pd.DataFrame:
    if start_date is not None:
        df = df[df["base_dt"] >= pd.to_datetime(start_date)]
    if end_date is not None:
        df = df[df["base_dt"] <= pd.to_datetime(end_date)]
    return df


def _prepare_kospi_close_df(kospi_df: pd.DataFrame) -> pd.DataFrame:
    """KOSPI DataFrame에서 ``base_dt``, ``kospi_close`` 를 추출한다."""
    df = kospi_df.copy()
    if isinstance(df.columns, pd.MultiIndex):
        df.columns = df.columns.get_level_values(0)
    if "base_dt" not in df.columns:
        df = df.reset_index()
        if "Date" in df.columns:
            df = df.rename(columns={"Date": "base_dt"})
        elif "index" in df.columns:
            df = df.rename(columns={"index": "base_dt"})
        elif "Datetime" in df.columns:
            df = df.rename(columns={"Datetime": "base_dt"})
    close_col = next(
        (name for name in ("Close", "close", "kospi_close") if name in df.columns),
        None,
    )
    if close_col is None:
        raise ValueError(
            f"kospi_df에서 Close 컬럼을 찾을 수 없습니다. columns={df.columns.tolist()}"
        )
    df = df[["base_dt", close_col]].copy().rename(columns={close_col: "kospi_close"})
    if isinstance(df["kospi_close"], pd.DataFrame):
        df["kospi_close"] = df["kospi_close"].iloc[:, 0]
    df["base_dt"] = pd.to_datetime(df["base_dt"], errors="coerce")
    if getattr(df["base_dt"].dt, "tz", None) is not None:
        df["base_dt"] = df["base_dt"].dt.tz_convert("UTC").dt.tz_localize(None)
    df["base_dt"] = df["base_dt"].dt.normalize()
    df["kospi_close"] = pd.to_numeric(df["kospi_close"], errors="coerce")
    return (
        df.dropna(subset=["base_dt", "kospi_close"])
        .sort_values("base_dt")
        .reset_index(drop=True)
    )


def _kospi_close_series(kospi_df: pd.DataFrame) -> pd.Series:
    """KOSPI 종가 Series(index=base_dt)를 반환한다."""
    return _prepare_kospi_close_df(kospi_df).set_index("base_dt")["kospi_close"]


def clean_stock_price(stock_price_df: pd.DataFrame) -> pd.DataFrame:
    """종가가 비어 있거나 ``-`` 인 행을 제거한다."""
    close = stock_price_df["close_price"]
    return stock_price_df.loc[
        close.notna() & close.astype(str).str.strip().ne("-")
    ].reset_index(drop=True)


def create_daily_return_matrix(
    stock_price_df: pd.DataFrame,
    stock_codes: Sequence[str] | None = None,
    start_date: str | None = DEFAULT_PRICE_START_DATE,
    end_date: str | None = None,
) -> pd.DataFrame:
    """날짜 × 종목 일간 수익률 matrix를 만든다. pct_change 이후에 기간을 자른다."""
    df = stock_price_df.copy()
    df["base_dt"] = pd.to_datetime(df["base_dt"], errors="coerce")
    df["stock_code"] = df["stock_code"].astype(str).str.zfill(6)
    df["close_price"] = pd.to_numeric(df["close_price"], errors="coerce")
    df = df.dropna(subset=["base_dt", "stock_code", "close_price"])
    codes = _as_stock_codes(stock_codes)
    if codes is not None:
        df = df[df["stock_code"].isin(codes)]
    df = df.sort_values(["stock_code", "base_dt"]).drop_duplicates(
        subset=["stock_code", "base_dt"],
        keep="last",
    )
    df["daily_return"] = df.groupby("stock_code")["close_price"].pct_change()
    df = _filter_by_date(df, start_date=start_date, end_date=end_date)
    return_matrix = (
        df.pivot_table(
            index="base_dt",
            columns="stock_code",
            values="daily_return",
            aggfunc="last",
        )
        .sort_index()
        .dropna(axis=1, how="all")
        .dropna(how="all")
    )
    if return_matrix.empty:
        raise ValueError("분석할 일간 수익률 데이터가 없습니다.")
    if codes is not None:
        available = [code for code in codes if code in return_matrix.columns]
        missing_codes = [code for code in codes if code not in return_matrix.columns]
        if missing_codes:
            print("데이터가 존재하지 않는 종목:", missing_codes, flush=True)
        if not available:
            raise ValueError("선택한 종목의 수익률 데이터가 없습니다.")
        return_matrix = return_matrix[available]
    return return_matrix


def filter_corr_long(
    corr_long_df: pd.DataFrame,
    *,
    src_company_id: str,
    metric_type: str = "return_corr",
) -> pd.DataFrame:
    """src 종목·지표 유형으로 long DataFrame을 거른 뒤 ``score`` 오름차순으로 정렬한다."""
    code = str(src_company_id).zfill(6)
    return (
        corr_long_df.loc[
            (corr_long_df["src_company_id"].astype(str).str.zfill(6) == code)
            & (corr_long_df["metric_type"] == metric_type)
        ]
        .sort_values("score")
        .reset_index(drop=True)
    )


def industry_score_mean_df(corr_df: pd.DataFrame) -> pd.DataFrame:
    """``dst_industry_name`` 이 있는 행의 ``score`` 산업별 평균."""
    named = corr_df.loc[
        corr_df["dst_industry_name"].notna()
        & corr_df["dst_industry_name"].astype(str).str.strip().ne("")
    ]
    return (
        named.groupby("dst_industry_name", as_index=False)["score"]
        .mean()
        .sort_values("score", ascending=False, kind="mergesort")
        .reset_index(drop=True)
    )


def _src_company_name(corr_df: pd.DataFrame | None, src_name: str = "") -> str:
    if src_name:
        return src_name
    if corr_df is not None and not corr_df.empty and "src_company_name" in corr_df.columns:
        return str(corr_df["src_company_name"].iloc[0])
    return "src"


def _plot_score_bars(
    score_df: pd.DataFrame,
    *,
    name_col: str,
    xlabel: str,
    ylabel: str,
    title: str,
    top_n: int = 10,
    bottom_n: int = 10,
) -> None:
    """Top N(빨강)·Bottom N(파랑) 가로 막대그래프. 상단이 Top, 하단이 Bottom."""
    import matplotlib.pyplot as plt
    import seaborn as sns

    if score_df.empty:
        raise ValueError("그릴 데이터가 없습니다.")
    named = score_df.loc[
        score_df[name_col].notna() & score_df[name_col].astype(str).str.strip().ne("")
    ]
    if named.empty:
        raise ValueError(f"{name_col} 값이 있는 행이 없습니다.")

    sns.set_theme(style="whitegrid")
    setup_korean_matplotlib_font()
    plt.rcParams["font.family"] = "NanumGothic"
    plt.rcParams["axes.unicode_minus"] = False

    rank_top = f"Top {top_n}"
    rank_bottom = f"Bottom {bottom_n}"
    top = named.nlargest(top_n, "score")
    bottom = named.nsmallest(bottom_n, "score")
    bottom = bottom.loc[~bottom[name_col].isin(top[name_col])]
    frames = [
        top.sort_values("score", ascending=False).assign(rank_group=rank_top),
    ]
    if len(named) > len(top) + len(bottom):
        frames.append(
            pd.DataFrame(
                {
                    name_col: ["..."],
                    "score": [float("nan")],
                    "rank_group": ["생략"],
                }
            )
        )
    frames.append(
        bottom.sort_values("score", ascending=False).assign(rank_group=rank_bottom)
    )
    plot_df = pd.concat(frames, ignore_index=True)
    fig_h = max(6.0, 0.42 * len(plot_df))
    fig, ax = plt.subplots(figsize=(10.0, fig_h))
    sns.barplot(
        data=plot_df.dropna(subset=["score"]),
        x="score",
        y=name_col,
        hue="rank_group",
        hue_order=[rank_top, rank_bottom],
        palette={rank_top: "#D62728", rank_bottom: "#4C72B0"},
        dodge=False,
        order=plot_df[name_col],
        ax=ax,
    )
    ax.legend(title="", loc="lower right")
    ax.set_title(title)
    ax.set_xlabel(xlabel)
    ax.set_ylabel(ylabel)
    ax.axvline(0.0, color="0.4", linewidth=0.8)
    fig.tight_layout()
    plt.show()


def plot_industry_score_bars(
    filter_df: pd.DataFrame,
    *,
    corr_df: pd.DataFrame | None = None,
    src_name: str = "",
    metric_type: str = "return_corr",
    top_n: int = 10,
    bottom_n: int = 10,
) -> None:
    """산업별 평균 점수 막대그래프. Top N은 빨강, Bottom N은 파랑, 나머지는 ``...``."""
    del metric_type
    title_src = _src_company_name(corr_df, src_name)
    _plot_score_bars(
        filter_df,
        name_col="dst_industry_name",
        xlabel="score 평균",
        ylabel="산업군",
        title=f"산업별 평균 점수 ({title_src})",
        top_n=top_n,
        bottom_n=bottom_n,
    )


def plot_company_score_bars(
    corr_df: pd.DataFrame,
    *,
    top_n: int = 10,
    bottom_n: int = 10,
) -> None:
    """``filter_corr_long`` 결과의 score Top/Bottom N을 ``dst_company_name`` 으로 그린다."""
    if corr_df.empty:
        raise ValueError("corr_df 가 비어 있습니다.")
    plot_df = corr_df
    if {"src_company_id", "dst_company_id"}.issubset(plot_df.columns):
        plot_df = plot_df.loc[
            plot_df["src_company_id"].astype(str).str.zfill(6)
            != plot_df["dst_company_id"].astype(str).str.zfill(6)
        ]
    _plot_score_bars(
        plot_df,
        name_col="dst_company_name",
        xlabel="score",
        ylabel="종목명",
        title=f"종목별 평균점수 ({_src_company_name(corr_df)})",
        top_n=top_n,
        bottom_n=bottom_n,
    )


RETURN_CORR_WINDOWS = [20, 30, 60, 90, 120, 150, 180, 210, 240, 252]
RETURN_CORR_WINDOW_DISPLAY_COLS = [
    "window_days",
    "available_days",
    "used_days",
    "sufficient",
    "period_start",
    "period_end",
    "return_corr",
    "expanding_corr",
    "rolling_corr_last",
    "rolling_corr_mean",
    "rolling_corr_std",
]


def analyze_pair_return_corr_windows(
    stock_price_df: pd.DataFrame,
    stock_codes: Sequence[str],
    *,
    start_date: str = DEFAULT_PRICE_START_DATE,
    windows: Sequence[int] | None = None,
) -> pd.DataFrame:
    """두 종목의 창 길이별 수익률 상관·rolling 통계를 계산한다."""
    codes = _as_stock_codes(stock_codes)
    if codes is None or len(codes) != 2:
        raise ValueError("stock_codes 에 종목 2개가 필요합니다.")
    window_days_list = list(windows) if windows is not None else list(RETURN_CORR_WINDOWS)
    pair_return_df = create_daily_return_matrix(
        stock_price_df,
        stock_codes=codes,
        start_date=start_date,
    )
    aligned_returns = pair_return_df.loc[:, codes].dropna()
    stock_a, stock_b = codes
    available_days = len(aligned_returns)
    rows: list[dict[str, Any]] = []
    for window_days in window_days_list:
        lookback = aligned_returns.tail(window_days)
        used_days = len(lookback)
        expanding = aligned_returns.iloc[: min(window_days, available_days)]
        rolling = aligned_returns[stock_a].rolling(
            window_days, min_periods=window_days
        ).corr(aligned_returns[stock_b])
        rolling_valid = rolling.dropna()
        rows.append(
            {
                "stock_a": stock_a,
                "stock_b": stock_b,
                "window_days": window_days,
                "available_days": available_days,
                "used_days": used_days,
                "sufficient": used_days >= window_days,
                "period_start": lookback.index.min() if used_days else pd.NaT,
                "period_end": lookback.index.max() if used_days else pd.NaT,
                "return_corr": (
                    lookback[stock_a].corr(lookback[stock_b]) if used_days >= 2 else np.nan
                ),
                "expanding_corr": (
                    expanding[stock_a].corr(expanding[stock_b])
                    if len(expanding) >= 2
                    else np.nan
                ),
                "rolling_corr_last": (
                    rolling_valid.iloc[-1] if not rolling_valid.empty else np.nan
                ),
                "rolling_corr_mean": (
                    rolling_valid.mean() if not rolling_valid.empty else np.nan
                ),
                "rolling_corr_std": (
                    rolling_valid.std(ddof=1) if len(rolling_valid) >= 2 else np.nan
                ),
            }
        )
    return pd.DataFrame(rows)


def plot_return_corr_window_stability(
    return_corr_window_df: pd.DataFrame,
    *,
    std_stable: float = 0.03,
    min_rolling: int = 20,
) -> None:
    """창 길이별 return_corr 과 rolling 표준편차를 그린다."""
    import matplotlib.pyplot as plt
    from matplotlib.patches import Patch
    import seaborn as sns

    if return_corr_window_df.empty:
        raise ValueError("return_corr_window_df 가 비어 있습니다.")

    sns.set_theme(
        style="whitegrid",
        context="notebook",
        rc={
            "axes.titlesize": 16,
            "axes.titleweight": "bold",
            "axes.labelsize": 12,
            "axes.labelcolor": "#344054",
            "axes.edgecolor": "#d0d5dd",
            "axes.facecolor": "#f8fafc",
            "figure.facecolor": "white",
            "grid.color": "#e4e7ec",
            "grid.linestyle": "--",
            "xtick.color": "#475467",
            "ytick.color": "#475467",
            "legend.frameon": False,
        },
    )
    setup_korean_matplotlib_font()
    plt.rcParams["font.family"] = "NanumGothic"
    plt.rcParams["axes.unicode_minus"] = False

    plot_df = return_corr_window_df.copy().sort_values("window_days")
    stock_a = plot_df["stock_a"].iloc[0]
    stock_b = plot_df["stock_b"].iloc[0]
    plot_df["n_rolling"] = (
        plot_df["available_days"] - plot_df["window_days"] + 1
    ).clip(lower=0)
    stable_ok = (
        plot_df["sufficient"]
        & plot_df["rolling_corr_std"].notna()
        & (plot_df["n_rolling"] >= min_rolling)
        & (plot_df["rolling_corr_std"] <= std_stable)
    )
    stable_start = (
        int(plot_df.loc[stable_ok, "window_days"].min()) if stable_ok.any() else None
    )

    fig, ax = plt.subplots(figsize=(18, 7.5))
    ax_std = ax.twinx()
    if stable_start is not None:
        ax.axvspan(
            stable_start,
            float(plot_df["window_days"].max()),
            color="#16a34a",
            alpha=0.12,
            zorder=0,
        )
        ax.axvline(
            stable_start,
            color="#16a34a",
            linestyle="--",
            linewidth=1.5,
            zorder=1,
        )
    band = plot_df.dropna(subset=["rolling_corr_mean", "rolling_corr_std"])
    ax.fill_between(
        band["window_days"],
        band["rolling_corr_mean"] - band["rolling_corr_std"],
        band["rolling_corr_mean"] + band["rolling_corr_std"],
        color="#0f766e",
        alpha=0.16,
        zorder=1,
        label="rolling mean ± std",
    )
    ax.plot(
        plot_df["window_days"],
        plot_df["return_corr"],
        marker="o",
        markersize=8,
        linewidth=2.4,
        color="#2563eb",
        label="return_corr (최근 N일)",
        zorder=3,
    )
    ax.plot(
        plot_df["window_days"],
        plot_df["rolling_corr_mean"],
        marker="s",
        markersize=7,
        linewidth=2.0,
        color="#0f766e",
        label="rolling_corr_mean",
        zorder=3,
    )
    ax_std.plot(
        plot_df["window_days"],
        plot_df["rolling_corr_std"],
        marker="^",
        markersize=7,
        linewidth=1.8,
        color="#c2410c",
        label="rolling_corr_std",
        zorder=3,
    )
    insufficient = plot_df.loc[~plot_df["sufficient"]]
    if not insufficient.empty:
        ax.scatter(
            insufficient["window_days"],
            insufficient["return_corr"],
            s=80,
            color="#f97316",
            zorder=5,
            label="표본 부족 (available < window)",
        )
    low_n = plot_df.loc[plot_df["n_rolling"] < min_rolling]
    if not low_n.empty:
        ax_std.scatter(
            low_n["window_days"],
            low_n["rolling_corr_std"],
            s=70,
            color="#9ca3af",
            zorder=5,
            label=f"rolling 관측 부족 (< {min_rolling})",
        )
    for _, row in plot_df.iterrows():
        ax.annotate(
            f"{row['return_corr']:.3f}",
            (row["window_days"], row["return_corr"]),
            textcoords="offset points",
            xytext=(0, 8),
            ha="center",
            fontsize=8,
            color="#2563eb",
        )
    ax.set_xticks(plot_df["window_days"])
    ax.set_xlabel("window_days")
    ax.set_ylabel("score")
    ax_std.set_ylabel("rolling_corr_std")
    title = f"창 길이별 수익률 상관 안정화 ({stock_a} vs {stock_b})"
    if stable_start is not None:
        title += f"  |  {stable_start}일부터 안정"
    ax.set_title(title)
    band_low = (plot_df["rolling_corr_mean"] - plot_df["rolling_corr_std"]).min()
    band_high = (plot_df["rolling_corr_mean"] + plot_df["rolling_corr_std"]).max()
    y_min = float(min(plot_df["return_corr"].min(), band_low))
    y_max = float(max(plot_df["return_corr"].max(), band_high))
    ax.set_ylim(max(0.0, y_min - 0.05), min(1.05, y_max + 0.05))
    std_max = float(plot_df["rolling_corr_std"].max())
    ax_std.set_ylim(0.0, max(0.15, std_max * 1.25))
    handles, labels = ax.get_legend_handles_labels()
    h2, l2 = ax_std.get_legend_handles_labels()
    if stable_start is not None:
        handles = [Patch(facecolor="#16a34a", alpha=0.12)] + handles
        labels = [f"안정 구간 (≥ {stable_start}일)"] + labels
    ax.legend(
        handles + h2,
        labels + l2,
        loc="upper right",
        frameon=True,
        facecolor="white",
        edgecolor="#d0d5dd",
        framealpha=1.0,
    )
    print(
        f"안정화 시작: window_days={stable_start} "
        f"(rolling_corr_std ≤ {std_stable}, n_rolling ≥ {min_rolling})"
    )
    plt.tight_layout()
    plt.show()
