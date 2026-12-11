"""전종목 수익률 상관·표준화 베타 → ``source.stock_corr_matrix``."""

from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta
from zoneinfo import ZoneInfo

import pandas as pd
from psycopg import sql
from tqdm import tqdm

from crg_stock_corr_matrix.db.setting.db_connection import (
    source_schema,
    source_session,
    source_table_ident,
    table_exists,
)
from crg_stock_corr_matrix.common.log import log_elapsed
from crg_stock_corr_matrix.pipeline.analysis.edge_relates_to import (
    attach_industry_names,
    calculate_return_corr_matrix,
    calculate_standardized_beta_matrix,
    corr_matrices_to_long_df,
    stock_codes_from_price_df,
)
from crg_stock_corr_matrix.pipeline.collection.stock_price import (
    clean_stock_price,
    load_kospi,
    load_stock_price,
)

METRIC_RETURN_CORR = "return_corr_matrix"
METRIC_STANDARDIZED_BETA = "standardized_beta_matrix"
TABLE_NAME = "stock_corr_matrix"
COPY_CHUNK_ROWS = 400_000
CORR_LONG_COLUMNS = (
    "src_company_name",
    "dst_company_name",
    "src_company_id",
    "dst_company_id",
    "src_industry_name",
    "dst_industry_name",
    "src_industry_id",
    "dst_industry_id",
    "score",
    "metric_type",
    "collected_at",
)


def build_corr_long_df(
    stock_price_df: pd.DataFrame,
    kospi_df: pd.DataFrame,
    *,
    start_date: str,
    end_date: str,
) -> pd.DataFrame:
    """모든 종목의 수익률 상관·표준화 베타만 long DataFrame으로 만든다."""
    all_stock_codes = stock_codes_from_price_df(stock_price_df)
    matrices = {
        METRIC_RETURN_CORR: calculate_return_corr_matrix(
            stock_price_df,
            stock_codes=all_stock_codes,
            start_date=start_date,
            end_date=end_date,
        ),
        METRIC_STANDARDIZED_BETA: calculate_standardized_beta_matrix(
            stock_price_df,
            kospi_df,
            stock_codes=all_stock_codes,
            start_date=start_date,
            end_date=end_date,
        ),
    }
    corr_long_df = attach_industry_names(
        corr_matrices_to_long_df(
            matrices,
            stock_price_df,
            stock_codes=all_stock_codes,
        )
    )
    # collected_at: 이 행이 수집된 시각
    corr_long_df["collected_at"] = datetime.now(ZoneInfo("Asia/Seoul")).replace(
        tzinfo=None
    )
    return corr_long_df


def _chunk_csv(frame: pd.DataFrame, start: int, stop: int) -> str:
    return frame.iloc[start:stop].to_csv(index=False, header=False)


def _drop_load_indexes(cur, schema: str) -> None:
    """적재 중 인덱스 갱신을 피하려고 기본 키와 보조 인덱스를 뺀다."""
    table = source_table_ident(TABLE_NAME)
    cur.execute(
        sql.SQL("ALTER TABLE {} DROP CONSTRAINT IF EXISTS stock_corr_matrix_pkey").format(
            table
        )
    )
    for index_name in ("stock_corr_matrix_metric", "stock_corr_matrix_dst"):
        cur.execute(
            sql.SQL("DROP INDEX IF EXISTS {}").format(sql.Identifier(schema, index_name))
        )


def _create_load_indexes(cur) -> None:
    table = source_table_ident(TABLE_NAME)
    cur.execute(
        sql.SQL(
            "ALTER TABLE {} ADD PRIMARY KEY "
            "(src_company_id, dst_company_id, metric_type)"
        ).format(table)
    )
    cur.execute(
        sql.SQL("CREATE INDEX stock_corr_matrix_metric ON {} (metric_type)").format(
            table
        )
    )
    cur.execute(
        sql.SQL(
            "CREATE INDEX stock_corr_matrix_dst "
            "ON {} (dst_company_id, src_company_id, metric_type)"
        ).format(table)
    )


def save_corr_long_df(corr_long_df: pd.DataFrame) -> int:
    """``corr_long_df`` 로 ``source.stock_corr_matrix`` 를 다시 채운다."""
    schema = source_schema()
    table = f"{schema}.{TABLE_NAME}"
    if corr_long_df is None or corr_long_df.empty:
        print(f"  - {table}: 저장할 행이 없습니다.", flush=True)
        return 0

    missing = [column for column in CORR_LONG_COLUMNS if column not in corr_long_df.columns]
    if missing:
        raise ValueError(f"corr_long_df 필수 컬럼이 없습니다: {missing}")

    work = corr_long_df.loc[:, CORR_LONG_COLUMNS].copy()
    text_columns = [
        column
        for column in CORR_LONG_COLUMNS
        if column not in {"score", "collected_at"}
    ]
    work[text_columns] = work[text_columns].fillna("")
    work["score"] = work["score"].fillna(0)
    work = work.drop_duplicates(
        subset=["src_company_id", "dst_company_id", "metric_type"],
        keep="last",
    )
    n_rows = len(work)

    with source_session() as conn:
        with conn.cursor() as cur:
            if not table_exists(cur, TABLE_NAME, schema=schema):
                raise RuntimeError(
                    f"{table} 테이블이 없습니다. "
                    "scripts/run/create_ddl_tables.py 에서 stock_corr_matrix 를 실행하세요."
                )
            cur.execute("SAVEPOINT corr_matrix_mem")
            try:
                cur.execute("SET maintenance_work_mem = '1GB'")
            except Exception:
                cur.execute("ROLLBACK TO SAVEPOINT corr_matrix_mem")
            else:
                cur.execute("RELEASE SAVEPOINT corr_matrix_mem")
            cur.execute(
                sql.SQL("TRUNCATE TABLE {}").format(source_table_ident(TABLE_NAME))
            )
            _drop_load_indexes(cur, schema)
            copy_sql = sql.SQL(
                "COPY {} ({}) FROM STDIN WITH (FORMAT csv, FREEZE, FORCE_NOT_NULL ({}))"
            ).format(
                source_table_ident(TABLE_NAME),
                sql.SQL(", ").join(sql.Identifier(column) for column in CORR_LONG_COLUMNS),
                sql.SQL(", ").join(sql.Identifier(column) for column in text_columns),
            )
            with cur.copy(copy_sql) as copy:
                with ThreadPoolExecutor(max_workers=1) as pool:
                    with tqdm(total=n_rows, desc=f"{table} 전송", unit="행") as progress:
                        written_until = 0
                        next_stop = min(COPY_CHUNK_ROWS, n_rows)
                        pending = pool.submit(_chunk_csv, work, 0, next_stop)
                        while pending is not None:
                            payload = pending.result()
                            chunk_rows = next_stop - written_until
                            written_until = next_stop
                            if next_stop < n_rows:
                                following = min(next_stop + COPY_CHUNK_ROWS, n_rows)
                                pending = pool.submit(
                                    _chunk_csv,
                                    work,
                                    next_stop,
                                    following,
                                )
                                next_stop = following
                            else:
                                pending = None
                            copy.write(payload)
                            progress.update(chunk_rows)
            print(f"  - {table}: 인덱스 생성", flush=True)
            _create_load_indexes(cur)
        conn.commit()

    print(f"  - {table}: {n_rows:,}행을 저장했습니다.", flush=True)
    return n_rows


@log_elapsed
def run_stock_corr_matrix(start_date: str, end_date: str) -> pd.DataFrame:
    """시세와 KOSPI를 읽어 ``corr_long_df`` 를 만들고 테이블에 넣는다.

    ``start_date`` 와 ``end_date`` 는 모두 포함한다.
    """
    if start_date > end_date:
        raise ValueError(
            "START_DATE 는 END_DATE 보다 늦을 수 없습니다. "
            f"{start_date} > {end_date}"
        )
    stock_price_df = clean_stock_price(load_stock_price())

    # ^KS11 = KOSPI Composite Index
    # yfinance 의 end 는 종료일을 포함하지 않으므로 하루를 더한다.
    kospi_end = (
        datetime.strptime(end_date, "%Y-%m-%d") + timedelta(days=1)
    ).strftime("%Y-%m-%d")
    kospi_df = load_kospi(start=start_date, end=kospi_end)

    corr_long_df = build_corr_long_df(
        stock_price_df,
        kospi_df,
        start_date=start_date,
        end_date=end_date,
    )
    save_corr_long_df(corr_long_df)
    return corr_long_df
