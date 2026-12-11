"""상관행렬·관계 엣지 적재 진입점."""

from __future__ import annotations

from crg_stock_corr_matrix.common.log import (
    PIPELINE_LOGGER,
    get_daily_log_path,
    log_elapsed,
    setup_logging,
    with_daily_file_log,
)
from crg_stock_corr_matrix.config.settings import get_settings, load_project_env
from crg_stock_corr_matrix.db.setting.db_connection import graph_schema
from crg_stock_corr_matrix.pipeline.analysis.edge_relates_to import (
    METRIC_TYPE,
    WINDOW_DAYS,
    run_edge_relates_to as load_edge_relates_to,
)
from crg_stock_corr_matrix.pipeline.analysis.stock_corr_matrix import (
    run_stock_corr_matrix as load_stock_corr_matrix,
)

load_project_env()
setup_logging()


@with_daily_file_log
@log_elapsed
def run_stock_corr_matrix(start_date: str, end_date: str) -> None:
    """전종목 상관행렬을 ``source.stock_corr_matrix`` 에 적재한다."""
    start = str(start_date or "").strip()
    end = str(end_date or "").strip()
    if not start or not end:
        raise ValueError(
            "CORR_START_DATE 와 CORR_END_DATE 를 입력하세요. 예: 2025-09-01"
        )
    if start > end:
        raise ValueError(
            "CORR_START_DATE 는 CORR_END_DATE 보다 늦을 수 없습니다. "
            f"{start} > {end}"
        )
    load_stock_corr_matrix(start, end)


@with_daily_file_log
@log_elapsed
def run_edge_relates_to(start_date: str, window: int = WINDOW_DAYS) -> None:
    """시세 ``return_corr`` 을 ``graph.edge_relates_to`` 에 적재한다."""
    start = str(start_date or "").strip()
    if not start:
        raise ValueError("EDGE_START_DATE 를 입력하세요. 예: 2026-09-01")
    window_days = int(window)
    if window_days < 1:
        raise ValueError("EDGE_WINDOW 는 1 이상의 유효 거래일 크기여야 합니다.")

    settings = get_settings()
    log_path = get_daily_log_path()
    print(
        f"[edge_relates_to 시작] start_date={start} window={window_days} "
        f"metric_type={METRIC_TYPE} db={settings.db_database} "
        f"schema={graph_schema()} log={log_path}",
        flush=True,
    )
    PIPELINE_LOGGER.info(
        "edge_relates_to 시작 start_date=%s window=%s metric_type=%s",
        start,
        window_days,
        METRIC_TYPE,
    )
    inserted = load_edge_relates_to(start, window_days=window_days)
    print(
        f"[edge_relates_to 완료] rows={inserted:,} window={window_days}",
        flush=True,
    )
    PIPELINE_LOGGER.info(
        "edge_relates_to 완료 rows=%s window=%s log=%s",
        f"{inserted:,}",
        window_days,
        log_path.name,
    )
