"""Postgres 연결·풀·세션 관리."""

from __future__ import annotations

import atexit
import logging
import threading
from contextlib import contextmanager
from typing import Iterator

import psycopg
from psycopg import sql

from crg_stock_corr_matrix.config.settings import get_settings

logger = logging.getLogger(__name__)

_pool_lock = threading.Lock()
_source_pool: object | None = None
_graph_pool: object | None = None


def source_schema() -> str:
    """``DB_SCHEMA_1`` (source)."""
    schema = (get_settings().db_schema_1 or "source").strip()
    return schema or "source"


def graph_schema() -> str:
    """``DB_SCHEMA_2`` (graph)."""
    schema = (get_settings().db_schema_2 or "graph").strip()
    return schema or "graph"


def source_table_ident(table_name: str) -> sql.Identifier:
    return sql.Identifier(source_schema(), table_name)


def graph_table_ident(table_name: str) -> sql.Identifier:
    return sql.Identifier(graph_schema(), table_name)


def _build_pool(dsn: str, *, min_size: int = 1, max_size: int = 16) -> object:
    try:
        from psycopg_pool import ConnectionPool
    except ImportError:
        logger.debug("psycopg_pool 미설치 — 직접 connect()를 사용합니다.")
        return None
    return ConnectionPool(
        conninfo=dsn,
        min_size=min_size,
        max_size=max_size,
        kwargs={"autocommit": False},
        open=True,
    )


def _get_source_pool() -> object | None:
    global _source_pool
    with _pool_lock:
        if _source_pool is None:
            _source_pool = _build_pool(get_settings().postgres_dsn)
        return _source_pool


def _get_graph_pool() -> object | None:
    global _graph_pool
    with _pool_lock:
        if _graph_pool is None:
            _graph_pool = _build_pool(get_settings().postgres_dsn)
        return _graph_pool


def close_pools() -> None:
    """프로세스 종료 전 연결 풀을 닫는다.

    `atexit`에 등록해 두므로 보통은 직접 부를 일이 없다 — 안 부르면 `psycopg_pool`의
    백그라운드 워커 스레드가 인터프리터 종료 시 5초 안에 못 죽어 "couldn't stop
    thread" 경고를 낸다(`common/postgres.py`의 `_get_pool()`은 풀마다 만들 때
    `atexit.register(pool.close)`를 해 뒀는데, 여기는 빠져 있었다).
    """
    global _source_pool, _graph_pool
    with _pool_lock:
        for pool in (_source_pool, _graph_pool):
            if pool is not None and hasattr(pool, "close"):
                pool.close()
        _source_pool = None
        _graph_pool = None


atexit.register(close_pools)


@contextmanager
def _connect_with_search_path(
    dsn: str,
    *,
    search_path: list[str],
    create_schema: str | None = None,
    pool: object | None = None,
) -> Iterator[psycopg.Connection]:
    """search_path 설정 후 연결을 반환한다."""
    if pool is not None and hasattr(pool, "connection"):
        with pool.connection() as conn:
            with conn.cursor() as cur:
                if create_schema:
                    cur.execute(
                        sql.SQL("CREATE SCHEMA IF NOT EXISTS {}").format(
                            sql.Identifier(create_schema)
                        )
                    )
                cur.execute(
                    sql.SQL("SET search_path TO {}").format(
                        sql.SQL(", ").join(sql.Identifier(s) for s in search_path)
                    )
                )
            conn.commit()
            yield conn
        return

    with psycopg.connect(dsn) as conn:
        with conn.cursor() as cur:
            if create_schema:
                cur.execute(
                    sql.SQL("CREATE SCHEMA IF NOT EXISTS {}").format(
                        sql.Identifier(create_schema)
                    )
                )
            cur.execute(
                sql.SQL("SET search_path TO {}").format(
                    sql.SQL(", ").join(sql.Identifier(s) for s in search_path)
                )
            )
        conn.commit()
        yield conn


@contextmanager
def source_session() -> Iterator[psycopg.Connection]:
    """source 스키마 세션 (``DB_SCHEMA_1``)."""
    schema = source_schema()
    with _connect_with_search_path(
        get_settings().postgres_dsn,
        search_path=[schema, "public"],
        create_schema=schema,
        pool=_get_source_pool(),
    ) as conn:
        yield conn


@contextmanager
def graph_session() -> Iterator[psycopg.Connection]:
    """graph + source search_path 세션 (``DB_SCHEMA_2``, ``DB_SCHEMA_1``)."""
    g_schema = graph_schema()
    s_schema = source_schema()
    with _connect_with_search_path(
        get_settings().postgres_dsn,
        search_path=[g_schema, s_schema, "public"],
        pool=_get_graph_pool(),
    ) as conn:
        yield conn


@contextmanager
def reuse_session(conn: psycopg.Connection | None, factory) -> Iterator[psycopg.Connection]:
    """외부 연결을 재사용하거나 ``factory`` 로 새 세션을 연다."""
    if conn is not None:
        yield conn
        return
    with factory() as managed:
        yield managed


def table_exists(
    cur: psycopg.Cursor,
    table_name: str,
    *,
    schema: str | None = None,
) -> bool:
    target_schema = schema or source_schema()
    cur.execute(
        """
        SELECT EXISTS (
            SELECT 1
            FROM information_schema.tables
            WHERE table_schema = %s
              AND table_name = %s
        )
        """,
        (target_schema, table_name),
    )
    return bool(cur.fetchone()[0])


def get_table_columns(
    cur: psycopg.Cursor,
    table_name: str,
    *,
    schema: str | None = None,
) -> list[str]:
    target_schema = schema or source_schema()
    cur.execute(
        """
        SELECT column_name
        FROM information_schema.columns
        WHERE table_schema = %s
          AND table_name = %s
        ORDER BY ordinal_position
        """,
        (target_schema, table_name),
    )
    return [row[0] for row in cur.fetchall()]


def ensure_table_columns(
    cur: psycopg.Cursor,
    table_name: str,
    column_types: list[tuple[str, str]],
    *,
    schema_fn=source_table_ident,
    schema_name_fn=source_schema,
) -> list[str]:
    """스키마에 없는 컬럼만 ``ALTER TABLE ... ADD COLUMN`` 으로 추가한다."""
    existing = get_table_columns(cur, table_name, schema=schema_name_fn())
    existing_set = set(existing)
    added: list[str] = []
    for column, column_type in column_types:
        if column in existing_set:
            continue
        cur.execute(
            sql.SQL("ALTER TABLE {} ADD COLUMN {} {}").format(
                schema_fn(table_name),
                sql.Identifier(column),
                sql.SQL(column_type),
            )
        )
        added.append(column)
        existing_set.add(column)
        existing.append(column)
    if added:
        logger.info(
            "%s.%s 컬럼 추가(기존 데이터 유지): %s",
            schema_name_fn(),
            table_name,
            added,
        )
    return existing


# 레거시 private API 별칭
_data_schema = source_schema
_table_ident = source_table_ident
_data_table_ident = source_table_ident
_connect = source_session
_use_graph_conn = reuse_session
