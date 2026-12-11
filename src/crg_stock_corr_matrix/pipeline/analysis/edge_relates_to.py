"""시세 기반 종목 간 가중치. ``graph.edge_relates_to`` 적재에 사용한다."""

from __future__ import annotations

from collections.abc import Sequence
from concurrent.futures import ThreadPoolExecutor
from typing import Any

import numpy as np
import pandas as pd
from psycopg import sql

from crg_stock_corr_matrix.db.setting.db_connection import (
    graph_schema,
    graph_session,
    graph_table_ident,
    table_exists,
)
from crg_stock_corr_matrix.common.log import PIPELINE_LOGGER, log_elapsed
from crg_stock_corr_matrix.pipeline.collection.stock_price import (
    DEFAULT_PRICE_START_DATE,
    _as_stock_codes,
    _axis_stock_names,
    _filter_by_date,
    _prepare_kospi_close_df,
    _stock_name_map,
    _wide_close_prices,
    create_daily_return_matrix,
    get_normalized_stock_prices,
    load_stock_price_closes,
    setup_korean_matplotlib_font,
)

WINDOW_DAYS = 120
METRIC_TYPE = "return_corr"
EDGE_TABLE = "edge_relates_to"
NODE_COMPANY_TABLE = "node_company"
NODE_INDUSTRY_TABLE = "node_industry"
EDGE_IN_INDUSTRY_TABLE = "edge_in_industry"
COPY_CHUNK_ROWS = 400_000
PRICE_LOOKBACK_DAYS = 21


def get_normalized_price_correlation_matrix(
    stock_price_df: pd.DataFrame,
    stock_codes: Sequence[str] | None = None,
    start_date: str = DEFAULT_PRICE_START_DATE,
    end_date: str | None = None,
    min_periods: int = 20,
) -> pd.DataFrame:
    """정규화 가격 기준 종목 간 Pearson 상관행렬을 반환한다."""
    normalized_df = get_normalized_stock_prices(
        stock_price_df=stock_price_df,
        stock_codes=stock_codes,
        start_date=start_date,
        end_date=end_date,
    )
    return normalized_df.corr(method="pearson", min_periods=min_periods)


def plot_correlation_heatmap(
    correlation_matrix: pd.DataFrame,
    stock_price_df: pd.DataFrame | None = None,
    figsize: tuple[float, float] = (18.0, 8.0),
    decimals: int = 2,
    vmin: float | None = -1,
    vmax: float | None = 1,
    center: float | None = 0,
    title: str = "종목 관계 행렬",
    cbar_label: str = "Pearson Correlation",
) -> None:
    """상관/베타 행렬을 seaborn heatmap으로 그린다. 축 라벨은 종목명을 사용한다."""
    import matplotlib.pyplot as plt
    import seaborn as sns

    if correlation_matrix.empty:
        raise ValueError("Correlation matrix가 비어 있습니다.")

    plot_matrix = correlation_matrix.copy()
    if stock_price_df is not None:
        name_map = _stock_name_map(stock_price_df)
        plot_matrix.index = _axis_stock_names(plot_matrix.index, name_map)
        plot_matrix.columns = _axis_stock_names(plot_matrix.columns, name_map)

    sns.set_theme(style="white")
    setup_korean_matplotlib_font()
    fig, ax = plt.subplots(figsize=figsize)
    sns.heatmap(
        plot_matrix,
        vmin=vmin,
        vmax=vmax,
        center=center,
        annot=True,
        fmt=f".{decimals}f",
        cmap="vlag",
        linewidths=0.4,
        ax=ax,
        cbar_kws={"label": cbar_label},
    )
    ax.set_title(title)
    ax.set_xlabel("종목명")
    ax.set_ylabel("종목명")
    plt.setp(ax.get_xticklabels(), rotation=45, ha="right", rotation_mode="anchor")
    fig.tight_layout()
    plt.show()


def plot_price_corr_matrix(
    price_corr_matrix: pd.DataFrame,
    stock_price_df: pd.DataFrame | None = None,
    **kwargs: Any,
) -> None:
    """``price_corr_matrix`` heatmap을 그린다."""
    kwargs.setdefault("title", "price_corr_matrix")
    plot_correlation_heatmap(price_corr_matrix, stock_price_df, **kwargs)


def plot_return_corr_matrix(
    return_corr_matrix: pd.DataFrame,
    stock_price_df: pd.DataFrame | None = None,
    **kwargs: Any,
) -> None:
    """``return_corr_matrix`` heatmap을 그린다."""
    kwargs.setdefault("title", "return_corr_matrix")
    plot_correlation_heatmap(return_corr_matrix, stock_price_df, **kwargs)


def plot_partial_corr_matrix(
    partial_corr_matrix: pd.DataFrame,
    stock_price_df: pd.DataFrame | None = None,
    **kwargs: Any,
) -> None:
    """``partial_corr_matrix`` heatmap을 그린다."""
    kwargs.setdefault("title", "partial_corr_matrix")
    plot_correlation_heatmap(partial_corr_matrix, stock_price_df, **kwargs)


def plot_standardized_beta_matrix(
    standardized_beta_matrix: pd.DataFrame,
    stock_price_df: pd.DataFrame | None = None,
    **kwargs: Any,
) -> None:
    """``standardized_beta_matrix`` heatmap을 그린다. 값 범위는 -1~1로 고정하지 않는다."""
    kwargs.setdefault("vmin", None)
    kwargs.setdefault("vmax", None)
    kwargs.setdefault("title", "standardized_beta_matrix")
    kwargs.setdefault("cbar_label", "Standardized Beta")
    plot_correlation_heatmap(standardized_beta_matrix, stock_price_df, **kwargs)


@log_elapsed
def get_top_correlated_stocks(
    stock_price_df: pd.DataFrame,
    stock_code: str,
    start_date: str = DEFAULT_PRICE_START_DATE,
    end_date: str | None = None,
    min_periods: int = 20,
) -> pd.DataFrame:
    """입력 종목과 전 종목의 정규화 가격 상관계수를 내림차순으로 반환한다."""
    required_columns = {
        "base_dt",
        "stock_code",
        "stock_name",
        "market_name",
        "market_cap",
        "close_price",
    }
    missing_columns = required_columns - set(stock_price_df.columns)
    if missing_columns:
        raise ValueError(f"필수 컬럼이 없습니다: {sorted(missing_columns)}")

    stock_code = str(stock_code).zfill(6)
    normalized_df = get_normalized_stock_prices(
        stock_price_df=stock_price_df,
        stock_codes=None,
        start_date=start_date,
        end_date=end_date,
    )
    if stock_code not in normalized_df.columns:
        raise ValueError(f"분석 기간에 종목 {stock_code} 데이터가 없습니다.")

    std = normalized_df.std(ddof=1).fillna(0)
    varying = std.gt(0)
    if not bool(varying.loc[stock_code]):
        raise ValueError(
            f"종목 {stock_code}의 가격이 분석 기간 동안 변동이 없어 "
            "상관계수를 계산할 수 없습니다."
        )

    corr_input = normalized_df.loc[:, varying]
    with np.errstate(invalid="ignore", divide="ignore"):
        scores = corr_input.corrwith(
            corr_input[stock_code],
            method="pearson",
            min_periods=min_periods,
        )
    scores = (
        scores.drop(labels=[stock_code], errors="ignore")
        .dropna()
        .rename("score")
        .reset_index()
    )
    scores.columns = ["stock_code", "score"]
    scores["stock_code"] = scores["stock_code"].astype(str).str.zfill(6)
    if scores.empty:
        return pd.DataFrame(
            columns=["stock_code", "stock_name", "market_name", "market_cap", "score"]
        )

    meta = stock_price_df.copy()
    meta["stock_code"] = meta["stock_code"].astype(str).str.zfill(6)
    meta["base_dt"] = pd.to_datetime(meta["base_dt"], errors="coerce")
    meta["market_cap"] = pd.to_numeric(
        meta["market_cap"].astype(str).str.replace(",", "", regex=False),
        errors="coerce",
    )
    latest_meta = (
        meta.dropna(subset=["stock_code", "base_dt"])
        .sort_values("base_dt")
        .drop_duplicates("stock_code", keep="last")[
            ["stock_code", "stock_name", "market_name", "market_cap"]
        ]
    )
    return (
        scores.merge(latest_meta, on="stock_code", how="left")
        .sort_values(
            by=["score", "market_cap"],
            ascending=[False, False],
            na_position="last",
        )
        .reset_index(drop=True)[
            ["stock_code", "stock_name", "market_name", "market_cap", "score"]
        ]
    )


def calculate_stock_daily_returns(
    stock_price_df: pd.DataFrame,
    start_date: str | None = None,
    end_date: str | None = None,
) -> pd.DataFrame:
    """종목별 일간 수익률 ``(오늘 종가 / 전일 종가) - 1`` 을 계산한다."""
    df = stock_price_df.copy()
    df["base_dt"] = pd.to_datetime(df["base_dt"], errors="coerce")
    df["stock_code"] = df["stock_code"].astype(str).str.zfill(6)
    df["close_price"] = pd.to_numeric(df["close_price"], errors="coerce")
    df = (
        df.dropna(subset=["base_dt", "stock_code", "close_price"])
        .sort_values(["stock_code", "base_dt"])
    )
    df["daily_return"] = df.groupby("stock_code")["close_price"].pct_change()
    return _filter_by_date(df, start_date=start_date, end_date=end_date)


def calculate_kospi_daily_returns(
    kospi_df: pd.DataFrame,
    start_date: str | None = None,
    end_date: str | None = None,
) -> pd.DataFrame:
    """yfinance KOSPI 종가로 일간 수익률을 계산한다."""
    df = _prepare_kospi_close_df(kospi_df)
    df["kospi_return"] = df["kospi_close"].pct_change()
    df = _filter_by_date(df, start_date=start_date, end_date=end_date)
    return df[["base_dt", "kospi_close", "kospi_return"]].reset_index(drop=True)


def create_return_matrix(stock_return_df: pd.DataFrame) -> pd.DataFrame:
    """종목별 일간 수익률을 날짜 × 종목 matrix로 변환한다."""
    return (
        stock_return_df.pivot_table(
            index="base_dt",
            columns="stock_code",
            values="daily_return",
            aggfunc="last",
        ).sort_index()
    )


def calculate_return_correlation_matrix(
    stock_return_df: pd.DataFrame,
    min_periods: int = 20,
) -> pd.DataFrame:
    """종목별 일간 수익률의 Pearson 상관행렬을 계산한다."""
    return create_return_matrix(stock_return_df).corr(
        method="pearson",
        min_periods=min_periods,
    )


def prepare_pair_return_data(
    stock_return_df: pd.DataFrame,
    kospi_return_df: pd.DataFrame,
    target_stock: str,
    related_stock: str,
) -> pd.DataFrame:
    """두 종목과 KOSPI의 동일 거래일 수익률을 병합한다."""
    target_stock = str(target_stock).zfill(6)
    related_stock = str(related_stock).zfill(6)
    df = stock_return_df.copy()
    df["stock_code"] = df["stock_code"].astype(str).str.zfill(6)
    target_df = (
        df.loc[df["stock_code"] == target_stock, ["base_dt", "daily_return"]]
        .rename(columns={"daily_return": "target_return"})
    )
    related_df = (
        df.loc[df["stock_code"] == related_stock, ["base_dt", "daily_return"]]
        .rename(columns={"daily_return": "related_return"})
    )
    market_df = kospi_return_df[["base_dt", "kospi_return"]].copy()
    return (
        target_df.merge(related_df, on="base_dt", how="inner")
        .merge(market_df, on="base_dt", how="inner")
        .dropna(subset=["target_return", "related_return", "kospi_return"])
        .sort_values("base_dt")
        .reset_index(drop=True)
    )


def run_stock_market_regression(
    stock_return_df: pd.DataFrame,
    kospi_return_df: pd.DataFrame,
    target_stock: str,
    related_stock: str,
    min_observations: int = 20,
) -> tuple[dict[str, Any], Any, pd.DataFrame]:
    """KOSPI와 상대 종목으로 대상 종목 수익률을 다중 회귀한다."""
    import statsmodels.api as sm

    target_stock = str(target_stock).zfill(6)
    related_stock = str(related_stock).zfill(6)
    regression_df = prepare_pair_return_data(
        stock_return_df,
        kospi_return_df,
        target_stock,
        related_stock,
    )
    if len(regression_df) < min_observations:
        raise ValueError(
            f"회귀분석을 위한 데이터가 부족합니다. {len(regression_df)}개"
        )
    y = regression_df["target_return"]
    features = sm.add_constant(regression_df[["kospi_return", "related_return"]])
    model = sm.OLS(y, features).fit()
    result = {
        "target_stock": target_stock,
        "related_stock": related_stock,
        "observations": int(model.nobs),
        "raw_correlation": regression_df["target_return"].corr(
            regression_df["related_return"]
        ),
        "alpha": model.params["const"],
        "beta_kospi": model.params["kospi_return"],
        "beta_related": model.params["related_return"],
        "pvalue_kospi": model.pvalues["kospi_return"],
        "pvalue_related": model.pvalues["related_return"],
        "r_squared": model.rsquared,
        "adjusted_r_squared": model.rsquared_adj,
    }
    return result, model, regression_df


def calculate_standardized_beta(
    stock_return_df: pd.DataFrame,
    kospi_return_df: pd.DataFrame,
    target_stock: str,
    related_stock: str,
    min_observations: int = 20,
) -> tuple[dict[str, Any], Any, pd.DataFrame]:
    """KOSPI를 통제한 상대 종목의 standardized beta를 계산한다."""
    import statsmodels.api as sm

    pair_df = prepare_pair_return_data(
        stock_return_df,
        kospi_return_df,
        target_stock,
        related_stock,
    )
    if len(pair_df) < min_observations:
        raise ValueError(
            f"관측치가 부족합니다. {len(pair_df)}개 / 최소 {min_observations}개 필요"
        )
    y = pair_df["target_return"]
    features = sm.add_constant(pair_df[["kospi_return", "related_return"]])
    model = sm.OLS(y, features).fit()
    beta_kospi = model.params["kospi_return"]
    beta_related = model.params["related_return"]
    target_std = pair_df["target_return"].std()
    related_std = pair_df["related_return"].std()
    kospi_std = pair_df["kospi_return"].std()
    result = {
        "target_stock": str(target_stock).zfill(6),
        "related_stock": str(related_stock).zfill(6),
        "observations": len(pair_df),
        "beta_related": beta_related,
        "standardized_beta_related": beta_related * related_std / target_std,
        "beta_kospi": beta_kospi,
        "standardized_beta_kospi": beta_kospi * kospi_std / target_std,
        "pvalue_related": model.pvalues["related_return"],
        "pvalue_kospi": model.pvalues["kospi_return"],
        "r_squared": model.rsquared,
        "adjusted_r_squared": model.rsquared_adj,
    }
    return result, model, pair_df


def calculate_partial_correlation(
    stock_return_df: pd.DataFrame,
    kospi_return_df: pd.DataFrame,
    stock_a: str,
    stock_b: str,
    min_observations: int = 20,
) -> tuple[dict[str, Any], pd.DataFrame]:
    """KOSPI 수익률을 통제한 두 종목 간 partial correlation을 계산한다."""
    import statsmodels.api as sm

    pair_df = prepare_pair_return_data(
        stock_return_df,
        kospi_return_df,
        target_stock=stock_a,
        related_stock=stock_b,
    )
    if len(pair_df) < min_observations:
        raise ValueError(
            f"관측치가 부족합니다. {len(pair_df)}개 / 최소 {min_observations}개 필요"
        )
    market = sm.add_constant(pair_df[["kospi_return"]])
    model_a = sm.OLS(pair_df["target_return"], market).fit()
    model_b = sm.OLS(pair_df["related_return"], market).fit()
    pair_df = pair_df.copy()
    pair_df["residual_a"] = model_a.resid
    pair_df["residual_b"] = model_b.resid
    result = {
        "stock_a": str(stock_a).zfill(6),
        "stock_b": str(stock_b).zfill(6),
        "observations": len(pair_df),
        "raw_correlation": pair_df["target_return"].corr(pair_df["related_return"]),
        "partial_correlation": pair_df["residual_a"].corr(pair_df["residual_b"]),
        "market_beta_a": model_a.params["kospi_return"],
        "market_beta_b": model_b.params["kospi_return"],
        "r_squared_a_market": model_a.rsquared,
        "r_squared_b_market": model_b.rsquared,
    }
    return result, pair_df


def analyze_stock_relationship(
    stock_return_df: pd.DataFrame,
    kospi_return_df: pd.DataFrame,
    stock_a: str,
    stock_b: str,
    min_observations: int = 20,
) -> dict[str, Any]:
    """두 종목의 raw/partial correlation과 양방향 standardized beta를 계산한다."""
    partial_result, _ = calculate_partial_correlation(
        stock_return_df,
        kospi_return_df,
        stock_a,
        stock_b,
        min_observations,
    )
    beta_b_to_a, _, _ = calculate_standardized_beta(
        stock_return_df,
        kospi_return_df,
        target_stock=stock_a,
        related_stock=stock_b,
        min_observations=min_observations,
    )
    beta_a_to_b, _, _ = calculate_standardized_beta(
        stock_return_df,
        kospi_return_df,
        target_stock=stock_b,
        related_stock=stock_a,
        min_observations=min_observations,
    )
    return {
        "stock_a": str(stock_a).zfill(6),
        "stock_b": str(stock_b).zfill(6),
        "raw_correlation": partial_result["raw_correlation"],
        "partial_correlation": partial_result["partial_correlation"],
        "standardized_beta_b_to_a": beta_b_to_a["standardized_beta_related"],
        "pvalue_b_to_a": beta_b_to_a["pvalue_related"],
        "standardized_beta_a_to_b": beta_a_to_b["standardized_beta_related"],
        "pvalue_a_to_b": beta_a_to_b["pvalue_related"],
        "observations": partial_result["observations"],
    }


def create_price_matrix(
    stock_price_df: pd.DataFrame,
    stock_codes: Sequence[str] | None = None,
    start_date: str | None = DEFAULT_PRICE_START_DATE,
    end_date: str | None = None,
) -> pd.DataFrame:
    """날짜 × 종목 종가(close_price) matrix를 만든다."""
    if start_date is None:
        start_date = DEFAULT_PRICE_START_DATE
    return _wide_close_prices(
        stock_price_df,
        stock_codes=stock_codes,
        start_date=start_date,
        end_date=end_date,
    )


def _pearson_corr_matrix(
    matrix: pd.DataFrame,
    min_periods: int = 20,
) -> pd.DataFrame:
    if matrix.empty:
        raise ValueError("상관행렬을 계산할 데이터가 없습니다.")
    with np.errstate(invalid="ignore", divide="ignore"):
        return matrix.corr(method="pearson", min_periods=min_periods)


def _matrix_stock_codes(
    stock_codes: Sequence[str] | None,
    matrix: pd.DataFrame,
) -> list[str]:
    requested = _as_stock_codes(stock_codes)
    if requested is not None:
        return requested
    return [str(code).zfill(6) for code in matrix.columns]


def _square_on_codes(matrix: pd.DataFrame, codes: Sequence[str]) -> pd.DataFrame:
    return matrix.reindex(index=list(codes), columns=list(codes))


def _join_returns_with_kospi(
    return_matrix: pd.DataFrame,
    kospi_df: pd.DataFrame,
    *,
    start_date: str | None,
    end_date: str | None,
) -> pd.DataFrame:
    kospi_return_df = calculate_kospi_daily_returns(
        kospi_df,
        start_date=start_date,
        end_date=end_date,
    )
    kospi_series = kospi_return_df.set_index("base_dt")["kospi_return"]
    joined = return_matrix.join(kospi_series, how="inner")
    joined = joined.dropna(subset=["kospi_return"])
    if len(joined) < 3:
        raise ValueError("KOSPI와 종목 수익률의 공통 관측치가 부족합니다.")
    return joined


def calculate_price_corr_matrix(
    stock_price_df: pd.DataFrame,
    stock_codes: Sequence[str] | None = None,
    start_date: str = DEFAULT_PRICE_START_DATE,
    end_date: str | None = None,
    min_periods: int = 20,
) -> pd.DataFrame:
    """종가(close_price) Pearson 상관행렬 ``price_corr_matrix`` 를 계산한다."""
    price_matrix = create_price_matrix(
        stock_price_df,
        stock_codes=stock_codes,
        start_date=start_date,
        end_date=end_date,
    )
    codes = _matrix_stock_codes(stock_codes, price_matrix)
    return _square_on_codes(
        _pearson_corr_matrix(price_matrix, min_periods=min_periods),
        codes,
    )


@log_elapsed
def calculate_return_corr_matrix(
    stock_price_df: pd.DataFrame,
    stock_codes: Sequence[str] | None = None,
    start_date: str = DEFAULT_PRICE_START_DATE,
    end_date: str | None = None,
    min_periods: int = 20,
) -> pd.DataFrame:
    """일간 수익률 Pearson 상관행렬 ``return_corr_matrix`` 를 계산한다."""
    return_matrix = create_daily_return_matrix(
        stock_price_df,
        stock_codes=stock_codes,
        start_date=start_date,
        end_date=end_date,
    )
    codes = _matrix_stock_codes(stock_codes, return_matrix)
    return _square_on_codes(
        _pearson_corr_matrix(return_matrix, min_periods=min_periods),
        codes,
    )


def calculate_partial_corr_matrix(
    stock_price_df: pd.DataFrame,
    kospi_df: pd.DataFrame,
    stock_codes: Sequence[str] | None = None,
    start_date: str = DEFAULT_PRICE_START_DATE,
    end_date: str | None = None,
) -> pd.DataFrame:
    """KOSPI를 통제한 partial correlation 행렬 ``partial_corr_matrix`` 를 계산한다."""
    return_matrix = create_daily_return_matrix(
        stock_price_df,
        stock_codes=stock_codes,
        start_date=start_date,
        end_date=end_date,
    )
    codes = _matrix_stock_codes(stock_codes, return_matrix)
    analysis_df = _join_returns_with_kospi(
        return_matrix.reindex(columns=codes),
        kospi_df,
        start_date=start_date,
        end_date=end_date,
    )
    corr = analysis_df.corr(method="pearson")
    stock_corr = corr.reindex(index=codes, columns=codes).to_numpy()
    r_market = corr.reindex(index=codes)["kospi_return"].to_numpy()
    numerator = stock_corr - np.outer(r_market, r_market)
    residual_scale = np.sqrt(np.clip(1 - r_market**2, 0, None))
    denominator = np.outer(residual_scale, residual_scale)
    partial = np.divide(
        numerator,
        denominator,
        out=np.full_like(numerator, np.nan, dtype=float),
        where=denominator != 0,
    )
    partial = np.clip(partial, -1, 1)
    np.fill_diagonal(partial, 1.0)
    return pd.DataFrame(partial, index=codes, columns=codes)


def calculate_standardized_beta_matrix(
    stock_price_df: pd.DataFrame,
    kospi_df: pd.DataFrame,
    stock_codes: Sequence[str] | None = None,
    start_date: str = DEFAULT_PRICE_START_DATE,
    end_date: str | None = None,
) -> pd.DataFrame:
    """Source→Target standardized beta 행렬 ``standardized_beta_matrix`` 를 계산한다."""
    return_matrix = create_daily_return_matrix(
        stock_price_df,
        stock_codes=stock_codes,
        start_date=start_date,
        end_date=end_date,
    )
    codes = _matrix_stock_codes(stock_codes, return_matrix)
    analysis_df = _join_returns_with_kospi(
        return_matrix.reindex(columns=codes),
        kospi_df,
        start_date=start_date,
        end_date=end_date,
    )
    corr = analysis_df.corr(method="pearson")
    stock_corr = corr.reindex(index=codes, columns=codes).to_numpy()
    r_market = corr.reindex(index=codes)["kospi_return"].to_numpy()
    numerator = stock_corr - np.outer(r_market, r_market)
    denominator = (1 - r_market**2)[None, :]
    beta = np.divide(
        numerator,
        denominator,
        out=np.full_like(numerator, np.nan, dtype=float),
        where=np.abs(denominator) > 1e-12,
    )
    np.fill_diagonal(beta, np.nan)
    result = pd.DataFrame(beta, index=codes, columns=codes)
    result.index.name = "target_stock"
    result.columns.name = "source_stock"
    return result


def inspect_price_corr_matrix(
    price_corr_matrix: pd.DataFrame,
    decimals: int = 4,
) -> pd.DataFrame:
    """``price_corr_matrix`` 를 조회한다."""
    print(f"price_corr_matrix shape={price_corr_matrix.shape}", flush=True)
    return price_corr_matrix.round(decimals)


def inspect_return_corr_matrix(
    return_corr_matrix: pd.DataFrame,
    decimals: int = 4,
) -> pd.DataFrame:
    """``return_corr_matrix`` 를 조회한다."""
    print(f"return_corr_matrix shape={return_corr_matrix.shape}", flush=True)
    return return_corr_matrix.round(decimals)


def inspect_partial_corr_matrix(
    partial_corr_matrix: pd.DataFrame,
    decimals: int = 4,
) -> pd.DataFrame:
    """``partial_corr_matrix`` 를 조회한다."""
    print(f"partial_corr_matrix shape={partial_corr_matrix.shape}", flush=True)
    return partial_corr_matrix.round(decimals)


def inspect_standardized_beta_matrix(
    standardized_beta_matrix: pd.DataFrame,
    decimals: int = 4,
) -> pd.DataFrame:
    """``standardized_beta_matrix`` 를 조회한다. row=Target, column=Source."""
    print(
        f"standardized_beta_matrix shape={standardized_beta_matrix.shape}",
        flush=True,
    )
    return standardized_beta_matrix.round(decimals)


CORR_LONG_COLUMNS = [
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
]


def stock_codes_from_price_df(stock_price_df: pd.DataFrame) -> list[str]:
    """``stock_price_df`` 의 모든 종목코드를 중복 없이 반환한다."""
    return (
        stock_price_df["stock_code"]
        .astype(str)
        .str.zfill(6)
        .drop_duplicates()
        .tolist()
    )


def _corr_codes_and_names(
    stock_price_df: pd.DataFrame,
    matrices: dict[str, pd.DataFrame],
    stock_codes: Sequence[str] | None,
) -> tuple[list[str], list[str]]:
    name_map = _stock_name_map(stock_price_df)
    if stock_codes is None:
        codes = stock_codes_from_price_df(stock_price_df)
        extra: list[str] = []
        seen = set(codes)
        for matrix in matrices.values():
            for raw in list(matrix.index) + list(matrix.columns):
                code = str(raw).zfill(6)
                if code not in seen:
                    seen.add(code)
                    extra.append(code)
        codes.extend(extra)
    else:
        codes = [str(code).zfill(6) for code in dict.fromkeys(stock_codes)]
    names = [str(name_map.get(code, "")).strip() for code in codes]
    kept_codes: list[str] = []
    kept_names: list[str] = []
    missing: list[str] = []
    for code, name in zip(codes, names):
        if name:
            kept_codes.append(code)
            kept_names.append(name)
        else:
            missing.append(code)
    if missing:
        print(
            f"  - 회사명 없는 종목 제외: {len(missing)}건 예: {missing[:10]}",
            flush=True,
        )
    if len(kept_codes) < 2:
        raise ValueError("회사명이 있는 종목이 2개 미만입니다.")
    return kept_codes, kept_names


def _metric_matrix_values(
    matrix: pd.DataFrame,
    codes: Sequence[str],
) -> np.ndarray:
    work = matrix.copy()
    work.index = [str(code).zfill(6) for code in work.index]
    work.columns = [str(code).zfill(6) for code in work.columns]
    work = work.reindex(index=list(codes), columns=list(codes))
    return work.replace([np.inf, -np.inf], np.nan).fillna(0.0).to_numpy(dtype=np.float64)


def _metric_long_df(
    values: np.ndarray,
    metric_type: str,
    codes: Sequence[str],
    names: Sequence[str],
) -> pd.DataFrame:
    n = len(codes)
    target_idx, source_idx = np.indices((n, n))
    mask = source_idx != target_idx
    code_arr = np.asarray(codes, dtype=object)
    name_arr = np.asarray(names, dtype=object)
    return pd.DataFrame(
        {
            "src_company_name": name_arr[source_idx[mask]],
            "dst_company_name": name_arr[target_idx[mask]],
            "src_company_id": code_arr[source_idx[mask]],
            "dst_company_id": code_arr[target_idx[mask]],
            "score": values[target_idx[mask], source_idx[mask]],
            "metric_type": metric_type,
        }
    )


def corr_matrices_to_long_df(
    matrices: dict[str, pd.DataFrame],
    stock_price_df: pd.DataFrame,
    stock_codes: Sequence[str] | None = None,
) -> pd.DataFrame:
    """정사각 상관/베타 행렬들을 long DataFrame으로 합친다.

    컬럼: ``src_company_name``, ``dst_company_name``, ``src_company_id``,
    ``dst_company_id``, ``score``, ``metric_type``.
    ID 컬럼은 종목코드. src=출발, dst=목적지. NaN·inf 는 0.
    자기 자신 쌍은 제외한다.
    """
    codes, names = _corr_codes_and_names(stock_price_df, matrices, stock_codes)
    frames = [
        _metric_long_df(
            _metric_matrix_values(matrix, codes),
            metric_type,
            codes,
            names,
        )
        for metric_type, matrix in matrices.items()
    ]
    if not frames:
        return pd.DataFrame(
            columns=[
                "src_company_name",
                "dst_company_name",
                "src_company_id",
                "dst_company_id",
                "score",
                "metric_type",
            ]
        )
    return (
        pd.concat(frames, ignore_index=True)
        .sort_values(
            ["metric_type", "src_company_id", "dst_company_id"],
            kind="mergesort",
        )
        .reset_index(drop=True)
    )


def export_all_stock_corr_long(
    stock_price_df: pd.DataFrame,
    kospi_df: pd.DataFrame,
    *,
    start_date: str = DEFAULT_PRICE_START_DATE,
) -> pd.DataFrame:
    """``stock_price_df`` 전종목의 ``return_corr``·``standardized_beta`` long DataFrame을 반환한다.

    컬럼: src/dst 회사명·종목코드, 산업명·산업코드, score, metric_type.
    회사 ID는 ``node_company.stock_code``. 산업 ID는 ``node_industry.industry_code``.
    산업은 ``edge_in_industry`` → ``node_industry``. NaN·inf는 0.
    """
    all_stock_codes = stock_codes_from_price_df(stock_price_df)
    print(f"  - all_stock_codes={len(all_stock_codes)}", flush=True)
    matrices = {
        "return_corr": calculate_return_corr_matrix(
            stock_price_df,
            stock_codes=all_stock_codes,
            start_date=start_date,
        ),
        "standardized_beta": calculate_standardized_beta_matrix(
            stock_price_df,
            kospi_df,
            stock_codes=all_stock_codes,
            start_date=start_date,
        ),
    }
    corr_long_df = attach_industry_names(
        corr_matrices_to_long_df(
            matrices,
            stock_price_df,
            stock_codes=all_stock_codes,
        )
    )
    print(
        f"  - corr_long_df rows={len(corr_long_df):,} "
        f"columns={list(corr_long_df.columns)}",
        flush=True,
    )
    return corr_long_df


def load_stock_code_company_ids() -> dict[str, int]:
    """``node_company.stock_code`` → ``company_id``. 중복 종목코드는 건너뛴다."""
    with graph_session() as conn:
        with conn.cursor() as cur:
            if not table_exists(cur, NODE_COMPANY_TABLE, schema=graph_schema()):
                raise RuntimeError(
                    f"{graph_schema()}.{NODE_COMPANY_TABLE} 테이블이 없습니다."
                )
            cur.execute(
                sql.SQL(
                    """
                    SELECT stock_code, company_id
                    FROM {}
                    WHERE stock_code IS NOT NULL
                      AND BTRIM(stock_code::text) <> ''
                    """
                ).format(graph_table_ident(NODE_COMPANY_TABLE))
            )
            rows = cur.fetchall()

    grouped: dict[str, set[int]] = {}
    for stock_code, company_id in rows:
        code = str(stock_code).strip().zfill(6)
        grouped.setdefault(code, set()).add(int(company_id))

    mapping: dict[str, int] = {}
    skipped = 0
    for code, company_ids in grouped.items():
        if len(company_ids) != 1:
            skipped += 1
            continue
        mapping[code] = next(iter(company_ids))
    if skipped:
        print(
            f"  - stock_code가 여러 company_id에 매핑되어 제외: {skipped}건",
            flush=True,
        )
    return mapping


def load_stock_code_industries() -> dict[str, tuple[str, str]]:
    """``node_company.stock_code`` → 주력 ``(industry_code, industry_name)``.

    ``edge_in_industry`` 로 company_id에 붙은 industry_code 를 찾고,
    기업당 산업이 여러 개면 ``revenue_share`` 가 가장 큰 것을 쓴다.
    같은 종목코드가 여러 company_id 또는 여러 산업에 매핑되면 제외한다.
    """
    with graph_session() as conn:
        with conn.cursor() as cur:
            for table_name in (
                NODE_COMPANY_TABLE,
                EDGE_IN_INDUSTRY_TABLE,
                NODE_INDUSTRY_TABLE,
            ):
                if not table_exists(cur, table_name, schema=graph_schema()):
                    raise RuntimeError(
                        f"{graph_schema()}.{table_name} 테이블이 없습니다."
                    )
            cur.execute(
                sql.SQL(
                    """
                    SELECT c.stock_code, e.industry_code, n.industry_name
                    FROM {} AS c
                    INNER JOIN (
                        SELECT DISTINCT ON (e.company_id)
                            e.company_id,
                            e.industry_code
                        FROM {} AS e
                        ORDER BY
                            e.company_id,
                            e.revenue_share DESC NULLS LAST,
                            e.industry_code
                    ) AS e ON e.company_id = c.company_id
                    INNER JOIN {} AS n ON n.industry_code = e.industry_code
                    WHERE c.stock_code IS NOT NULL
                      AND BTRIM(c.stock_code::text) <> ''
                    """
                ).format(
                    graph_table_ident(NODE_COMPANY_TABLE),
                    graph_table_ident(EDGE_IN_INDUSTRY_TABLE),
                    graph_table_ident(NODE_INDUSTRY_TABLE),
                )
            )
            rows = cur.fetchall()

    grouped: dict[str, set[tuple[str, str]]] = {}
    for stock_code, industry_code, industry_name in rows:
        code = str(stock_code).strip().zfill(6)
        industry_id = str(industry_code or "").strip()
        name = str(industry_name or "").strip()
        if not industry_id or not name:
            continue
        grouped.setdefault(code, set()).add((industry_id, name))

    mapping: dict[str, tuple[str, str]] = {}
    skipped = 0
    for code, pairs in grouped.items():
        if len(pairs) != 1:
            skipped += 1
            continue
        mapping[code] = next(iter(pairs))
    if skipped:
        print(
            f"  - stock_code가 여러 industry에 매핑되어 제외: {skipped}건",
            flush=True,
        )
    return mapping


def attach_industry_names(corr_long_df: pd.DataFrame) -> pd.DataFrame:
    """``src_company_id``/``dst_company_id``(종목코드)에 산업 코드·명칭을 붙인다."""
    if corr_long_df.empty:
        return pd.DataFrame(columns=CORR_LONG_COLUMNS)

    industry_by_stock = load_stock_code_industries()
    print(
        f"  - stock_code→industry 매핑={len(industry_by_stock):,}건",
        flush=True,
    )
    industry_id_by_stock = {
        stock_code: industry_id
        for stock_code, (industry_id, _name) in industry_by_stock.items()
    }
    industry_name_by_stock = {
        stock_code: name
        for stock_code, (_industry_id, name) in industry_by_stock.items()
    }
    corr_long_df["src_industry_id"] = (
        corr_long_df["src_company_id"].map(industry_id_by_stock).fillna("")
    )
    corr_long_df["dst_industry_id"] = (
        corr_long_df["dst_company_id"].map(industry_id_by_stock).fillna("")
    )
    corr_long_df["src_industry_name"] = (
        corr_long_df["src_company_id"].map(industry_name_by_stock).fillna("")
    )
    corr_long_df["dst_industry_name"] = (
        corr_long_df["dst_company_id"].map(industry_name_by_stock).fillna("")
    )
    return corr_long_df.reindex(columns=CORR_LONG_COLUMNS)


def _pct_change(prices: pd.DataFrame) -> pd.DataFrame:
    try:
        return prices.pct_change(fill_method=None)
    except TypeError:
        return prices.pct_change()


def _unique_keep_first(ids: np.ndarray) -> np.ndarray:
    _, index = np.unique(ids, return_index=True)
    index.sort()
    return index


def window_return_matrix(
    stock_price_df: pd.DataFrame,
    *,
    start_date: str,
    window_days: int = WINDOW_DAYS,
) -> pd.DataFrame:
    """START_DATE 이후 최근 ``window_days`` 일의 종목 수익률 행렬."""
    required = {"base_dt", "stock_code", "close_price"}
    missing = required - set(stock_price_df.columns)
    if missing:
        raise ValueError(f"필수 컬럼이 없습니다: {sorted(missing)}")

    base_dt = pd.to_datetime(stock_price_df["base_dt"], errors="coerce")
    stock_code = stock_price_df["stock_code"].astype(str).str.zfill(6)
    close_price = pd.to_numeric(stock_price_df["close_price"], errors="coerce")
    mask = base_dt.notna() & close_price.notna()
    if not bool(mask.any()):
        raise ValueError("분석할 일간 수익률 데이터가 없습니다.")

    work = pd.DataFrame(
        {
            "base_dt": base_dt.loc[mask].to_numpy(),
            "stock_code": stock_code.loc[mask].to_numpy(),
            "close_price": close_price.loc[mask].to_numpy(),
        }
    )
    work.sort_values(["stock_code", "base_dt"], inplace=True, kind="mergesort")
    work.drop_duplicates(["stock_code", "base_dt"], keep="last", inplace=True)
    prices = work.pivot(index="base_dt", columns="stock_code", values="close_price")
    prices.sort_index(inplace=True)
    returns = _pct_change(prices)
    del prices, work
    returns = returns.loc[returns.index >= pd.Timestamp(start_date)]
    returns.dropna(axis=1, how="all", inplace=True)
    returns.dropna(how="all", inplace=True)
    if returns.empty:
        raise ValueError("분석할 일간 수익률 데이터가 없습니다.")

    available_days = len(returns)
    print(
        f"  - 수익률 표본 available_days={available_days} "
        f"period={returns.index.min().date()}~{returns.index.max().date()} "
        f"window_days={window_days}",
        flush=True,
    )
    if available_days < window_days:
        raise ValueError(
            f"유효 거래일 {available_days}일이 {window_days}일 창보다 짧습니다. "
            f"START_DATE={start_date} 를 더 앞당기세요."
        )
    window_returns = returns.tail(window_days)
    print(
        f"  - 창 구간 {window_returns.index.min().date()}~"
        f"{window_returns.index.max().date()} "
        f"종목={window_returns.shape[1]}",
        flush=True,
    )
    return window_returns


def _pearson_corrcoef(values: np.ndarray) -> np.ndarray:
    n_cols = values.shape[1]
    if n_cols == 0:
        return np.zeros((0, 0), dtype=np.float64)
    if n_cols == 1:
        return np.array([[1.0]], dtype=np.float64)
    with np.errstate(invalid="ignore", divide="ignore"):
        corr = np.corrcoef(values, rowvar=False)
    if corr.ndim == 0:
        return np.array([[float(corr)]], dtype=np.float64)
    return np.where(np.isfinite(corr), corr, 0.0)


def undirected_edge_arrays(
    window_returns: pd.DataFrame,
    stock_to_company: dict[str, int],
    *,
    window_days: int,
) -> tuple[np.ndarray, np.ndarray, np.ndarray]:
    """무방향 (source, target, score) 배열. 유효 거래일 부족 종목은 score=0."""
    codes = [str(code).zfill(6) for code in window_returns.columns]
    mapped = [code for code in codes if code in stock_to_company]
    missing = len(codes) - len(mapped)
    if missing:
        print(
            f"  - node_company.stock_code 없는 종목 제외: {missing}건",
            flush=True,
        )
    if len(mapped) < 2:
        empty = np.empty(0, dtype=np.int64)
        return empty, empty, np.empty(0, dtype=np.float64)

    values = window_returns.loc[:, mapped].to_numpy(dtype=np.float64, copy=False)
    company_ids = np.fromiter(
        (stock_to_company[code] for code in mapped),
        dtype=np.int64,
        count=len(mapped),
    )
    unique_idx = _unique_keep_first(company_ids)
    values = values[:, unique_idx]
    company_ids = company_ids[unique_idx]

    sufficient = np.isfinite(values).sum(axis=0) >= window_days
    n_insufficient = int((~sufficient).sum())
    if n_insufficient:
        print(
            f"  - 창 안에서 {window_days}일을 채우지 못한 종목 score=0: "
            f"{n_insufficient}건",
            flush=True,
        )

    ok_ids = company_ids[sufficient]
    zero_ids = company_ids[~sufficient]
    corr_ok = _pearson_corrcoef(values[:, sufficient])
    del values

    n_ok = ok_ids.size
    n_all = n_ok + zero_ids.size
    if n_all < 2:
        empty = np.empty(0, dtype=np.int64)
        return empty, empty, np.empty(0, dtype=np.float64)

    ids = np.empty(n_all, dtype=np.int64)
    ids[:n_ok] = ok_ids
    ids[n_ok:] = zero_ids
    i_idx, j_idx = np.triu_indices(n_all, k=1)
    src = ids[i_idx]
    dst = ids[j_idx]
    scores = np.zeros(i_idx.size, dtype=np.float64)
    ok_pair = (i_idx < n_ok) & (j_idx < n_ok)
    if n_ok >= 2 and bool(ok_pair.any()):
        scores[ok_pair] = corr_ok[i_idx[ok_pair], j_idx[ok_pair]]
    lo = np.minimum(src, dst)
    hi = np.maximum(src, dst)
    keep = lo != hi
    return lo[keep], hi[keep], scores[keep]


def return_corr_window_matrix(
    stock_price_df: pd.DataFrame,
    *,
    start_date: str,
    window_days: int = WINDOW_DAYS,
) -> pd.DataFrame:
    """START_DATE 이후 최근 ``window_days`` 일 수익률 상관행렬."""
    window_returns = window_return_matrix(
        stock_price_df,
        start_date=start_date,
        window_days=window_days,
    )
    if window_returns.shape[1] < 2:
        raise ValueError("상관을 계산할 종목이 2개 미만입니다.")
    values = window_returns.to_numpy(dtype=np.float64, copy=False)
    sufficient = np.isfinite(values).sum(axis=0) >= window_days
    corr = np.zeros(
        (window_returns.shape[1], window_returns.shape[1]),
        dtype=np.float64,
    )
    ok_idx = np.flatnonzero(sufficient)
    if ok_idx.size:
        corr_ok = _pearson_corrcoef(values[:, ok_idx])
        corr[np.ix_(ok_idx, ok_idx)] = corr_ok
    return pd.DataFrame(
        corr,
        index=window_returns.columns,
        columns=window_returns.columns,
    )


def persist_edge_relates_to(
    source_ids: np.ndarray,
    target_ids: np.ndarray,
    scores: np.ndarray,
    *,
    metric_type: str = METRIC_TYPE,
    window: int = WINDOW_DAYS,
) -> int:
    schema = graph_schema()
    n_rows = int(source_ids.size)
    with graph_session() as conn:
        with conn.cursor() as cur:
            cur.execute("SET lock_timeout = '15s'")
            if not table_exists(cur, EDGE_TABLE, schema=schema):
                raise RuntimeError(
                    f"{schema}.{EDGE_TABLE} 테이블이 없습니다. "
                    "scripts/run/create_ddl_tables.py 에서 edge_relates_to 를 실행하세요."
                )
            cur.execute(
                sql.SQL("DELETE FROM {} WHERE metric_type = %s").format(
                    graph_table_ident(EDGE_TABLE)
                ),
                (metric_type,),
            )
            deleted = cur.rowcount
            print(f"  - 기존 {metric_type} 삭제: {deleted}건", flush=True)
            if n_rows:
                copy_sql = sql.SQL(
                    """
                    COPY {} (
                        source_company_id,
                        target_company_id,
                        score,
                        metric_type,
                        "window",
                        is_directional
                    ) FROM STDIN WITH (FORMAT csv)
                    """
                ).format(graph_table_ident(EDGE_TABLE))
                rounded = np.round(scores.astype(np.float64, copy=False), 6)
                with cur.copy(copy_sql) as copy:
                    for start in range(0, n_rows, COPY_CHUNK_ROWS):
                        stop = min(start + COPY_CHUNK_ROWS, n_rows)
                        chunk = pd.DataFrame(
                            {
                                "source_company_id": source_ids[start:stop],
                                "target_company_id": target_ids[start:stop],
                                "score": rounded[start:stop],
                                "metric_type": metric_type,
                                "window": window,
                                "is_directional": "f",
                            }
                        )
                        copy.write(
                            chunk.to_csv(
                                index=False,
                                header=False,
                                float_format="%.6f",
                            )
                        )
        conn.commit()
    return n_rows


def run_edge_relates_to(
    start_date: str,
    *,
    window_days: int = WINDOW_DAYS,
    metric_type: str = METRIC_TYPE,
) -> int:
    """최근 ``window_days`` 일 ``return_corr`` 을 ``edge_relates_to`` 에 적재한다."""
    start = str(start_date or "").strip()
    if not start:
        raise ValueError("START_DATE 를 입력하세요. 예: 2026-09-01")

    with ThreadPoolExecutor(max_workers=2) as pool:
        price_future = pool.submit(
            load_stock_price_closes,
            start_date=start,
            lookback_days=PRICE_LOOKBACK_DAYS,
        )
        mapping_future = pool.submit(load_stock_code_company_ids)
        stock_price_df = price_future.result()
        stock_to_company = mapping_future.result()
    print(f"  - stock_price_df shape={stock_price_df.shape}", flush=True)
    print(f"  - node_company stock_code 매핑={len(stock_to_company):,}건", flush=True)

    window_returns = window_return_matrix(
        stock_price_df,
        start_date=start,
        window_days=window_days,
    )
    del stock_price_df
    source_ids, target_ids, scores = undirected_edge_arrays(
        window_returns,
        stock_to_company,
        window_days=window_days,
    )
    del window_returns
    inserted = persist_edge_relates_to(
        source_ids,
        target_ids,
        scores,
        metric_type=metric_type,
        window=window_days,
    )
    PIPELINE_LOGGER.info(
        "edge_relates_to persist rows=%s window_days=%s metric_type=%s",
        inserted,
        window_days,
        metric_type,
    )
    return inserted
