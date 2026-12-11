"""``data/stock_price_{START_DATE}_{END_DATE}.csv`` 로 상관행렬을 계산해
``data/stock_corr_matrix_{START_DATE}_{END_DATE}.csv`` 로 남긴다.

  python scripts/run/stock_corr_matrix.py
"""

from __future__ import annotations

import sys
from pathlib import Path

SRC = Path(__file__).resolve().parents[2] / "src"
if str(SRC) not in sys.path:
    sys.path.insert(0, str(SRC))

from crg_stock_corr_matrix.pipeline.analysis.main import run_stock_corr_matrix  # noqa: E402

if __name__ == "__main__":
    START_DATE = "20250901"
    END_DATE = "20261120"
    run_stock_corr_matrix(START_DATE, END_DATE)
