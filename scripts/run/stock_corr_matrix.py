"""전종목 상관행렬을 ``source.stock_corr_matrix`` 에 적재한다.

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
    START_DATE = "2025-09-01"
    END_DATE = "2026-11-11"
    run_stock_corr_matrix(START_DATE, END_DATE)
