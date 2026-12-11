"""개장일 시세를 ``source.stock_price`` 에 적재하고 ``data/stock_price_{STOCK_START_DT}_{STOCK_END_DT}.csv`` 로 남긴다.

  python scripts/run/stock_price.py
"""

from __future__ import annotations

import sys
from pathlib import Path

SRC = Path(__file__).resolve().parents[2] / "src"
if str(SRC) not in sys.path:
    sys.path.insert(0, str(SRC))

from crg_stock_corr_matrix.pipeline.collection.main import run_stock_price  # noqa: E402

if __name__ == "__main__":
    STOCK_START_DT = "20261201"
    STOCK_END_DT = "20261211"
    STOCK_PERSIST = True

    run_stock_price(STOCK_START_DT, STOCK_END_DT, persist=STOCK_PERSIST)
