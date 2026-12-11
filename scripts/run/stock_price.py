"""개장일 시세를 수집해 ``data/stock_price_{START_DATE}_{END_DATE}.csv`` 로만 남긴다.

DB는 조회하지도 저장하지도 않는다.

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
    START_DATE = "20261201"
    END_DATE = "20261211"
    PERSIST = False

    run_stock_price(START_DATE, END_DATE, persist=PERSIST)
