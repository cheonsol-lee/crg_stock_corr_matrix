"""시세 ``return_corr`` 을 ``graph.edge_relates_to`` 에 적재한다.

  python scripts/run/edge_relates_to.py
"""

from __future__ import annotations

import sys
from pathlib import Path

SRC = Path(__file__).resolve().parents[2] / "src"
if str(SRC) not in sys.path:
    sys.path.insert(0, str(SRC))

from crg_stock_corr_matrix.pipeline.analysis.main import run_edge_relates_to  # noqa: E402

if __name__ == "__main__":
    START_DATE = "2025-09-01"
    WINDOW = 120
    run_edge_relates_to(START_DATE, WINDOW)
