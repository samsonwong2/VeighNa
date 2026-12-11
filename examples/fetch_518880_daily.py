#!/usr/bin/env python
"""Keep the previous command pointed at the multi-ETF watcher."""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

from watch_etf import main


if __name__ == "__main__":
    sys.exit(main())
