#!/usr/bin/env python
"""Print fig13 pre-open rails for one SZ159980 regime page, or a listing directory.

Run with the research interpreter. The vnpy process does not import etf_daily.
"""

import json
import sys
from pathlib import Path

ETF_SRC = Path("/home/huangtuo/etf-daily/src")
if str(ETF_SRC) not in sys.path:
    sys.path.insert(0, str(ETF_SRC))

from etf_daily.lib.fair_path_band_signals import load_ohlcv_from_regime_html  # noqa: E402
from etf_daily.lib.short_horizon_bands import next_session_rails  # noqa: E402


def rails_for_page(path: Path) -> dict:
    """Return next-session rails for one regime page."""
    close, ohlcv = load_ohlcv_from_regime_html(path)
    if close.empty or ohlcv.empty:
        raise ValueError(f"页面没有收盘价: {path}")
    lower = next_session_rails(close, 5, q=0.75)
    upper = next_session_rails(close, 5, q=0.95)
    as_of = close.index[-1]
    payload = {
        "as_of": as_of.strftime("%Y-%m-%d") if hasattr(as_of, "strftime") else str(as_of)[:10],
        "prev_close": float(close.iloc[-1]),
        "path": float(lower["path"]),
        "lower": float(lower["p95_lower"]),
        "upper": float(upper["p95_upper"]),
        "bars": int(len(close)),
        "source": str(path),
    }
    name = path.name
    parts = name.split("_")
    if len(parts) >= 3 and parts[0] == "regime" and parts[1] == "transition":
        payload["code"] = parts[2]
    if not all(payload[key] == payload[key] and payload[key] > 0 for key in ("prev_close", "path", "lower", "upper")):
        raise ValueError(f"外推轨道无效: {path}")
    if not payload["lower"] < payload["upper"]:
        raise ValueError(f"下轨必须低于上轨: {path}")
    return payload


def main() -> int:
    """Read one HTML path, or every adaptive page in a listing directory."""
    if len(sys.argv) == 3 and sys.argv[1] == "--dir":
        folder = Path(sys.argv[2])
        if not folder.is_dir():
            print(f"找不到上市目录: {folder}", file=sys.stderr)
            return 1
        rows = []
        errors = []
        for path in sorted(folder.glob("regime_transition_*_adaptive.html")):
            try:
                rows.append(rails_for_page(path))
            except Exception as exc:  # noqa: BLE001
                errors.append({"source": str(path), "error": str(exc)})
        print(json.dumps({"rails": rows, "errors": errors}, ensure_ascii=False))
        return 0 if rows else 1
    if len(sys.argv) != 2:
        print("用法: fig13_compute.py <regime html> | fig13_compute.py --dir <listing dir>", file=sys.stderr)
        return 1
    path = Path(sys.argv[1])
    if not path.is_file():
        print(f"找不到页面: {path}", file=sys.stderr)
        return 1
    try:
        payload = rails_for_page(path)
    except Exception as exc:  # noqa: BLE001
        print(str(exc), file=sys.stderr)
        return 1
    print(json.dumps(payload, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    sys.exit(main())
