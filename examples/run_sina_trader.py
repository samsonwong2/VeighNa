#!/usr/bin/env python
"""Open VeighNa Trader with only the Sina ETF quote gateway."""

import os
import sys
from pathlib import Path

os.environ.setdefault("QT_QPA_PLATFORM", "wayland")
sys.path.insert(0, str(Path(__file__).resolve().parent))

from vnpy.event import EventEngine
from vnpy.trader.engine import MainEngine
from vnpy.trader.object import SubscribeRequest
from vnpy.trader.ui import MainWindow, create_qapp

from sina_gateway import SinaGateway
from watch_etf import load_watchlist


def build() -> tuple:
    """Create the main window, connect SINA, and subscribe the watchlist."""
    qapp = create_qapp("VeighNa Trader")
    event_engine = EventEngine()
    main_engine = MainEngine(event_engine)
    main_engine.add_gateway(SinaGateway)
    main_window = MainWindow(main_engine, event_engine)
    main_window.showMaximized()
    qapp.processEvents()
    main_engine.connect({}, SinaGateway.default_name)
    for target in load_watchlist() or []:
        main_engine.subscribe(
            SubscribeRequest(symbol=target.symbol, exchange=target.exchange),
            SinaGateway.default_name,
        )
    return qapp, main_engine, main_window


def main() -> None:
    """Show the window and run until it is closed."""
    qapp, _main_engine, _main_window = build()
    qapp.exec()


if __name__ == "__main__":
    main()
