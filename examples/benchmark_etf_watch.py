#!/usr/bin/env python
"""Offline layered replay through vn.py EventEngine and BaseGateway.on_tick."""

from __future__ import annotations

import argparse
import json
import sys
import tempfile
import time
from datetime import datetime, timedelta
from pathlib import Path
from zoneinfo import ZoneInfo

from vnpy.event import EventEngine
from vnpy.trader.constant import Exchange
from vnpy.trader.engine import MainEngine
from vnpy.trader.event import EVENT_TICK
from vnpy.trader.object import TickData

sys.path.insert(0, str(Path(__file__).resolve().parent))

from etf_pool import Instrument
from etf_pool_runtime import LayeredEngine, PoolStore, ReplayGateway, percentile
from fig13_alerts import Fig13Monitor

CHINA = ZoneInfo("Asia/Shanghai")
RAILS_159980 = {
    "as_of": "2026-12-18",
    "valid_on": "2026-12-21",
    "prev_close": 1.842,
    "path": 1.861883,
    "lower": 1.835768,
    "upper": 1.914934,
    "model": "fig13-preopen-p75-p95",
    "source": "benchmark",
    "code": "SZ159980",
}


def make_tick(vt_symbol: str, last: float, moment: datetime, *, high: float | None = None, low: float | None = None) -> TickData:
    symbol, exchange_name = vt_symbol.split(".", 1)
    tick = TickData(
        symbol=symbol,
        exchange=Exchange[exchange_name],
        datetime=moment,
        name=symbol,
        last_price=last,
        open_price=1.850,
        high_price=last if high is None else high,
        low_price=last if low is None else low,
        pre_close=1.842,
        gateway_name="REPLAY",
    )
    tick.extra = {"quote_time_ok": True, "received_at": time.perf_counter()}
    return tick


def universe(count: int) -> list[Instrument]:
    rows = []
    for index in range(count):
        if index % 2 == 0:
            symbol = f"{159000 + (index % 900):06d}"[-6:]
            # Keep unique SZ codes.
            symbol = f"15{index:04d}"
            rows.append(Instrument(f"SZ{symbol}", symbol, "SZ", "2020-01-01", "2026-12-18"))
        else:
            symbol = f"51{index:04d}"
            rows.append(Instrument(f"SH{symbol}", symbol, "SH", "2020-01-01", "2026-12-18"))
    # Always include 159980 as the first focus name.
    rows[0] = Instrument("SZ159980", "159980", "SZ", "2019-12-24", "2026-12-18")
    return rows


def run_engine(instruments: list[Instrument], focus: set[str], store_path: Path) -> tuple[MainEngine, ReplayGateway, LayeredEngine, PoolStore]:
    store = PoolStore(store_path)
    engine = LayeredEngine(
        session="2026-12-21",
        focus=focus,
        instruments={item.vt_symbol: item for item in instruments},
        rails={"SZ159980": RAILS_159980},
        rules=[],
        store=store,
    )
    event_engine = EventEngine()
    main_engine = MainEngine(event_engine)
    gateway = ReplayGateway(event_engine, "REPLAY")
    main_engine.gateways["REPLAY"] = gateway
    event_engine.register(EVENT_TICK, engine.on_event)
    return main_engine, gateway, engine, store


def sequential_touches(prices: list[float]) -> list[str]:
    monitor = Fig13Monitor(RAILS_159980)
    kinds: list[str] = []
    start = datetime(2026, 12, 21, 9, 30, 5, tzinfo=CHINA)
    for index, price in enumerate(prices):
        moment = start + timedelta(seconds=5 * index)
        for item in monitor.on_quote(
            quote_moment=moment,
            now=moment,
            last=price,
            open_price=1.850,
            high=price,
            low=price,
            pre_close=1.842,
            quote_time_ok=True,
        ):
            text = item["text"]
            if "下穿下轨P75" in text or "上穿下轨P75" in text:
                kinds.append("下穿下轨P75" if "下穿下轨P75" in text else "上穿下轨P75")
    return kinds


def drain_events(event_engine: EventEngine, timeout: float = 5) -> None:
    deadline = time.time() + timeout
    while time.time() < deadline:
        if event_engine._queue.qsize() == 0:
            time.sleep(0.01)
            if event_engine._queue.qsize() == 0:
                return
        time.sleep(0.005)


def burst(count: int) -> dict:
    instruments = universe(count)
    focus = {item.vt_symbol for item in instruments[: min(50, count)]}
    with tempfile.TemporaryDirectory() as tmp:
        main_engine, gateway, engine, store = run_engine(instruments, focus, Path(tmp) / "bench.sqlite")
        moment = datetime(2026, 12, 21, 9, 30, 5, tzinfo=CHINA)
        started = time.perf_counter()
        for item in instruments:
            gateway.publish(make_tick(item.vt_symbol, 1.850, moment))
        drain_events(main_engine.event_engine)
        engine.wait_idle(10)
        elapsed = time.perf_counter() - started
        # Rule latency excludes the later SQLite flush.
        result = {
            "count": count,
            "elapsed": elapsed,
            "processed": engine.processed,
            "max_depth": engine.max_depth,
            "p99_focus_ms": percentile(engine.latencies, 99) * 1000,
        }
        engine.close()
        store.close()
        main_engine.close()
        return result


def paced(minutes: float, names: int, focus_n: int, pool_seconds: int, focus_seconds: int) -> dict:
    instruments = universe(names)
    focus = {item.vt_symbol for item in instruments[:focus_n]}
    pool = [item for item in instruments if item.vt_symbol not in focus]
    with tempfile.TemporaryDirectory() as tmp:
        main_engine, gateway, engine, store = run_engine(instruments, focus, Path(tmp) / "bench.sqlite")
        start = datetime(2026, 12, 21, 9, 30, 0, tzinfo=CHINA)
        steps = int(minutes * 60)
        depths = []
        started = time.perf_counter()
        published = 0
        for second in range(steps):
            moment = start + timedelta(seconds=second)
            batch = []
            if second % focus_seconds == 0:
                batch.extend(item for item in instruments if item.vt_symbol in focus)
            if second % pool_seconds == 0:
                batch.extend(pool)
            for item in batch:
                last = 1.850
                if item.vt_symbol == "159980.SZSE":
                    sequence = [1.850, 1.838, 1.835, 1.834, 1.837, 1.835]
                    last = sequence[(second // focus_seconds) % len(sequence)]
                gateway.publish(make_tick(item.vt_symbol, last, moment))
                published += 1
            drain_events(main_engine.event_engine, 5)
            engine.wait_idle(5)
            depths.append(main_engine.event_engine._queue.qsize() + engine.depth())
        drain_events(main_engine.event_engine, 15)
        engine.wait_idle(15)
        elapsed = time.perf_counter() - started
        growing = len(depths) > 10 and depths[-1] > depths[len(depths) // 2] + 50
        result = {
            "minutes": minutes,
            "published": published,
            "processed": engine.processed,
            "elapsed": elapsed,
            "p99_focus_ms": percentile(engine.latencies, 99) * 1000,
            "max_depth": max(depths) if depths else 0,
            "queue_grew": growing,
        }
        engine.close()
        store.close()
        main_engine.close()
        return result


def touch_replay() -> dict:
    prices = [1.850, 1.838, 1.835, 1.834, 1.837, 1.835]
    expected = sequential_touches(prices)
    instruments = [Instrument("SZ159980", "159980", "SZ", "2019-12-24", "2026-12-18")]
    with tempfile.TemporaryDirectory() as tmp:
        db = Path(tmp) / "touch.sqlite"
        main_engine, gateway, engine, store = run_engine(instruments, {"159980.SZSE"}, db)
        start = datetime(2026, 12, 21, 9, 30, 5, tzinfo=CHINA)
        for index, price in enumerate(prices):
            gateway.publish(make_tick("159980.SZSE", price, start + timedelta(seconds=5 * index)))
        drain_events(main_engine.event_engine)
        engine.wait_idle(5)
        pending = store.pending()
        kinds = []
        for item in pending:
            text = item["text"]
            if "下穿下轨P75" in text:
                kinds.append("下穿下轨P75")
            elif "上穿下轨P75" in text:
                kinds.append("上穿下轨P75")
        engine.close()
        store.close()
        main_engine.close()
    return {"expected": expected, "got": kinds, "match": kinds == expected}


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="离线回放分层盯盘容量")
    parser.add_argument("--minutes", type=float, default=30)
    parser.add_argument("--quick", action="store_true")
    args = parser.parse_args(argv)
    minutes = 1 if args.quick else args.minutes
    report = {
        "burst_1000": burst(1000),
        "burst_2000": burst(2000),
        "paced": paced(minutes, 1000, 50, 60, 5),
        "stress": paced(min(minutes, 2), 2000, 100, 60, 3),
        "touches": touch_replay(),
    }
    print(json.dumps(report, ensure_ascii=False, indent=2))
    paced_ok = (
        report["paced"]["p99_focus_ms"] < 500
        and not report["paced"]["queue_grew"]
        and report["burst_1000"]["elapsed"] < 2
        and report["touches"]["match"]
    )
    return 0 if paced_ok else 1


if __name__ == "__main__":
    sys.exit(main())
