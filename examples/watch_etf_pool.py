#!/usr/bin/env python
"""Layered ETF watch: slow pool scan plus a fast focus list.

Does not place orders. Default is observe-only and does not post to Feishu.
"""

from __future__ import annotations

import argparse
import sys
import time
from datetime import datetime
from pathlib import Path

from vnpy.event import EventEngine
from vnpy.trader.engine import MainEngine
from vnpy.trader.event import EVENT_TICK

from etf_pool import (
    code_from_vt,
    freeze_pool_rails,
    instruments_for_codes,
    listing_codes,
    load_focus,
    load_instruments,
    load_rules,
    load_settings,
    session_pair,
)
from etf_pool_runtime import DualCadenceFeed, FeishuOutbox, LayeredEngine, PoolStore, ReplayGateway
from sina_gateway import CHINA_TZ, in_continuous_auction
from watch_etf import post_feishu

EXAMPLES_DIR = Path(__file__).resolve().parent


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="分层盯盘沪深 ETF")
    parser.add_argument("--notify", action="store_true", help="向飞书发送提醒。默认只观察，不发群消息")
    parser.add_argument("--limit", type=int, default=0, help="只取候选池前 N 只，0 表示全部")
    parser.add_argument("--listing", action="store_true", help="只盯上一交易日上市页面里的标的，并全部按重点跟踪")
    args = parser.parse_args(argv)

    now = datetime.now(CHINA_TZ)
    pair = session_pair(now.date())
    if pair is None:
        return 1
    as_of, session = pair
    instruments = load_instruments(as_of=as_of)
    if args.listing:
        codes = listing_codes(as_of)
        if not codes:
            print("上市页面目录里没有可盯的标的", file=sys.stderr)
            return 1
        instruments = instruments_for_codes(codes, instruments)
        focus = {item.vt_symbol for item in instruments}
    else:
        if args.limit > 0:
            instruments = instruments[: args.limit]
        if not instruments:
            print("候选池是空的", file=sys.stderr)
            return 1
        focus = set(load_focus())
        known = {item.vt_symbol for item in instruments}
        missing = sorted(focus - known)
        if missing:
            print("重点名单不在候选池: " + ",".join(missing), file=sys.stderr)
        focus &= known
    if not instruments:
        print("候选池是空的", file=sys.stderr)
        return 1
    rails = freeze_pool_rails(session) or {}
    settings = load_settings()
    store = PoolStore()
    engine = LayeredEngine(
        session=session.isoformat(),
        focus=focus,
        instruments={item.vt_symbol: item for item in instruments},
        rails=rails,
        rules=load_rules(),
        store=store,
        queue_soft_limit=settings["queue_soft_limit"],
    )
    outbox = FeishuOutbox(store, lambda text: post_feishu("POOL", text), observe=not args.notify)
    outbox.start()

    event_engine = EventEngine()
    main_engine = MainEngine(event_engine)
    gateway = ReplayGateway(event_engine, "REPLAY")
    main_engine.gateways["REPLAY"] = gateway
    event_engine.register(EVENT_TICK, engine.on_event)

    feed = DualCadenceFeed(
        gateway,
        instruments,
        focus,
        pool_seconds=settings["pool_seconds"],
        focus_seconds=settings["focus_seconds"],
        batch_size=settings["batch_size"],
        max_inflight=settings["max_inflight"],
    )
    print(
        f"分层盯盘 {session.isoformat()} 候选 {len(instruments)} 重点 {len(focus)} "
        f"轨道 {len(rails)} 上一交易日 {as_of.isoformat()}"
    )
    if in_continuous_auction(now) or now.time().hour < 15:
        feed.start()
        try:
            while True:
                clock = datetime.now(CHINA_TZ)
                if clock.time().hour > 15 or (clock.time().hour == 15 and clock.time().minute >= 5):
                    break
                if engine.pool_slow:
                    feed.slow_pool = True
                    print("队列接近上限，已放慢全池扫描", file=sys.stderr)
                time.sleep(1)
        except KeyboardInterrupt:
            pass
        feed.close()
    else:
        feed.poll("focus")
        feed.poll("pool")

    engine.wait_idle(10)
    engine.close()
    outbox.close()
    store.close()
    main_engine.close()
    print(
        f"处理 {engine.processed} 条，重点 P99 {0 if not engine.latencies else sorted(engine.latencies)[int(0.99*(len(engine.latencies)-1))]*1000:.1f} ms"
    )
    _ = code_from_vt
    return 0


if __name__ == "__main__":
    sys.exit(main())
