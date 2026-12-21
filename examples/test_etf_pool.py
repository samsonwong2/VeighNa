"""Offline checks for the layered ETF pool watcher."""

from __future__ import annotations

import sys
import tempfile
import time
import unittest
from datetime import date, datetime
from pathlib import Path
from zoneinfo import ZoneInfo

from vnpy.event import EventEngine
from vnpy.trader.constant import Exchange
from vnpy.trader.engine import MainEngine
from vnpy.trader.event import EVENT_TICK
from vnpy.trader.object import TickData

sys.path.insert(0, str(Path(__file__).resolve().parent))

import etf_pool
from etf_pool_runtime import DualCadenceFeed, FeishuOutbox, LayeredEngine, PoolStore, ReplayGateway
from fig13_alerts import Fig13Monitor

CHINA = ZoneInfo("Asia/Shanghai")
RAILS = {
    "SZ159980": {
        "as_of": "2026-12-18",
        "valid_on": "2026-12-21",
        "prev_close": 1.842,
        "path": 1.861883,
        "lower": 1.835768,
        "upper": 1.914934,
        "model": "fig13-preopen-p75-p95",
        "source": "fixture",
        "code": "SZ159980",
    },
    "SH512530": {
        "as_of": "2026-12-18",
        "valid_on": "2026-12-21",
        "prev_close": 1.000,
        "path": 1.010000,
        "lower": 0.990000,
        "upper": 1.050000,
        "model": "fig13-preopen-p75-p95",
        "source": "fixture",
        "code": "SH512530",
    },
}


def tick(vt: str, last: float, clock: str, *, high: float | None = None, low: float | None = None, pre_close: float = 1.842) -> TickData:
    symbol, exchange = vt.split(".", 1)
    moment = datetime.strptime(f"2026-12-21 {clock}", "%Y-%m-%d %H:%M:%S").replace(tzinfo=CHINA)
    item = TickData(
        symbol=symbol,
        exchange=Exchange[exchange],
        datetime=moment,
        name=symbol,
        last_price=last,
        open_price=1.850,
        high_price=last if high is None else high,
        low_price=last if low is None else low,
        pre_close=pre_close,
        gateway_name="REPLAY",
    )
    item.extra = {"quote_time_ok": True, "received_at": time.perf_counter()}
    return item


class PoolRuntimeTest(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.store = PoolStore(Path(self.tmp.name) / "pool.sqlite")
        instruments = {
            "159980.SZSE": etf_pool.Instrument("SZ159980", "159980", "SZ", "2019-12-24", "2026-12-18"),
            "512530.SSE": etf_pool.Instrument("SH512530", "512530", "SH", "2019-09-23", "2026-12-18"),
            "510300.SSE": etf_pool.Instrument("SH510300", "510300", "SH", "2012-05-04", "2026-12-18"),
        }
        self.engine = LayeredEngine(
            session="2026-12-21",
            focus={"159980.SZSE", "512530.SSE"},
            instruments=instruments,
            rails=RAILS,
            rules=[etf_pool.PoolRule("510300.SSE", "pct", 1.0)],
            store=self.store,
        )
        self.event_engine = EventEngine()
        self.main_engine = MainEngine(self.event_engine)
        self.gateway = ReplayGateway(self.event_engine, "REPLAY")
        self.main_engine.gateways["REPLAY"] = self.gateway
        self.event_engine.register(EVENT_TICK, self.engine.on_event)

    def tearDown(self) -> None:
        self.engine.close()
        self.store.close()
        self.main_engine.close()
        self.tmp.cleanup()

    def publish(self, item: TickData) -> None:
        self.gateway.publish(item)
        deadline = time.time() + 3
        while time.time() < deadline and self.main_engine.event_engine._queue.qsize():
            time.sleep(0.005)
        self.engine.wait_idle(3)
        self.store.flush()

    def texts(self) -> list[str]:
        return [item["text"] for item in self.store.pending()]

    def test_focus_round_trip_matches_fig13(self) -> None:
        for clock, price in (
            ("09:30:05", 1.850),
            ("10:00:00", 1.838),
            ("10:00:05", 1.835),
            ("10:00:10", 1.834),
            ("10:00:15", 1.837),
            ("10:00:20", 1.835),
        ):
            self.publish(tick("159980.SZSE", price, clock))
        kinds = [text for text in self.texts() if "P75" in text and "区间补报" not in text and "开盘" not in text]
        self.assertEqual(sum("下穿下轨P75" in text for text in kinds), 2)
        self.assertEqual(sum("上穿下轨P75" in text for text in kinds), 1)

    def test_symbols_do_not_share_touch_counts(self) -> None:
        self.publish(tick("159980.SZSE", 1.850, "09:30:05"))
        self.publish(tick("512530.SSE", 1.000, "09:30:05", pre_close=1.000))
        self.publish(tick("159980.SZSE", 1.835, "10:00:05"))
        texts = self.texts()
        self.assertTrue(any("159980" in text and "下穿下轨P75" in text for text in texts))
        self.assertFalse(any("512530" in text and "下穿下轨P75" in text for text in texts))

    def test_duplicate_and_out_of_order_are_ignored(self) -> None:
        self.publish(tick("159980.SZSE", 1.850, "10:00:00"))
        self.publish(tick("159980.SZSE", 1.850, "10:00:00"))
        self.publish(tick("159980.SZSE", 1.840, "09:59:00"))
        monitor = self.engine.monitors["159980.SZSE"]
        self.assertEqual(monitor.state.last, 1.850)

    def test_t1_focus_does_not_simulate(self) -> None:
        self.publish(tick("512530.SSE", 0.980, "09:30:05", high=0.980, low=0.980, pre_close=1.000))
        self.publish(tick("512530.SSE", 1.000, "10:10:00", high=1.000, low=0.980, pre_close=1.000))
        monitor = self.engine.monitors["512530.SSE"]
        self.assertFalse(monitor.simulate)
        self.assertFalse(monitor.state.sim_entered)

    def test_scan_hit_is_not_a_focus_alert(self) -> None:
        self.publish(tick("510300.SSE", 1.900, "10:00:00", pre_close=1.842))
        pending = self.store.pending()
        self.assertTrue(any(not item["focus"] and "全池扫描" in item["text"] for item in pending))

    def test_restart_keeps_event_ids(self) -> None:
        self.publish(tick("159980.SZSE", 1.850, "09:30:05"))
        self.publish(tick("159980.SZSE", 1.835, "10:00:05"))
        first = {item["id"] for item in self.store.pending()}
        self.engine.close()
        restored = LayeredEngine(
            session="2026-12-21",
            focus={"159980.SZSE"},
            instruments=self.engine.instruments,
            rails=RAILS,
            rules=[],
            store=self.store,
        )
        self.engine = restored
        self.event_engine.register(EVENT_TICK, restored.on_event)
        self.publish(tick("159980.SZSE", 1.835, "10:00:05"))
        second = {item["id"] for item in self.store.pending()}
        self.assertEqual(first, second)

    def test_failed_send_stays_pending(self) -> None:
        self.publish(tick("159980.SZSE", 1.850, "09:30:05"))
        outbox = FeishuOutbox(self.store, lambda _text: False, observe=False)
        outbox.flush()
        pending = self.store.pending()
        self.assertTrue(pending)
        self.assertGreaterEqual(pending[0]["attempts"], 1)

    def test_scan_hits_are_summarized(self) -> None:
        self.publish(tick("510300.SSE", 1.900, "10:00:00", pre_close=1.842))
        outbox = FeishuOutbox(self.store, lambda _text: True, observe=True)
        outbox.flush()
        self.assertTrue(any(text.startswith("【全池汇总】") for text in outbox.observed))
        self.assertEqual(self.store.pending(), [])

    def test_observe_does_not_call_sender(self) -> None:
        called = []
        self.publish(tick("159980.SZSE", 1.850, "09:30:05"))
        outbox = FeishuOutbox(self.store, lambda text: called.append(text) or True, observe=True)
        outbox.flush()
        self.assertEqual(called, [])
        self.assertEqual(self.store.pending(), [])


class FeedScheduleTest(unittest.TestCase):
    def test_focus_and_pool_use_separate_batches(self) -> None:
        published: list[str] = []

        class Sink:
            def publish(self, tick: TickData) -> None:
                published.append(tick.vt_symbol)

        def fetcher(symbols: list[str]) -> dict[str, str]:
            payloads = {}
            for sina in symbols:
                payloads[sina] = (
                    "测试,1.850,1.842,1.851,1.860,1.840,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,"
                    "2026-12-21,10:00:00,00"
                )
            return payloads

        instruments = [
            etf_pool.Instrument("SZ159980", "159980", "SZ", "2019-12-24", "2026-12-18"),
            etf_pool.Instrument("SH510300", "510300", "SH", "2012-05-04", "2026-12-18"),
        ]
        feed = DualCadenceFeed(Sink(), instruments, {"159980.SZSE"}, fetcher=fetcher, batch_size=1, max_inflight=1)
        feed.poll("focus")
        feed.poll("pool")
        self.assertEqual(published, ["159980.SZSE", "510300.SSE"])
        self.assertEqual(feed.stats["focus_rounds"], 1)
        self.assertEqual(feed.stats["pool_rounds"], 1)


class PoolInputTest(unittest.TestCase):
    def test_calendar_marks_monday_and_rejects_sunday(self) -> None:
        days = etf_pool.load_calendar()
        self.assertIsNotNone(days)
        assert days is not None
        self.assertIn(date(2026, 12, 21), days)
        self.assertIsNone(etf_pool.session_pair(date(2026, 12, 20), days))
        pair = etf_pool.session_pair(date(2026, 12, 21), days)
        self.assertEqual(pair, (date(2026, 12, 18), date(2026, 12, 21)))

    def test_candidate_pool_has_about_a_thousand_etfs(self) -> None:
        rows = etf_pool.load_instruments(as_of=date(2026, 12, 18))
        self.assertGreaterEqual(len(rows), 1000)
        self.assertTrue(any(item.code == "SZ159980" and item.t0 for item in rows))
        self.assertTrue(any(item.code == "SH512530" and not item.t0 for item in rows))

    def test_missing_rule_file_is_empty(self) -> None:
        self.assertEqual(etf_pool.load_rules(Path("/tmp/missing-etf-pool-rules.csv")), [])

    def test_listing_dir_has_67_codes(self) -> None:
        codes = etf_pool.listing_codes(date(2026, 12, 18))
        self.assertEqual(len(codes), 67)
        self.assertIn("SZ159980", codes)
        self.assertIn("SH518880", codes)
        self.assertNotIn("SH510050", codes)

    def test_listing_filter_keeps_only_page_codes(self) -> None:
        codes = etf_pool.listing_codes(date(2026, 12, 18))
        known = etf_pool.load_instruments(as_of=date(2026, 12, 18))
        rows = etf_pool.instruments_for_codes(codes, known)
        self.assertEqual({item.code for item in rows}, set(codes))
        self.assertEqual(len(rows), 67)
        self.assertTrue(all(item.vt_symbol for item in rows))

    def test_listing_names_use_focus_touch_not_scan_summary(self) -> None:
        instruments = {
            "159980.SZSE": etf_pool.Instrument("SZ159980", "159980", "SZ", "2019-12-24", "2026-12-18"),
            "512530.SSE": etf_pool.Instrument("SH512530", "512530", "SH", "2019-09-23", "2026-12-18"),
        }
        with tempfile.TemporaryDirectory() as tmp:
            store = PoolStore(Path(tmp) / "listing.sqlite")
            engine = LayeredEngine(
                session="2026-12-21",
                focus=set(instruments),
                instruments=instruments,
                rails=RAILS,
                rules=[etf_pool.PoolRule("*", "pct", 0.1)],
                store=store,
            )
            event_engine = EventEngine()
            main_engine = MainEngine(event_engine)
            gateway = ReplayGateway(event_engine, "REPLAY")
            main_engine.gateways["REPLAY"] = gateway
            event_engine.register(EVENT_TICK, engine.on_event)
            for item in (
                tick("159980.SZSE", 1.850, "09:30:05"),
                tick("512530.SSE", 1.000, "09:30:05", pre_close=1.000),
                tick("159980.SZSE", 1.835, "10:00:05"),
                tick("512530.SSE", 0.989, "10:00:05", pre_close=1.000),
            ):
                gateway.publish(item)
            deadline = time.time() + 3
            while time.time() < deadline and main_engine.event_engine._queue.qsize():
                time.sleep(0.005)
            engine.wait_idle(3)
            store.flush()
            pending = store.pending()
            engine.close()
            store.close()
            main_engine.close()
        self.assertTrue(any(item["focus"] and "159980" in item["text"] and "下穿下轨P75" in item["text"] for item in pending))
        self.assertTrue(any(item["focus"] and "512530" in item["text"] and "P75" in item["text"] for item in pending))
        self.assertFalse(any("全池扫描" in item["text"] for item in pending))

    def test_close_summary_only_for_touched_listing_names(self) -> None:
        instruments = {
            "159980.SZSE": etf_pool.Instrument("SZ159980", "159980", "SZ", "2019-12-24", "2026-12-18"),
            "512530.SSE": etf_pool.Instrument("SH512530", "512530", "SH", "2019-09-23", "2026-12-18"),
        }
        with tempfile.TemporaryDirectory() as tmp:
            store = PoolStore(Path(tmp) / "close.sqlite")
            engine = LayeredEngine(
                session="2026-12-21",
                focus=set(instruments),
                instruments=instruments,
                rails=RAILS,
                rules=[],
                store=store,
            )
            event_engine = EventEngine()
            main_engine = MainEngine(event_engine)
            gateway = ReplayGateway(event_engine, "REPLAY")
            main_engine.gateways["REPLAY"] = gateway
            event_engine.register(EVENT_TICK, engine.on_event)
            for item in (
                tick("159980.SZSE", 1.850, "09:30:05"),
                tick("512530.SSE", 1.000, "09:30:05", pre_close=1.000),
                tick("159980.SZSE", 1.835, "10:00:05"),
                tick("512530.SSE", 1.010, "10:00:05", pre_close=1.000),
                tick("159980.SZSE", 1.860, "15:00:05"),
                tick("512530.SSE", 1.010, "15:00:05", pre_close=1.000),
            ):
                gateway.publish(item)
            deadline = time.time() + 3
            while time.time() < deadline and main_engine.event_engine._queue.qsize():
                time.sleep(0.005)
            engine.wait_idle(3)
            store.flush()
            pending = store.pending()
            engine.close()
            store.close()
            main_engine.close()
        close_texts = [item["text"] for item in pending if "收盘汇总" in item["text"]]
        self.assertEqual(len(close_texts), 1)
        self.assertIn("159980", close_texts[0])
        self.assertFalse(any("512530" in text for text in close_texts))

    def test_batch_rails_include_159980(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            rails = etf_pool.freeze_pool_rails(
                date(2026, 12, 21),
                calendar=etf_pool.load_calendar(),
                rails_dir=Path(tmp),
            )
        self.assertIsNotNone(rails)
        assert rails is not None
        self.assertIn("SZ159980", rails)
        self.assertAlmostEqual(rails["SZ159980"]["lower"], 1.835768, places=5)
        self.assertGreaterEqual(len(rails), 60)


if __name__ == "__main__":
    unittest.main()
