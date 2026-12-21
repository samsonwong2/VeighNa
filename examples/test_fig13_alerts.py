"""Offline checks for fig13 rails, touches, and the one-round simulation."""

import json
import sys
import tempfile
import unittest
from datetime import date, datetime
from pathlib import Path
from zoneinfo import ZoneInfo

sys.path.insert(0, str(Path(__file__).resolve().parent))

import fig13_alerts as fig13
import watch_etf

CHINA = ZoneInfo("Asia/Shanghai")
RAILS = {
    "as_of": "2026-12-18",
    "valid_on": "2026-12-21",
    "prev_close": 1.842,
    "path": 1.861883,
    "lower": 1.835768,
    "upper": 1.914934,
    "model": fig13.MODEL,
    "source": "fixture",
}


def moment(text: str) -> datetime:
    return datetime.strptime(text, "%Y-%m-%d %H:%M:%S").replace(tzinfo=CHINA)


class Fig13AlertTest(unittest.TestCase):
    def setUp(self) -> None:
        self.monitor = fig13.Fig13Monitor(RAILS)

    def quote(self, clock: str, last: float, *, high: float | None = None, low: float | None = None, open_price: float = 1.850) -> list[dict]:
        when = moment(f"2026-12-21 {clock}")
        return self.monitor.on_quote(
            quote_moment=when,
            now=when,
            last=last,
            open_price=open_price,
            high=last if high is None else high,
            low=last if low is None else low,
            pre_close=1.842,
            quote_time_ok=True,
        )

    def texts(self, events: list[dict]) -> list[str]:
        return [str(item["text"]) for item in events]

    def test_lower_round_trip_counts_three_crosses(self) -> None:
        self.quote("09:30:05", 1.850, high=1.850, low=1.848)
        kinds = []
        for clock, price in (
            ("10:00:00", 1.838),
            ("10:00:05", 1.835),
            ("10:00:10", 1.834),
            ("10:00:15", 1.837),
            ("10:00:20", 1.835),
        ):
            for text in self.texts(self.quote(clock, price)):
                if "P75" in text and "区间补报" not in text:
                    kinds.append(text)
        self.assertEqual(len(kinds), 3)
        self.assertIn("下穿下轨P75", kinds[0])
        self.assertIn("上穿下轨P75", kinds[1])
        self.assertIn("下穿下轨P75", kinds[2])
        self.assertIn("今日第3次", kinds[2])

    def test_touch_does_not_repeat_while_price_stays(self) -> None:
        self.quote("09:30:05", 1.850)
        first = self.texts(self.quote("10:01:00", 1.835768, high=1.850, low=1.835768))
        second = self.texts(self.quote("10:01:05", 1.835768, high=1.850, low=1.835768))
        self.assertTrue(any("触及下轨P75" in text for text in first))
        self.assertFalse(any("P75" in text for text in second))

    def test_one_quote_can_cross_both_rails(self) -> None:
        self.quote("09:30:05", 1.850, high=1.850, low=1.848)
        texts = self.texts(self.quote("10:02:00", 1.920, high=1.920, low=1.830))
        self.assertTrue(any("P75" in text for text in texts))
        self.assertTrue(any("上穿上轨P95" in text for text in texts))

    def test_range_backfill_is_labeled(self) -> None:
        self.quote("09:30:05", 1.850, high=1.850, low=1.848)
        texts = self.texts(self.quote("10:03:00", 1.837, high=1.850, low=1.830))
        self.assertTrue(any("区间补报" in text and "时刻/次数未知" in text for text in texts))
        again = self.texts(self.quote("10:03:05", 1.838, high=1.850, low=1.830))
        self.assertFalse(any("区间补报" in text for text in again))

    def test_missing_quote_time_is_rejected(self) -> None:
        when = moment("2026-12-21 10:00:00")
        events = self.monitor.on_quote(
            quote_moment=when,
            now=when,
            last=1.835,
            open_price=1.850,
            high=1.850,
            low=1.835,
            pre_close=1.842,
            quote_time_ok=False,
        )
        self.assertEqual(events, [])
        self.assertFalse(self.monitor.state.opening_done)

    def test_stale_quote_is_rejected(self) -> None:
        when = moment("2026-12-21 10:00:00")
        later = moment("2026-12-21 10:05:00")
        events = self.monitor.on_quote(
            quote_moment=when,
            now=later,
            last=1.850,
            open_price=1.850,
            high=1.850,
            low=1.848,
            pre_close=1.842,
            quote_time_ok=True,
        )
        self.assertEqual(events, [])
        self.assertFalse(self.monitor.state.opening_done)

    def test_pre_close_mismatch_pauses(self) -> None:
        when = moment("2026-12-21 10:00:00")
        events = self.monitor.on_quote(
            quote_moment=when,
            now=when,
            last=1.850,
            open_price=1.850,
            high=1.850,
            low=1.848,
            pre_close=1.900,
            quote_time_ok=True,
        )
        self.assertEqual(events, [])
        self.assertTrue(self.monitor.state.paused)

    def test_simulation_exits_once_and_touches_continue(self) -> None:
        self.quote("09:30:05", 1.820, high=1.820, low=1.820, open_price=1.820)
        self.assertFalse(self.monitor.state.sim_entered)
        self.quote("10:10:00", 1.840, high=1.840, low=1.820, open_price=1.820)
        self.assertTrue(self.monitor.state.sim_entered)
        self.quote("10:20:00", 1.920, high=1.920, low=1.820, open_price=1.820)
        self.assertEqual(self.monitor.state.sim_exit, RAILS["upper"])
        later = self.texts(self.quote("10:30:00", 1.830, high=1.920, low=1.820, open_price=1.820))
        self.assertTrue(any("下穿下轨P75" in text for text in later))
        self.quote("10:40:00", 1.840, high=1.920, low=1.820, open_price=1.820)
        self.assertEqual(self.monitor.state.sim_reason, "开盘在下轨下方，之后覆盖下轨和上轨，按上轨模拟退出")

    def test_restart_keeps_event_ids(self) -> None:
        self.quote("09:30:05", 1.850)
        self.quote("10:00:05", 1.835)
        saved = self.monitor.state.to_json()
        restored = fig13.Fig13State(valid_on="2026-12-21")
        restored.events = saved["events"]
        restored.lower = fig13._track_from(saved["lower"])
        restored.upper = fig13._track_from(saved["upper"])
        restored.last = saved["last"]
        restored.last_quote = saved["last_quote"]
        restored.opening_done = True
        restored.high = saved["high"]
        restored.low = saved["low"]
        restored.open_price = saved["open_price"]
        again = fig13.Fig13Monitor(RAILS, restored)
        when = moment("2026-12-21 10:00:05")
        events = again.on_quote(
            quote_moment=when,
            now=when,
            last=1.835,
            open_price=1.850,
            high=1.850,
            low=1.835,
            pre_close=1.842,
            quote_time_ok=True,
        )
        self.assertEqual(events, [])

    def test_failed_send_retries_with_original_time(self) -> None:
        item = {"text": "【图13·开盘】示例", "quote_time": "2026-12-21 09:30:05", "sent": False}
        text = fig13.retry_text(item)
        self.assertTrue(text.startswith("补发 原时间 2026-12-21 09:30:05"))

    def test_tail_reminder_does_not_need_a_quote(self) -> None:
        events = self.monitor.tail_if_due(moment("2026-12-21 14:55:00"))
        self.assertEqual(len(events), 1)
        self.assertIn("请核对自己的实际仓位", events[0]["text"])
        self.assertEqual(self.monitor.tail_if_due(moment("2026-12-21 14:56:00")), [])

    def test_close_without_close_quote_stays_pending(self) -> None:
        self.quote("09:30:05", 1.850)
        self.quote("10:00:05", 1.835)
        events = self.monitor.close_events("2026-12-21 15:00:01", None)
        self.assertIn("收盘价待核对", events[0]["text"])

    def test_close_summary_skips_untouched_name(self) -> None:
        self.quote("09:30:05", 1.850, high=1.850, low=1.848)
        events = self.monitor.close_events("2026-12-21 15:00:01", 1.860)
        self.assertEqual(events, [])
        self.assertTrue(self.monitor.state.close_done)

    def test_close_summary_sends_when_rail_was_touched(self) -> None:
        self.quote("09:30:05", 1.850)
        self.quote("10:00:05", 1.835)
        events = self.monitor.close_events("2026-12-21 15:00:01", 1.860)
        self.assertEqual(len(events), 1)
        self.assertIn("收盘汇总", events[0]["text"])
        self.assertIn("下轨触及", events[0]["text"])

    def test_modes_are_exclusive(self) -> None:
        with self.assertRaises(SystemExit):
            watch_etf.main(["--rules7", "--fig13"])

    def test_freeze_reuses_same_day_snapshot(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "rails.json"
            fig13.save_rails(RAILS, path)
            folder = Path(tmp) / "20261218_from_listing"
            folder.mkdir()
            (folder / "regime_transition_SZ159980_fixture_adaptive.html").write_text("fixture", encoding="utf-8")
            frozen = fig13.freeze_rails(
                date(2026, 12, 21),
                root=Path(tmp),
                rails_path=path,
            )
            self.assertIsNotNone(frozen)
            self.assertEqual(frozen["lower"], RAILS["lower"])
            self.assertEqual(json.loads(path.read_text(encoding="utf-8"))["source"], "fixture")

    def test_monday_uses_friday_page_without_day_calendar(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            folder = root / "20261218_from_listing"
            folder.mkdir()
            page = folder / "regime_transition_SZ159980_fixture_adaptive.html"
            page.write_text("fixture", encoding="utf-8")
            rails_path = root / "rails.json"
            payload = {
                "as_of": "2026-12-18",
                "prev_close": 1.842,
                "path": 1.861883,
                "lower": 1.835768,
                "upper": 1.914934,
            }
            original = fig13.compute_rails
            fig13.compute_rails = lambda _page: payload
            try:
                frozen = fig13.freeze_rails(date(2026, 12, 21), root=root, rails_path=rails_path)
            finally:
                fig13.compute_rails = original
            self.assertIsNotNone(frozen)
            assert frozen is not None
            self.assertEqual(frozen["as_of"], "2026-12-18")
            self.assertEqual(frozen["valid_on"], "2026-12-21")
            self.assertEqual(frozen["source"], str(page))

    def test_weekend_does_not_freeze(self) -> None:
        self.assertIsNone(fig13.freeze_rails(date(2026, 12, 20)))


class Fig13RailTest(unittest.TestCase):
    def test_december_18_page_matches_preopen_rails(self) -> None:
        page = Path(
            "/home/huangtuo/temp/plotly_outputs/20261218_from_listing/"
            "regime_transition_SZ159980_有色ETF大成_20191224_20261218_adaptive.html"
        )
        if not page.is_file():
            self.skipTest("missing 2026-12-18 page")
        payload = fig13.compute_rails(page)
        self.assertIsNotNone(payload)
        assert payload is not None
        self.assertEqual(payload["as_of"], "2026-12-18")
        self.assertAlmostEqual(payload["prev_close"], 1.842, places=6)
        self.assertAlmostEqual(payload["lower"], 1.835768, places=5)
        self.assertAlmostEqual(payload["upper"], 1.914934, places=5)
        self.assertAlmostEqual(fig13.down_tick(payload["lower"]), 1.835, places=3)
        self.assertAlmostEqual(fig13.up_tick(payload["upper"]), 1.915, places=3)


if __name__ == "__main__":
    unittest.main()
