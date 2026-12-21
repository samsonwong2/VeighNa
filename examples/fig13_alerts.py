"""Fig13 touch alerts and one same-day simulation for SZ159980.

Rails are frozen before the open. Touch messages are market observations,
not fills. The simulation never filters those messages.
"""

from __future__ import annotations

import json
import os
import subprocess
import sys
from dataclasses import dataclass, field
from datetime import date, datetime, time, timedelta
from pathlib import Path

EXAMPLES_DIR = Path(__file__).resolve().parent
PLOTLY_ROOT = Path("/home/huangtuo/temp/plotly_outputs")
RESEARCH_PYTHON = Path("/home/huangtuo/miniconda3/bin/python")
COMPUTE_SCRIPT = EXAMPLES_DIR / "fig13_compute.py"
RAILS_PATH = EXAMPLES_DIR / ".fig13_rails.json"
STATE_PATH = EXAMPLES_DIR / ".fig13_alert_state.json"
SYMBOL = "159980"
NAME = "有色ETF大成"
MODEL = "fig13-preopen-p75-p95"
POLL_SECONDS = 5
STALE_SECONDS = 120
TAIL_TIME = time(14, 55)
CLOSE_TIME = time(15, 0)
SESSION_OPEN = time(9, 30)


def previous_weekday(session: date) -> date:
    """Return the weekday immediately before session. Weekends are skipped."""
    day = session - timedelta(days=1)
    while day.weekday() >= 5:
        day -= timedelta(days=1)
    return day


def find_page(as_of: date, root: Path = PLOTLY_ROOT) -> Path | None:
    """Find the SZ159980 regime page for one listing date."""
    folder = root / f"{as_of:%Y%m%d}_from_listing"
    if not folder.is_dir():
        print(f"找不到上市目录: {folder}", file=sys.stderr)
        return None
    matches = sorted(folder.glob("regime_transition_SZ159980_*_adaptive.html"))
    if not matches:
        print(f"找不到 SZ159980 页面: {folder}", file=sys.stderr)
        return None
    return matches[0]


def latest_page_before(session: date, root: Path = PLOTLY_ROOT) -> tuple[date, Path] | None:
    """Return the newest SZ159980 listing page dated before session."""
    if not root.is_dir():
        print(f"找不到上市目录根路径: {root}", file=sys.stderr)
        return None
    latest: date | None = None
    for folder in root.iterdir():
        if not folder.is_dir() or not folder.name.endswith("_from_listing"):
            continue
        stamp = folder.name[:8]
        if len(stamp) != 8 or not stamp.isdigit():
            continue
        try:
            day = datetime.strptime(stamp, "%Y%m%d").date()
        except ValueError:
            continue
        if day >= session:
            continue
        if latest is None or day > latest:
            latest = day
    if latest is None:
        print(f"{session.isoformat()} 之前没有 SZ159980 上市页面", file=sys.stderr)
        return None
    page = find_page(latest, root)
    if page is None:
        return None
    return latest, page


def research_python() -> str:
    """Interpreter that can import etf_daily."""
    override = os.environ.get("FIG13_PYTHON", "").strip()
    if override:
        return override
    if RESEARCH_PYTHON.is_file():
        return str(RESEARCH_PYTHON)
    return sys.executable


def compute_rails(page: Path) -> dict | None:
    """Ask the research interpreter for the next-session rails."""
    env = os.environ.copy()
    env["PYTHONPATH"] = "/home/huangtuo/etf-daily/src"
    try:
        completed = subprocess.run(
            [research_python(), str(COMPUTE_SCRIPT), str(page)],
            check=False,
            capture_output=True,
            text=True,
            env=env,
            timeout=120,
        )
    except (OSError, subprocess.TimeoutExpired) as exc:
        print(f"计算图13轨道失败: {exc}", file=sys.stderr)
        return None
    if completed.returncode != 0:
        detail = (completed.stderr or completed.stdout or "").strip()
        print(f"计算图13轨道失败: {detail}", file=sys.stderr)
        return None
    try:
        payload = json.loads(completed.stdout)
    except json.JSONDecodeError:
        print("图13轨道输出不是 JSON", file=sys.stderr)
        return None
    if not isinstance(payload, dict):
        print("图13轨道输出必须是对象", file=sys.stderr)
        return None
    return payload


def _finite_price(value: object) -> float | None:
    try:
        number = float(value)  # type: ignore[arg-type]
    except (TypeError, ValueError):
        return None
    if number != number or number <= 0:
        return None
    return number


def load_rails(path: Path = RAILS_PATH) -> dict | None:
    """Read a frozen rail snapshot."""
    if not path.is_file():
        return None
    try:
        raw = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        return None
    if not isinstance(raw, dict):
        return None
    needed = ("as_of", "valid_on", "prev_close", "path", "lower", "upper", "model", "source")
    if any(key not in raw for key in needed):
        return None
    if raw.get("model") != MODEL:
        return None
    for key in ("prev_close", "path", "lower", "upper"):
        if _finite_price(raw.get(key)) is None:
            return None
    if float(raw["lower"]) >= float(raw["upper"]):
        return None
    return raw


def save_rails(snapshot: dict, path: Path = RAILS_PATH) -> None:
    """Write the frozen rail snapshot."""
    path.write_text(json.dumps(snapshot, ensure_ascii=False, indent=2), encoding="utf-8")


def freeze_rails(
    session: date,
    *,
    root: Path = PLOTLY_ROOT,
    rails_path: Path = RAILS_PATH,
) -> dict | None:
    """Return today's frozen rails, computing them once from the prior listing page."""
    if session.weekday() >= 5:
        print(f"{session.isoformat()} 是周末，暂停图13价位信号", file=sys.stderr)
        return None
    as_of = previous_weekday(session)
    found = latest_page_before(session, root)
    if found is None:
        return None
    page_day, page = found
    if page_day != as_of:
        print(
            f"上一交易日页面应是 {as_of.isoformat()}，实际最新页面是 {page_day.isoformat()}，暂停图13价位信号",
            file=sys.stderr,
        )
        return None
    existing = load_rails(rails_path)
    if (
        existing is not None
        and existing.get("valid_on") == session.isoformat()
        and existing.get("as_of") == as_of.isoformat()
    ):
        return existing
    payload = compute_rails(page)
    if payload is None:
        return None
    if payload.get("as_of") != as_of.isoformat():
        print(
            f"页面末日 {payload.get('as_of')} 不是上一交易日 {as_of.isoformat()}",
            file=sys.stderr,
        )
        return None
    snapshot = {
        "as_of": as_of.isoformat(),
        "valid_on": session.isoformat(),
        "prev_close": float(payload["prev_close"]),
        "path": float(payload["path"]),
        "lower": float(payload["lower"]),
        "upper": float(payload["upper"]),
        "model": MODEL,
        "source": str(page),
    }
    save_rails(snapshot, rails_path)
    return snapshot


def rail_side(price: float, rail: float) -> int:
    """1 above the rail, -1 below, 0 on the rail."""
    if price > rail:
        return 1
    if price < rail:
        return -1
    return 0


def down_tick(rail: float) -> float:
    """Highest 0.001 quote that is still below an unrounded rail."""
    scaled = int(rail * 1000)
    if scaled / 1000 >= rail:
        scaled -= 1
    return scaled / 1000


def up_tick(rail: float) -> float:
    """Lowest 0.001 quote that is still above an unrounded rail."""
    scaled = int(rail * 1000)
    if scaled / 1000 <= rail:
        scaled += 1
    return scaled / 1000


@dataclass
class RailTrack:
    """Observed side of one rail, plus whether a range backfill was sent."""

    side: int | None = None
    count: int = 0
    covered: bool = False


@dataclass
class Fig13State:
    """Persisted quotes, events, and the one-round simulation."""

    valid_on: str
    events: list[dict] = field(default_factory=list)
    lower: RailTrack = field(default_factory=RailTrack)
    upper: RailTrack = field(default_factory=RailTrack)
    sim_entered: bool = False
    sim_entry: float | None = None
    sim_exit: float | None = None
    sim_reason: str = ""
    open_price: float | None = None
    high: float | None = None
    low: float | None = None
    last: float | None = None
    last_quote: str = ""
    opening_done: bool = False
    tail_done: bool = False
    close_done: bool = False
    paused: bool = False

    def to_json(self) -> dict:
        return {
            "valid_on": self.valid_on,
            "events": self.events,
            "lower": {"side": self.lower.side, "count": self.lower.count, "covered": self.lower.covered},
            "upper": {"side": self.upper.side, "count": self.upper.count, "covered": self.upper.covered},
            "sim_entered": self.sim_entered,
            "sim_entry": self.sim_entry,
            "sim_exit": self.sim_exit,
            "sim_reason": self.sim_reason,
            "open_price": self.open_price,
            "high": self.high,
            "low": self.low,
            "last": self.last,
            "last_quote": self.last_quote,
            "opening_done": self.opening_done,
            "tail_done": self.tail_done,
            "close_done": self.close_done,
            "paused": self.paused,
        }


def _track_from(raw: object) -> RailTrack:
    if not isinstance(raw, dict):
        return RailTrack()
    side = raw.get("side")
    count = raw.get("count")
    covered = raw.get("covered")
    return RailTrack(
        side=side if side in (-1, 0, 1) else None,
        count=count if isinstance(count, int) and count >= 0 else 0,
        covered=bool(covered),
    )


def load_state(valid_on: str, path: Path = STATE_PATH) -> Fig13State:
    """Load today's state, or start a fresh day."""
    fresh = Fig13State(valid_on=valid_on)
    if not path.is_file():
        return fresh
    try:
        raw = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        return fresh
    if not isinstance(raw, dict) or raw.get("valid_on") != valid_on:
        return fresh
    state = Fig13State(valid_on=valid_on)
    events = raw.get("events")
    if isinstance(events, list):
        state.events = [item for item in events if isinstance(item, dict) and isinstance(item.get("id"), str)]
    state.lower = _track_from(raw.get("lower"))
    state.upper = _track_from(raw.get("upper"))
    state.sim_entered = bool(raw.get("sim_entered"))
    state.sim_entry = raw.get("sim_entry") if isinstance(raw.get("sim_entry"), (int, float)) else None
    state.sim_exit = raw.get("sim_exit") if isinstance(raw.get("sim_exit"), (int, float)) else None
    state.sim_reason = raw.get("sim_reason") if isinstance(raw.get("sim_reason"), str) else ""
    for name in ("open_price", "high", "low", "last"):
        value = raw.get(name)
        setattr(state, name, float(value) if isinstance(value, (int, float)) else None)
    state.last_quote = raw.get("last_quote") if isinstance(raw.get("last_quote"), str) else ""
    state.opening_done = bool(raw.get("opening_done"))
    state.tail_done = bool(raw.get("tail_done"))
    state.close_done = bool(raw.get("close_done"))
    state.paused = bool(raw.get("paused"))
    return state


def save_state(state: Fig13State, path: Path = STATE_PATH) -> None:
    """Persist events and simulation state."""
    path.write_text(json.dumps(state.to_json(), ensure_ascii=False), encoding="utf-8")


def _event(state: Fig13State, event_id: str, text: str, quote_time: str) -> dict | None:
    """Append one event unless this id was already recorded."""
    if any(item.get("id") == event_id for item in state.events):
        return None
    item = {"id": event_id, "text": text, "quote_time": quote_time, "sent": False}
    state.events.append(item)
    return item


def _pct(price: float, rail: float) -> str:
    return f"{(price / rail - 1.0) * 100:.2f}%"


def opening_text(
    rails: dict,
    quote_time: str,
    open_price: float,
    last: float,
    symbol: str = SYMBOL,
    name: str = NAME,
) -> str:
    """First in-session card. A gap is labeled, not treated as a fill."""
    lower = float(rails["lower"])
    upper = float(rails["upper"])
    gap = ""
    if open_price < lower:
        gap = "｜开盘在下轨下方"
    elif open_price > upper:
        gap = "｜开盘在上轨上方"
    return (
        f"【图13·开盘】{symbol} {name} {quote_time} "
        f"昨收 {float(rails['prev_close']):.3f} 开盘 {open_price:.3f} 现价 {last:.3f} "
        f"下轨 {lower:.6f} 上轨 {upper:.6f} "
        f"距下轨 {_pct(last, lower)} 距上轨 {_pct(last, upper)}"
        f"{gap}｜非成交"
    )


def touch_text(
    kind: str,
    quote_time: str,
    previous: float | None,
    last: float,
    rail_name: str,
    rail: float,
    count: int,
    symbol: str = SYMBOL,
    name: str = NAME,
) -> str:
    """One observed cross or touch."""
    prev = "—" if previous is None else f"{previous:.3f}"
    clock = quote_time[11:] if len(quote_time) >= 19 else quote_time
    return (
        f"【图13·{kind}｜行情提醒】{symbol} {name} {clock}｜"
        f"{prev} → {last:.3f}｜{rail_name} {rail:.6f}｜今日第{count}次｜非成交"
    )


def backfill_text(
    quote_time: str,
    rail_name: str,
    rail: float,
    low: float,
    high: float,
    symbol: str = SYMBOL,
    name: str = NAME,
) -> str:
    """Range covered the rail, but the sampled lasts did not show the cross."""
    clock = quote_time[11:] if len(quote_time) >= 19 else quote_time
    return (
        f"【图13·区间补报｜行情提醒】{symbol} {name} {clock}｜"
        f"日低 {low:.3f} 日高 {high:.3f}｜{rail_name} {rail:.6f}｜"
        f"时刻/次数未知｜非成交"
    )


def _observe_rail(
    state: Fig13State,
    track: RailTrack,
    *,
    rail_key: str,
    rail_name: str,
    rail: float,
    previous: float | None,
    last: float,
    low: float,
    high: float,
    quote_time: str,
    symbol: str = SYMBOL,
    name: str = NAME,
) -> list[dict]:
    """Update one rail. Live crosses and one range backfill are separate events."""
    made: list[dict] = []
    side = rail_side(last, rail)
    observed = False
    if track.side is None:
        if side == 0:
            track.count += 1
            kind = f"触及{rail_name}"
            item = _event(
                state,
                f"{state.valid_on}:{rail_key}:touch:{track.count}",
                touch_text(kind, quote_time, previous, last, rail_name, rail, track.count, symbol, name),
                quote_time,
            )
            if item:
                made.append(item)
            observed = True
    elif side != track.side:
        crossed = track.side != 0 and side != 0 and track.side != side
        arrived = side == 0
        if crossed or arrived:
            track.count += 1
            if arrived:
                kind = f"触及{rail_name}"
            elif side < track.side:
                kind = f"下穿{rail_name}"
            else:
                kind = f"上穿{rail_name}"
            item = _event(
                state,
                f"{state.valid_on}:{rail_key}:touch:{track.count}",
                touch_text(kind, quote_time, previous, last, rail_name, rail, track.count, symbol, name),
                quote_time,
            )
            if item:
                made.append(item)
            observed = True
    track.side = side
    if low <= rail <= high:
        if not track.covered and not observed:
            item = _event(
                state,
                f"{state.valid_on}:{rail_key}:backfill",
                backfill_text(quote_time, rail_name, rail, low, high, symbol, name),
                quote_time,
            )
            if item:
                made.append(item)
        track.covered = True
    return made


def _update_sim(state: Fig13State, rails: dict, close_price: float | None) -> None:
    """Enter at most once. Exit uses the conservative same-day rule."""
    lower = float(rails["lower"])
    upper = float(rails["upper"])
    if state.low is None or state.high is None or state.open_price is None:
        return
    if not state.sim_entered and state.low <= lower <= state.high:
        state.sim_entered = True
        state.sim_entry = lower
    if not state.sim_entered or state.sim_exit is not None:
        return
    open_price = state.open_price
    high = state.high
    low = state.low
    touched_upper = high >= upper
    if open_price > upper:
        if close_price is not None:
            state.sim_exit = close_price
            state.sim_reason = "开盘在上轨上方，按收盘模拟退出"
        return
    both = low <= lower and high >= upper and lower <= open_price <= upper
    if both:
        if close_price is not None:
            state.sim_exit = close_price
            state.sim_reason = "开盘在两轨之间且两轨都触及，按收盘模拟退出"
        return
    if open_price < lower and touched_upper and low <= lower <= high:
        state.sim_exit = upper
        state.sim_reason = "开盘在下轨下方，之后覆盖下轨和上轨，按上轨模拟退出"
        return
    if touched_upper and open_price <= upper:
        state.sim_exit = upper
        state.sim_reason = "最高价触及上轨，按上轨模拟退出"


def sim_label(state: Fig13State) -> str:
    """Short simulation status for the tail and close notes."""
    if not state.sim_entered:
        return "模拟未入场"
    if state.sim_exit is None:
        return f"模拟仍持有，入场轨价 {state.sim_entry:.6f}，计划按收盘模拟退出"
    return f"模拟已退出 {state.sim_exit:.3f}（{state.sim_reason}）"


class Fig13Monitor:
    """Turn validated quotes into fig13 events."""

    def __init__(
        self,
        rails: dict,
        state: Fig13State | None = None,
        symbol: str = SYMBOL,
        name: str = NAME,
        simulate: bool = True,
    ) -> None:
        self.rails = rails
        self.state = state or Fig13State(valid_on=str(rails["valid_on"]))
        self.symbol = symbol
        self.name = name
        self.simulate = simulate

    def reject_reason(
        self,
        *,
        quote_time_ok: bool,
        quote_moment: datetime,
        now: datetime,
        last: float,
        open_price: float,
        high: float,
        low: float,
        pre_close: float,
    ) -> str:
        """Return why this quote cannot drive a price signal."""
        if not quote_time_ok:
            return "行情时间缺失"
        if quote_moment.date().isoformat() != self.state.valid_on:
            return "行情日不是盯盘日"
        if last <= 0 or open_price <= 0 or high <= 0 or low <= 0:
            return "行情价格无效"
        if high < low:
            return "最高价低于最低价"
        stamp = quote_moment.strftime("%Y-%m-%d %H:%M:%S")
        if self.state.last_quote and stamp < self.state.last_quote:
            return "行情时间乱序"
        if self.state.last_quote and stamp == self.state.last_quote and self.state.last == last:
            return "重复行情"
        if now.time() < CLOSE_TIME and (now - quote_moment).total_seconds() > STALE_SECONDS:
            return "行情过期"
        if pre_close > 0 and abs(pre_close - float(self.rails["prev_close"])) > 0.0015:
            return "新浪昨收与研究昨收不一致"
        return ""

    def on_quote(
        self,
        *,
        quote_moment: datetime,
        now: datetime,
        last: float,
        open_price: float,
        high: float,
        low: float,
        pre_close: float,
        quote_time_ok: bool,
    ) -> list[dict]:
        """Accept one quote and return newly recorded events."""
        reason = self.reject_reason(
            quote_time_ok=quote_time_ok,
            quote_moment=quote_moment,
            now=now,
            last=last,
            open_price=open_price,
            high=high,
            low=low,
            pre_close=pre_close,
        )
        if reason:
            if reason.startswith("新浪昨收"):
                self.state.paused = True
            print(f"图13跳过行情: {reason}", file=sys.stderr)
            return []
        if self.state.paused:
            print("图13价位信号已暂停", file=sys.stderr)
            return []
        quote_time = quote_moment.strftime("%Y-%m-%d %H:%M:%S")
        previous = self.state.last
        self.state.open_price = open_price if self.state.open_price is None else self.state.open_price
        self.state.high = high if self.state.high is None else max(self.state.high, high)
        self.state.low = low if self.state.low is None else min(self.state.low, low)
        self.state.last = last
        self.state.last_quote = quote_time
        made: list[dict] = []
        if not self.state.opening_done:
            item = _event(
                self.state,
                f"{self.state.valid_on}:open",
                opening_text(self.rails, quote_time, open_price, last, self.symbol, self.name),
                quote_time,
            )
            self.state.opening_done = True
            if item:
                made.append(item)
        made.extend(
            _observe_rail(
                self.state,
                self.state.lower,
                rail_key="lower",
                rail_name="下轨P75",
                rail=float(self.rails["lower"]),
                previous=previous,
                last=last,
                low=low,
                high=high,
                quote_time=quote_time,
                symbol=self.symbol,
                name=self.name,
            )
        )
        made.extend(
            _observe_rail(
                self.state,
                self.state.upper,
                rail_key="upper",
                rail_name="上轨P95",
                rail=float(self.rails["upper"]),
                previous=previous,
                last=last,
                low=low,
                high=high,
                quote_time=quote_time,
                symbol=self.symbol,
                name=self.name,
            )
        )
        close_price = last if quote_moment.time() >= CLOSE_TIME else None
        if self.simulate:
            _update_sim(self.state, self.rails, close_price)
        if now.time() >= TAIL_TIME and not self.state.tail_done:
            item = _event(
                self.state,
                f"{self.state.valid_on}:tail",
                (
                    f"【图13·尾盘核对】{self.symbol} {self.name} {quote_time} "
                    f"请核对自己的实际仓位。{sim_label(self.state) if self.simulate else '未启用当日模拟'}｜非成交"
                ),
                quote_time,
            )
            self.state.tail_done = True
            if item:
                made.append(item)
        if quote_moment.time() >= CLOSE_TIME and not self.state.close_done:
            made.extend(self.close_events(quote_time, close_price))
        return made

    def touched_today(self) -> bool:
        """True when either rail was crossed, touched, or covered today."""
        lower = self.state.lower
        upper = self.state.upper
        return lower.count > 0 or upper.count > 0 or lower.covered or upper.covered

    def close_events(self, quote_time: str, close_price: float | None) -> list[dict]:
        """End-of-day summary. A missing close stays pending. Untouched names stay silent."""
        if self.state.close_done:
            return []
        if not self.touched_today():
            if self.simulate and close_price is not None and close_price > 0:
                _update_sim(self.state, self.rails, close_price)
            self.state.close_done = True
            return []
        if close_price is None or close_price <= 0:
            text = (
                f"【图13·收盘汇总】{self.symbol} {self.name} 收盘价待核对｜"
                f"{sim_label(self.state) if self.simulate else '未启用当日模拟'}｜非成交"
            )
        else:
            if self.simulate:
                _update_sim(self.state, self.rails, close_price)
            text = (
                f"【图13·收盘汇总】{self.symbol} {self.name} 收盘 {close_price:.3f} "
                f"下轨触及 {self.state.lower.count} 次 上轨触及 {self.state.upper.count} 次 "
                f"下轨补报 {'是' if self.state.lower.covered and self.state.lower.count == 0 else '否'} "
                f"上轨补报 {'是' if self.state.upper.covered and self.state.upper.count == 0 else '否'} "
                f"{sim_label(self.state) if self.simulate else '未启用当日模拟'}｜非成交"
            )
        item = _event(self.state, f"{self.state.valid_on}:close", text, quote_time)
        self.state.close_done = True
        return [item] if item else []

    def tail_if_due(self, now: datetime) -> list[dict]:
        """14:55 reminder even when no new quote arrived."""
        if self.state.tail_done or now.time() < TAIL_TIME or now.date().isoformat() != self.state.valid_on:
            return []
        stamp = now.strftime("%Y-%m-%d %H:%M:%S")
        item = _event(
            self.state,
            f"{self.state.valid_on}:tail",
            (
                f"【图13·尾盘核对】{self.symbol} {self.name} {stamp} "
                f"请核对自己的实际仓位。{sim_label(self.state) if self.simulate else '未启用当日模拟'}｜非成交"
            ),
            stamp,
        )
        self.state.tail_done = True
        return [item] if item else []


def pending_events(state: Fig13State) -> list[dict]:
    """Events that Feishu has not accepted yet."""
    return [item for item in state.events if not item.get("sent")]


def mark_sent(state: Fig13State, event_id: str) -> None:
    """Record a successful send."""
    for item in state.events:
        if item.get("id") == event_id:
            item["sent"] = True
            return


def retry_text(item: dict) -> str:
    """Retry text keeps the original quote time."""
    text = str(item.get("text") or "")
    stamp = str(item.get("quote_time") or "")
    if text.startswith("补发"):
        return text
    return f"补发 原时间 {stamp} {text}"


def seconds_until_open(now: datetime) -> float:
    """Seconds to wait before the continuous auction. Zero when already open or late."""
    start = datetime.combine(now.date(), SESSION_OPEN, tzinfo=now.tzinfo)
    if now >= start:
        return 0.0
    return (start - now).total_seconds()
