"""Layered ETF watch runtime: quote routing, SQLite outbox, and dual-cadence feed."""

from __future__ import annotations

import json
import queue
import sqlite3
import threading
import time
import urllib.error
import urllib.request
from concurrent.futures import ThreadPoolExecutor, as_completed
from collections import defaultdict
from dataclasses import dataclass, field
from datetime import datetime
from pathlib import Path
from typing import Callable

from vnpy.event import Event, EventEngine
from vnpy.trader.constant import Exchange
from vnpy.trader.gateway import BaseGateway
from vnpy.trader.object import TickData

from etf_pool import Instrument, PoolRule, code_from_vt
from fig13_alerts import Fig13Monitor, Fig13State, load_state as load_fig13_state
from sina_gateway import CHINA_TZ, SINA_PREFIX, SINA_QUOTE_RE, SINA_REFERER, _quote_time_ok

EXAMPLES_DIR = Path(__file__).resolve().parent
DB_PATH = EXAMPLES_DIR / ".etf_pool.sqlite"


@dataclass
class Quote:
    """One validated snapshot handed from the event thread to a worker."""

    vt_symbol: str
    last: float
    open_price: float
    high: float
    low: float
    pre_close: float
    quote_moment: datetime
    received_at: float
    quote_time_ok: bool
    focus: bool
    name: str = ""


@dataclass
class ScanHit:
    vt_symbol: str
    kind: str
    text: str


class PoolStore:
    """SQLite state, events, and outbox. The writer thread owns the connection."""

    def __init__(self, path: Path = DB_PATH) -> None:
        self.path = path
        self._queue: queue.Queue = queue.Queue()
        self._stop = threading.Event()
        self._thread = threading.Thread(target=self._run, name="etf-pool-store", daemon=True)
        self._ready = threading.Event()
        self._thread.start()
        self._ready.wait(5)

    def close(self) -> None:
        self._queue.put(None)
        self._thread.join(timeout=10)

    def save_monitor(self, session: str, vt_symbol: str, rule: str, payload: dict, events: list[dict]) -> None:
        self._queue.put(("save", session, vt_symbol, rule, payload, events, None))

    def flush(self, timeout: float = 10) -> bool:
        """Wait until queued writes are committed."""
        done = threading.Event()
        self._queue.put(("flush", done))
        return done.wait(timeout)

    def load_payload(self, session: str, vt_symbol: str, rule: str) -> dict | None:
        self.flush()
        conn = sqlite3.connect(self.path)
        try:
            row = conn.execute(
                "SELECT payload FROM state WHERE session=? AND vt_symbol=? AND rule=?",
                (session, vt_symbol, rule),
            ).fetchone()
        finally:
            conn.close()
        if not row:
            return None
        try:
            raw = json.loads(row[0])
        except json.JSONDecodeError:
            return None
        return raw if isinstance(raw, dict) else None

    def pending(self) -> list[dict]:
        self.flush()
        conn = sqlite3.connect(self.path)
        try:
            rows = conn.execute(
                "SELECT id, text, quote_time, attempts, focus FROM events WHERE sent=0 ORDER BY created, id"
            ).fetchall()
        finally:
            conn.close()
        return [
            {"id": row[0], "text": row[1], "quote_time": row[2], "attempts": row[3], "focus": bool(row[4])}
            for row in rows
        ]

    def mark_sent(self, event_id: str) -> None:
        done = threading.Event()
        self._queue.put(("sent", event_id, done))
        done.wait(5)

    def bump_attempt(self, event_id: str) -> None:
        done = threading.Event()
        self._queue.put(("attempt", event_id, done))
        done.wait(5)

    def _run(self) -> None:
        conn = sqlite3.connect(self.path)
        conn.execute(
            """CREATE TABLE IF NOT EXISTS state (
                session TEXT, vt_symbol TEXT, rule TEXT, payload TEXT,
                PRIMARY KEY (session, vt_symbol, rule)
            )"""
        )
        conn.execute(
            """CREATE TABLE IF NOT EXISTS events (
                id TEXT PRIMARY KEY, session TEXT, vt_symbol TEXT, rule TEXT,
                text TEXT, quote_time TEXT, sent INTEGER, attempts INTEGER,
                focus INTEGER, created REAL
            )"""
        )
        conn.commit()
        self._ready.set()
        pending_flush: list[threading.Event] = []

        def apply(item: tuple) -> None:
            kind = item[0]
            if kind == "save":
                _, session, vt_symbol, rule, payload, events, _done = item
                conn.execute(
                    "INSERT OR REPLACE INTO state(session, vt_symbol, rule, payload) VALUES (?,?,?,?)",
                    (session, vt_symbol, rule, json.dumps(payload, ensure_ascii=False)),
                )
                now = time.time()
                for event in events:
                    conn.execute(
                        """INSERT OR IGNORE INTO events
                           (id, session, vt_symbol, rule, text, quote_time, sent, attempts, focus, created)
                           VALUES (?,?,?,?,?,?,0,0,?,?)""",
                        (
                            event["id"],
                            session,
                            vt_symbol,
                            rule,
                            event["text"],
                            event.get("quote_time") or "",
                            1 if event.get("focus", True) else 0,
                            now,
                        ),
                    )
            elif kind == "sent":
                conn.execute("UPDATE events SET sent=1 WHERE id=?", (item[1],))
            elif kind == "attempt":
                conn.execute("UPDATE events SET attempts=attempts+1 WHERE id=?", (item[1],))

        while True:
            item = self._queue.get()
            batch = [item]
            while True:
                try:
                    batch.append(self._queue.get_nowait())
                except queue.Empty:
                    break
            stop = False
            for entry in batch:
                if entry is None:
                    stop = True
                    continue
                if entry[0] == "flush":
                    pending_flush.append(entry[1])
                    continue
                apply(entry)
                if entry[0] in {"sent", "attempt"} and entry[2] is not None:
                    entry[2].set()
            conn.commit()
            for waiter in pending_flush:
                waiter.set()
            pending_flush = []
            if stop:
                conn.close()
                return


class ReplayGateway(BaseGateway):
    """Publish recorded or synthetic ticks through the real gateway path."""

    default_name = "REPLAY"
    exchanges = [Exchange.SSE, Exchange.SZSE]

    def connect(self, setting: dict) -> None:
        return

    def close(self) -> None:
        return

    def subscribe(self, req) -> None:
        return

    def send_order(self, req) -> str:
        return ""

    def cancel_order(self, req) -> None:
        return

    def query_account(self) -> None:
        return

    def query_position(self) -> None:
        return

    def publish(self, tick: TickData) -> None:
        extra = dict(tick.extra) if isinstance(tick.extra, dict) else {}
        extra.setdefault("received_at", time.perf_counter())
        extra.setdefault("quote_time_ok", True)
        tick.extra = extra
        self.on_tick(tick)


class LayeredEngine:
    """Route ticks off the vn.py event thread and keep per-symbol order."""

    def __init__(
        self,
        *,
        session: str,
        focus: set[str],
        instruments: dict[str, Instrument],
        rails: dict[str, dict],
        rules: list[PoolRule],
        store: PoolStore,
        workers: int = 8,
        queue_soft_limit: int = 2000,
        simulate_focus: bool = True,
    ) -> None:
        self.session = session
        self.focus = focus
        self.instruments = instruments
        self.rails = rails
        self.rules = rules
        self.store = store
        self.queue_soft_limit = queue_soft_limit
        self.simulate_focus = simulate_focus
        self.workers = [
            queue.Queue()
            for _ in range(max(1, workers))
        ]
        self._stop = threading.Event()
        self._threads = [
            threading.Thread(target=self._worker, args=(index,), name=f"etf-pool-{index}", daemon=True)
            for index in range(len(self.workers))
        ]
        self.monitors: dict[str, Fig13Monitor] = {}
        self.last_price: dict[str, float] = {}
        self.scan_hits: list[ScanHit] = []
        self.latencies: list[float] = []
        self.processed = 0
        self.dropped_scan = 0
        self.max_depth = 0
        self._lock = threading.Lock()
        self.pool_slow = False
        for thread in self._threads:
            thread.start()

    def close(self) -> None:
        self._stop.set()
        for bucket in self.workers:
            bucket.put(None)
        for thread in self._threads:
            thread.join(timeout=5)

    def depth(self) -> int:
        return sum(bucket.qsize() for bucket in self.workers)

    def on_event(self, event: Event) -> None:
        """Event callback only routes. It does not judge or write disk."""
        tick: TickData = event.data
        extra = tick.extra if isinstance(tick.extra, dict) else {}
        received = float(extra.get("received_at") or time.perf_counter())
        quote = Quote(
            vt_symbol=tick.vt_symbol,
            last=float(tick.last_price),
            open_price=float(tick.open_price or 0),
            high=float(tick.high_price or 0),
            low=float(tick.low_price or 0),
            pre_close=float(tick.pre_close or 0),
            quote_moment=tick.datetime if tick.datetime.tzinfo else tick.datetime.replace(tzinfo=CHINA_TZ),
            received_at=received,
            quote_time_ok=bool(extra.get("quote_time_ok", True)),
            focus=tick.vt_symbol in self.focus,
            name=tick.name or tick.symbol,
        )
        depth = self.depth()
        if depth > self.max_depth:
            self.max_depth = depth
        if depth >= self.queue_soft_limit:
            self.pool_slow = True
            if not quote.focus:
                self.dropped_scan += 1
                return
        index = hash(quote.vt_symbol) % len(self.workers)
        self.workers[index].put(quote)

    def wait_idle(self, timeout: float = 10) -> bool:
        deadline = time.time() + timeout
        while time.time() < deadline:
            if self.depth() == 0:
                time.sleep(0.01)
                if self.depth() == 0:
                    self.store.flush(timeout=max(0.1, deadline - time.time()))
                    return self.depth() == 0
            time.sleep(0.005)
        return False

    def _worker(self, index: int) -> None:
        bucket = self.workers[index]
        while not self._stop.is_set():
            item = bucket.get()
            if item is None:
                return
            self._handle(item)

    def _handle(self, quote: Quote) -> None:
        started = time.perf_counter()
        events: list[dict] = []
        payload: dict = {"last": quote.last, "quote": quote.quote_moment.isoformat()}
        rule_name = "scan"
        if quote.focus:
            events, payload, rule_name = self._handle_focus(quote)
        else:
            events, payload, rule_name = self._handle_scan(quote)
        self.store.save_monitor(self.session, quote.vt_symbol, rule_name, payload, events)
        elapsed = time.perf_counter() - quote.received_at
        with self._lock:
            self.processed += 1
            self.last_price[quote.vt_symbol] = quote.last
            if quote.focus:
                self.latencies.append(elapsed)
        _ = started

    def _handle_focus(self, quote: Quote) -> tuple[list[dict], dict, str]:
        code = code_from_vt(quote.vt_symbol)
        rails = self.rails.get(code)
        inst = self.instruments.get(quote.vt_symbol)
        if rails is None:
            return self._handle_scan(quote)
        monitor = self.monitors.get(quote.vt_symbol)
        if monitor is None:
            saved = self.store.load_payload(self.session, quote.vt_symbol, "fig13")
            state = Fig13State(valid_on=self.session)
            if saved:
                restored = load_fig13_state(self.session, Path("/dev/null"))
                # Rebuild from sqlite payload when present.
                state = _state_from_payload(saved, self.session)
            simulate = bool(self.simulate_focus and inst is not None and inst.t0)
            monitor = Fig13Monitor(
                rails,
                state,
                symbol=inst.symbol if inst else quote.vt_symbol,
                name=quote.name,
                simulate=simulate,
            )
            self.monitors[quote.vt_symbol] = monitor
        made = monitor.on_quote(
            quote_moment=quote.quote_moment,
            now=quote.quote_moment,
            last=quote.last,
            open_price=quote.open_price or quote.last,
            high=quote.high or quote.last,
            low=quote.low or quote.last,
            pre_close=quote.pre_close,
            quote_time_ok=quote.quote_time_ok,
        )
        events = []
        for item in made:
            events.append(
                {
                    "id": f"{quote.vt_symbol}:{item['id']}",
                    "text": item["text"],
                    "quote_time": item.get("quote_time") or "",
                    "focus": True,
                }
            )
        return events, monitor.state.to_json(), "fig13"

    def _handle_scan(self, quote: Quote) -> tuple[list[dict], dict, str]:
        hits: list[str] = []
        change = None
        if quote.pre_close > 0:
            change = (quote.last / quote.pre_close - 1.0) * 100
        code = code_from_vt(quote.vt_symbol)
        rails = self.rails.get(code)
        for rule in self.rules:
            if rule.vt_symbol not in {"*", quote.vt_symbol}:
                continue
            if rule.kind == "pct" and change is not None and abs(change) >= rule.value:
                hits.append(f"涨跌幅 {change:.2f}%")
            elif rule.kind == "price" and quote.last >= rule.value:
                hits.append(f"现价 {quote.last:.3f} ≥ {rule.value:.3f}")
            elif rule.kind == "rail" and rails is not None:
                lower = float(rails["lower"])
                upper = float(rails["upper"])
                if quote.low <= lower <= quote.high or quote.last <= lower:
                    hits.append(f"靠近下轨 {lower:.6f}")
                if quote.high >= upper or quote.last >= upper:
                    hits.append(f"靠近上轨 {upper:.6f}")
        events: list[dict] = []
        if hits:
            text = f"【全池扫描】{quote.vt_symbol} {quote.name} {quote.last:.3f}｜" + "；".join(hits)
            events.append(
                {
                    "id": f"{self.session}:{quote.vt_symbol}:scan:{quote.quote_moment.strftime('%H%M%S')}",
                    "text": text,
                    "quote_time": quote.quote_moment.strftime("%Y-%m-%d %H:%M:%S"),
                    "focus": False,
                }
            )
            with self._lock:
                self.scan_hits.append(ScanHit(quote.vt_symbol, "scan", text))
        return events, {"last": quote.last, "hits": hits}, "scan"


def _state_from_payload(payload: dict, session: str) -> Fig13State:
    state = Fig13State(valid_on=session)
    state.events = payload.get("events") if isinstance(payload.get("events"), list) else []
    lower = payload.get("lower") if isinstance(payload.get("lower"), dict) else {}
    upper = payload.get("upper") if isinstance(payload.get("upper"), dict) else {}
    state.lower.side = lower.get("side") if lower.get("side") in (-1, 0, 1) else None
    state.lower.count = int(lower.get("count") or 0)
    state.lower.covered = bool(lower.get("covered"))
    state.upper.side = upper.get("side") if upper.get("side") in (-1, 0, 1) else None
    state.upper.count = int(upper.get("count") or 0)
    state.upper.covered = bool(upper.get("covered"))
    state.sim_entered = bool(payload.get("sim_entered"))
    state.sim_entry = payload.get("sim_entry")
    state.sim_exit = payload.get("sim_exit")
    state.sim_reason = payload.get("sim_reason") or ""
    for name in ("open_price", "high", "low", "last"):
        value = payload.get(name)
        setattr(state, name, float(value) if isinstance(value, (int, float)) else None)
    state.last_quote = payload.get("last_quote") or ""
    state.opening_done = bool(payload.get("opening_done"))
    state.tail_done = bool(payload.get("tail_done"))
    state.close_done = bool(payload.get("close_done"))
    state.paused = bool(payload.get("paused"))
    return state


def percentile(values: list[float], pct: float) -> float:
    if not values:
        return 0.0
    ordered = sorted(values)
    index = min(len(ordered) - 1, max(0, int(round((pct / 100) * (len(ordered) - 1)))))
    return ordered[index]


class FeishuOutbox:
    """Send pending events off the quote path. Failures stay pending."""

    def __init__(
        self,
        store: PoolStore,
        sender: Callable[[str], bool],
        observe: bool = True,
    ) -> None:
        self.store = store
        self.sender = sender
        self.observe = observe
        self._stop = threading.Event()
        self._thread = threading.Thread(target=self._run, name="etf-pool-feishu", daemon=True)
        self.sent = 0
        self.failed = 0
        self.observed: list[str] = []

    def start(self) -> None:
        self._thread.start()

    def close(self) -> None:
        self._stop.set()
        self._thread.join(timeout=5)
        self.flush()

    def flush(self) -> None:
        pending = self.store.pending()
        summaries: dict[str, list[dict]] = defaultdict(list)
        for item in pending:
            text = item["text"]
            if item["attempts"]:
                text = f"补发 原时间 {item['quote_time']} {item['text']}"
            if not item["focus"]:
                summaries[item["quote_time"][:16]].append(item)
                continue
            self._deliver(item["id"], text)

        for stamp, items in summaries.items():
            lines = [entry["text"] for entry in items]
            text = f"【全池汇总】{stamp} 命中 {len(lines)} 条｜" + "；".join(lines[:20])
            delivered = self._deliver(f"summary:{stamp}:{len(lines)}", text, persist=False)
            if delivered:
                for entry in items:
                    self.store.mark_sent(entry["id"])

    def _deliver(self, event_id: str, text: str, persist: bool = True) -> bool:
        self.observed.append(text)
        if self.observe:
            if persist:
                self.store.mark_sent(event_id)
            self.sent += 1
            return True
        if self.sender(text):
            if persist:
                self.store.mark_sent(event_id)
            self.sent += 1
            return True
        if persist:
            self.store.bump_attempt(event_id)
        self.failed += 1
        return False

    def _run(self) -> None:
        while not self._stop.is_set():
            self.flush()
            self._stop.wait(1)


def fetch_sina_batch(sina_symbols: list[str], timeout: float = 10) -> dict[str, str]:
    """Fetch one Sina batch. Empty dict means the request failed."""
    if not sina_symbols:
        return {}
    request = urllib.request.Request(
        "https://hq.sinajs.cn/list=" + ",".join(sina_symbols),
        headers={"Referer": SINA_REFERER},
    )
    try:
        with urllib.request.urlopen(request, timeout=timeout) as response:
            text = response.read().decode("gbk", errors="replace")
    except (urllib.error.URLError, TimeoutError):
        return {}
    return {symbol: payload for symbol, payload in SINA_QUOTE_RE.findall(text)}


def tick_from_sina(vt_symbol: str, payload: str, name: str = "") -> TickData | None:
    """Build a TickData from one Sina payload."""
    fields = payload.split(",")
    try:
        last = float(fields[3])
    except (IndexError, ValueError):
        return None
    if last <= 0:
        return None
    symbol, exchange_name = vt_symbol.split(".", 1)
    exchange = Exchange[exchange_name]
    quote_ok = _quote_time_ok(fields)
    if quote_ok:
        moment = datetime.strptime(f"{fields[30].strip()} {fields[31].strip()}", "%Y-%m-%d %H:%M:%S")
        moment = moment.replace(tzinfo=CHINA_TZ)
    else:
        moment = datetime.now(CHINA_TZ)
    tick = TickData(
        symbol=symbol,
        exchange=exchange,
        datetime=moment,
        name=fields[0] if fields else name or symbol,
        last_price=last,
        open_price=_float(fields, 1),
        high_price=_float(fields, 4),
        low_price=_float(fields, 5),
        pre_close=_float(fields, 2),
        gateway_name="SINA",
    )
    tick.extra = {"quote_time_ok": quote_ok, "received_at": time.perf_counter()}
    return tick


def _float(fields: list[str], index: int) -> float:
    try:
        return float(fields[index])
    except (IndexError, ValueError):
        return 0.0


class DualCadenceFeed:
    """Poll focus names quickly and the rest of the pool slowly."""

    def __init__(
        self,
        gateway: ReplayGateway,
        instruments: list[Instrument],
        focus: set[str],
        *,
        pool_seconds: int = 60,
        focus_seconds: int = 5,
        batch_size: int = 80,
        max_inflight: int = 2,
        fetcher: Callable[[list[str]], dict[str, str]] | None = None,
    ) -> None:
        self.gateway = gateway
        self.instruments = {item.vt_symbol: item for item in instruments}
        self.focus = focus
        self.pool_seconds = pool_seconds
        self.focus_seconds = focus_seconds
        self.batch_size = batch_size
        self.max_inflight = max_inflight
        self.fetcher = fetcher or fetch_sina_batch
        self._stop = threading.Event()
        self._focus_thread = threading.Thread(target=self._loop, args=("focus",), daemon=True)
        self._pool_thread = threading.Thread(target=self._loop, args=("pool",), daemon=True)
        self.stats = {
            "focus_rounds": 0,
            "pool_rounds": 0,
            "requested": 0,
            "returned": 0,
            "failed_batches": 0,
        }
        self.latest: dict[str, TickData] = {}
        self._lock = threading.Lock()
        self._stats_lock = threading.Lock()
        self.slow_pool = False

    def start(self) -> None:
        self._focus_thread.start()
        self._pool_thread.start()

    def close(self) -> None:
        self._stop.set()
        self._focus_thread.join(timeout=5)
        self._pool_thread.join(timeout=5)

    def _loop(self, kind: str) -> None:
        interval = self.focus_seconds if kind == "focus" else self.pool_seconds
        while not self._stop.is_set():
            started = time.time()
            self.poll(kind)
            elapsed = time.time() - started
            wait = max(0.1, interval - elapsed)
            if kind == "pool" and self.slow_pool:
                wait = max(wait, interval)
            self._stop.wait(wait)

    def poll(self, kind: str) -> None:
        names = [
            item
            for item in self.instruments.values()
            if (item.vt_symbol in self.focus) == (kind == "focus")
        ]
        if kind == "pool":
            names = [item for item in names if item.vt_symbol not in self.focus]
        batches = [names[i : i + self.batch_size] for i in range(0, len(names), self.batch_size)]
        if not batches:
            if kind == "focus":
                self.stats["focus_rounds"] += 1
            else:
                self.stats["pool_rounds"] += 1
            return
        with ThreadPoolExecutor(max_workers=self.max_inflight) as pool:
            futures = [pool.submit(self._fetch_batch, batch) for batch in batches]
            for future in as_completed(futures):
                future.result()
        if kind == "focus":
            self.stats["focus_rounds"] += 1
        else:
            self.stats["pool_rounds"] += 1

    def _fetch_batch(self, batch: list[Instrument]) -> None:
        sina_symbols = []
        mapping = {}
        for item in batch:
            prefix = SINA_PREFIX[Exchange.SSE if item.exchange == "SH" else Exchange.SZSE]
            sina = f"{prefix}{item.symbol}"
            sina_symbols.append(sina)
            mapping[sina] = item
        with self._stats_lock:
            self.stats["requested"] += len(sina_symbols)
        payloads = self.fetcher(sina_symbols)
        if not payloads:
            with self._stats_lock:
                self.stats["failed_batches"] += 1
            time.sleep(0.2)
            return
        with self._stats_lock:
            self.stats["returned"] += len(payloads)
        for sina, item in mapping.items():
            payload = payloads.get(sina)
            if not payload:
                continue
            tick = tick_from_sina(item.vt_symbol, payload)
            if tick is None:
                continue
            with self._lock:
                previous = self.latest.get(item.vt_symbol)
                if previous is not None and previous.datetime == tick.datetime and previous.last_price == tick.last_price:
                    continue
                self.latest[item.vt_symbol] = tick
            self.gateway.publish(tick)
