#!/usr/bin/env python
"""Watch latest Sina prices for every ETF in the local watchlist."""

import csv
import json
import sys
import urllib.error
import urllib.request
from dataclasses import dataclass
from pathlib import Path

from vnpy.event import Event, EventEngine
from vnpy.trader.constant import Exchange
from vnpy.trader.engine import MainEngine
from vnpy.trader.event import EVENT_TICK
from vnpy.trader.object import SubscribeRequest, TickData

from sina_gateway import SINA_PREFIX, SinaGateway, in_continuous_auction


EXAMPLES_DIR = Path(__file__).resolve().parent
WATCHLIST_PATH = EXAMPLES_DIR / "watchlist.csv"
SETTINGS_PATH = EXAMPLES_DIR / "settings.csv"
FEISHU_PATH = EXAMPLES_DIR / "feishu.json"
STATE_PATH = EXAMPLES_DIR / ".alert_state.json"
LEGACY_STATE_PATH = EXAMPLES_DIR / ".518880_alert_state.json"
LEGACY_SYMBOL = "518880.SSE"
WATCHLIST_COLUMNS = ("symbol", "exchange", "take_profit", "stop_loss")


@dataclass(frozen=True)
class WatchTarget:
    """One ETF and the thresholds used to judge its latest price."""

    symbol: str
    exchange: Exchange
    take_profit: float
    stop_loss: float

    @property
    def vt_symbol(self) -> str:
        """Local code used in logs and alert state."""
        return f"{self.symbol}.{self.exchange.value}"


def signal_for_close(close_price: float, take_profit: float, stop_loss: float) -> str:
    """Long position: take profit above, stop loss below."""
    if close_price >= take_profit:
        return "止盈"
    if close_price <= stop_loss:
        return "止损"
    return "未触发"


def load_poll_seconds(path: Path = SETTINGS_PATH) -> int | None:
    """Read the single shared poll interval. Print the reason and return None on failure."""
    if not path.exists():
        print(f"找不到轮询配置: {path}", file=sys.stderr)
        return None
    try:
        with path.open(encoding="utf-8", newline="") as handle:
            reader = csv.DictReader(handle)
            fieldnames = tuple(reader.fieldnames or ())
            rows = list(reader)
    except OSError as exc:
        print(f"读取轮询配置失败: {path}: {exc}", file=sys.stderr)
        return None
    if fieldnames != ("poll_seconds",):
        print(f"轮询配置表头必须是 poll_seconds: {path}", file=sys.stderr)
        return None
    if len(rows) != 1:
        print(f"轮询配置需要恰好一行数据: {path}", file=sys.stderr)
        return None
    try:
        poll_seconds = int((rows[0].get("poll_seconds") or "").strip())
    except ValueError:
        print(f"轮询秒数无法解析: {path}", file=sys.stderr)
        return None
    if poll_seconds <= 0:
        print(f"轮询秒数必须是正整数: {path}", file=sys.stderr)
        return None
    return poll_seconds


def load_watchlist(path: Path = WATCHLIST_PATH) -> list[WatchTarget] | None:
    """Read and validate the watchlist. Print the reason and return None on failure."""
    if not path.exists():
        print(f"找不到盯盘文件: {path}", file=sys.stderr)
        return None
    try:
        with path.open(encoding="utf-8", newline="") as handle:
            reader = csv.DictReader(handle)
            fieldnames = tuple(reader.fieldnames or ())
            rows = list(reader)
    except OSError as exc:
        print(f"读取盯盘文件失败: {path}: {exc}", file=sys.stderr)
        return None
    if fieldnames != WATCHLIST_COLUMNS:
        print(
            f"盯盘文件表头必须是 {','.join(WATCHLIST_COLUMNS)}: {path}",
            file=sys.stderr,
        )
        return None
    if not rows:
        print(f"盯盘文件没有数据行: {path}", file=sys.stderr)
        return None

    targets: list[WatchTarget] = []
    seen: set[str] = set()
    for line_no, row in enumerate(rows, start=2):
        symbol = (row.get("symbol") or "").strip()
        exchange_name = (row.get("exchange") or "").strip().upper()
        if not symbol or exchange_name not in Exchange.__members__:
            print(f"{path}:{line_no} 代码或交易所无效", file=sys.stderr)
            return None
        exchange = Exchange[exchange_name]
        if exchange not in SINA_PREFIX:
            print(f"{path}:{line_no} 交易所只接受 SSE 或 SZSE", file=sys.stderr)
            return None
        try:
            take_profit = float((row.get("take_profit") or "").strip())
            stop_loss = float((row.get("stop_loss") or "").strip())
        except ValueError:
            print(f"{path}:{line_no} 止盈或止损无法解析", file=sys.stderr)
            return None
        if stop_loss >= take_profit:
            print(f"{path}:{line_no} 止损价必须低于止盈价", file=sys.stderr)
            return None
        target = WatchTarget(
            symbol=symbol,
            exchange=exchange,
            take_profit=take_profit,
            stop_loss=stop_loss,
        )
        if target.vt_symbol in seen:
            print(f"{path}:{line_no} 重复的标的 {target.vt_symbol}", file=sys.stderr)
            return None
        seen.add(target.vt_symbol)
        targets.append(target)
    return targets


def load_alert_state() -> dict[str, dict[str, str]]:
    """Return alerts keyed by local code."""
    if not STATE_PATH.exists():
        return {}
    try:
        raw = json.loads(STATE_PATH.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        return {}
    if not isinstance(raw, dict):
        return {}
    state: dict[str, dict[str, str]] = {}
    for vt_symbol, entry in raw.items():
        if not isinstance(entry, dict):
            continue
        trade_date = entry.get("date")
        signal = entry.get("signal")
        if isinstance(trade_date, str) and isinstance(signal, str):
            state[str(vt_symbol)] = {"date": trade_date, "signal": signal}
    return state


def save_alert_state(vt_symbol: str, trade_date: str, signal: str) -> None:
    """Remember a successfully sent date and direction for one local code."""
    state = load_alert_state()
    state[vt_symbol] = {"date": trade_date, "signal": signal}
    STATE_PATH.write_text(json.dumps(state, ensure_ascii=False), encoding="utf-8")


def migrate_legacy_state(targets: list[WatchTarget]) -> None:
    """Copy the old single-symbol alert onto 518880.SSE when that row is watched."""
    if STATE_PATH.exists() or not LEGACY_STATE_PATH.exists():
        return
    if LEGACY_SYMBOL not in {target.vt_symbol for target in targets}:
        return
    try:
        raw = json.loads(LEGACY_STATE_PATH.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        return
    if not isinstance(raw, dict) or set(raw) != {"date", "signal"}:
        return
    trade_date = raw.get("date")
    signal = raw.get("signal")
    if not isinstance(trade_date, str) or not isinstance(signal, str):
        return
    STATE_PATH.write_text(
        json.dumps(
            {LEGACY_SYMBOL: {"date": trade_date, "signal": signal}},
            ensure_ascii=False,
        ),
        encoding="utf-8",
    )


def load_feishu_webhook(path: Path = FEISHU_PATH) -> str:
    """Read the Feishu webhook URL from the local JSON file."""
    if not path.exists():
        print(f"找不到飞书配置: {path}", file=sys.stderr)
        return ""
    try:
        raw = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        print(f"读取飞书配置失败: {path}: {exc}", file=sys.stderr)
        return ""
    if not isinstance(raw, dict):
        print(f"飞书配置必须是 JSON 对象: {path}", file=sys.stderr)
        return ""
    webhook = raw.get("webhook")
    if not isinstance(webhook, str) or not webhook.strip():
        print(f"飞书配置缺少 webhook: {path}", file=sys.stderr)
        return ""
    return webhook.strip()


def notify_feishu(trade_date: str, target: WatchTarget, last_price: float, signal: str) -> None:
    """Post one alert. A failure is printed and left for the next poll."""
    if signal == "未触发":
        return

    previous = load_alert_state().get(target.vt_symbol, {})
    if previous.get("date") == trade_date and previous.get("signal") == signal:
        print(f"{trade_date} {target.vt_symbol} {signal} 已经通知过")
        return

    webhook = load_feishu_webhook()
    if not webhook:
        return

    text = (
        f"【价格报警】{trade_date} {target.vt_symbol} {signal} "
        f"最新价 {last_price:.3f} "
        f"止盈 {target.take_profit:.3f} 止损 {target.stop_loss:.3f}"
    )
    body = json.dumps(
        {"msg_type": "text", "content": {"text": text}},
        ensure_ascii=False,
    ).encode("utf-8")
    request = urllib.request.Request(
        webhook,
        data=body,
        headers={"Content-Type": "application/json; charset=utf-8"},
        method="POST",
    )
    try:
        with urllib.request.urlopen(request, timeout=15) as response:
            result = json.loads(response.read().decode("utf-8"))
    except (urllib.error.URLError, TimeoutError, json.JSONDecodeError) as exc:
        print(f"{target.vt_symbol} 飞书发送失败: {exc}", file=sys.stderr)
        return
    if result.get("code") != 0:
        print(f"{target.vt_symbol} 飞书发送失败: {result}", file=sys.stderr)
        return

    save_alert_state(target.vt_symbol, trade_date, signal)
    print(f"{target.vt_symbol} 飞书已发送")


def on_tick(event: Event, targets: dict[str, WatchTarget]) -> None:
    """Judge one tick and send Feishu only when a threshold is crossed."""
    tick: TickData = event.data
    target = targets.get(tick.vt_symbol)
    if target is None:
        return
    signal = signal_for_close(tick.last_price, target.take_profit, target.stop_loss)
    print(
        f"{tick.datetime:%Y-%m-%d %H:%M:%S}  {tick.vt_symbol}  "
        f"最新 {tick.last_price:.3f}  "
        f"止盈 {target.take_profit:.3f}  止损 {target.stop_loss:.3f}  "
        f"{signal}"
    )
    if in_continuous_auction():
        notify_feishu(f"{tick.datetime:%Y-%m-%d}", target, tick.last_price, signal)


def main() -> int:
    """Connect the Sina gateway and let tick events drive alerts."""
    targets = load_watchlist()
    if targets is None or load_poll_seconds() is None:
        return 1
    migrate_legacy_state(targets)
    by_symbol = {target.vt_symbol: target for target in targets}

    event_engine = EventEngine()
    main_engine = MainEngine(event_engine)
    main_engine.add_gateway(SinaGateway)
    event_engine.register(EVENT_TICK, lambda event: on_tick(event, by_symbol))
    main_engine.connect({}, SinaGateway.default_name)
    for target in targets:
        main_engine.subscribe(
            SubscribeRequest(symbol=target.symbol, exchange=target.exchange),
            SinaGateway.default_name,
        )

    gateway = main_engine.get_gateway(SinaGateway.default_name)
    if isinstance(gateway, SinaGateway):
        gateway.wait()
    main_engine.close()
    return 0


if __name__ == "__main__":
    sys.exit(main())
