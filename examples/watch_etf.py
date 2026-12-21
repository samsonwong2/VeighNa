#!/usr/bin/env python
"""Watch latest Sina prices and send Feishu alerts.

The default command reads examples/watchlist.csv.
``--rules7`` rewrites examples/watch_159980.csv from the latest rules7
checklist and watches only SZ159980.
``--fig13`` freezes fig13 pre-open rails and watches only SZ159980.
"""

import argparse
import csv
import json
import re
import sys
import threading
import time
import urllib.error
import urllib.request
from dataclasses import dataclass
from datetime import date, datetime, timedelta
from decimal import Decimal, InvalidOperation, ROUND_HALF_UP
from pathlib import Path

from vnpy.event import Event, EventEngine
from vnpy.trader.constant import Exchange
from vnpy.trader.engine import MainEngine
from vnpy.trader.event import EVENT_TICK
from vnpy.trader.object import SubscribeRequest, TickData

from fig13_alerts import (
    POLL_SECONDS,
    Fig13Monitor,
    freeze_rails,
    load_state,
    mark_sent,
    pending_events,
    retry_text,
    save_state,
    seconds_until_open,
)
from sina_gateway import CHINA_TZ, SINA_PREFIX, SinaGateway, in_continuous_auction


EXAMPLES_DIR = Path(__file__).resolve().parent
WATCHLIST_PATH = EXAMPLES_DIR / "watchlist.csv"
SETTINGS_PATH = EXAMPLES_DIR / "settings.csv"
FEISHU_PATH = EXAMPLES_DIR / "feishu.json"
STATE_PATH = EXAMPLES_DIR / ".alert_state.json"
LEGACY_STATE_PATH = EXAMPLES_DIR / ".518880_alert_state.json"
LEGACY_SYMBOL = "518880.SSE"
WATCHLIST_COLUMNS = ("symbol", "exchange", "take_profit", "stop_loss")
PLOTLY_ROOT = Path.home() / "temp" / "plotly_outputs"
RULES7_CODE = "SZ159980"
RULES7_WATCH_PATH = EXAMPLES_DIR / "watch_159980.csv"
RULES7_STATE_PATH = EXAMPLES_DIR / ".rules7_alert_state.json"
RULES7_COLUMNS = (
    "symbol",
    "exchange",
    "name",
    "position",
    "alert",
    "op",
    "price",
    "as_of",
    "valid_on",
)
RULES7_NEEDED = (
    "代码",
    "名称",
    "今日状态",
    "卖规则",
    "买点价",
    "图9上轨",
    "图8上轨",
    "回落止损价",
    "本笔已进入G1",
)
SELL_BAND = {
    "图9": ("图9上轨", "图9贴上轨"),
    "图8": ("图8上轨", "图8贴上轨"),
}
OPENING_ALERT = "开盘"
PRICE_QUANT = Decimal("0.0001")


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


@dataclass(frozen=True)
class Rules7Level:
    """One price line taken from the rules7 checklist."""

    symbol: str
    exchange: Exchange
    name: str
    position: str
    alert: str
    op: str
    price: str
    as_of: str
    valid_on: str

    @property
    def vt_symbol(self) -> str:
        """Local code used in logs and alert state."""
        return f"{self.symbol}.{self.exchange.value}"

    def crossed(self, last_price: float) -> bool:
        """True when the latest price is through this line."""
        last = Decimal(f"{last_price:.4f}")
        threshold = Decimal(self.price)
        if self.op == "le":
            return last <= threshold
        return last >= threshold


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


def post_feishu(vt_symbol: str, text: str) -> bool:
    """POST one text message. Return True only when Feishu accepts it."""
    webhook = load_feishu_webhook()
    if not webhook:
        return False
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
        print(f"{vt_symbol} 飞书发送失败: {exc}", file=sys.stderr)
        return False
    if result.get("code") != 0:
        print(f"{vt_symbol} 飞书发送失败: {result}", file=sys.stderr)
        return False
    return True


def notify_feishu(trade_date: str, target: WatchTarget, last_price: float, signal: str) -> None:
    """Post one alert. A failure is printed and left for the next poll."""
    if signal == "未触发":
        return

    previous = load_alert_state().get(target.vt_symbol, {})
    if previous.get("date") == trade_date and previous.get("signal") == signal:
        print(f"{trade_date} {target.vt_symbol} {signal} 已经通知过")
        return

    text = (
        f"【价格报警】{trade_date} {target.vt_symbol} {signal} "
        f"最新价 {last_price:.3f} "
        f"止盈 {target.take_profit:.3f} 止损 {target.stop_loss:.3f}"
    )
    if not post_feishu(target.vt_symbol, text):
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


def quote_moment(moment: datetime) -> datetime:
    """Return the quote time in Shanghai."""
    if moment.tzinfo is None:
        return moment.replace(tzinfo=CHINA_TZ)
    return moment.astimezone(CHINA_TZ)


def next_weekday(day: date) -> date:
    """Return the next Monday-to-Friday date after day."""
    nxt = day + timedelta(days=1)
    while nxt.weekday() >= 5:
        nxt += timedelta(days=1)
    return nxt


def parse_price(text: str) -> str | None:
    """Normalize one checklist price to four decimal places."""
    raw = text.strip()
    if not raw or raw == "—":
        return None
    try:
        number = Decimal(raw)
    except InvalidOperation:
        return None
    if not number.is_finite() or number <= 0:
        return None
    return f"{number.quantize(PRICE_QUANT, rounding=ROUND_HALF_UP)}"


def band_price(rail: str) -> str:
    """Touch price of an upper rail: rail × 0.99."""
    number = Decimal(rail) * Decimal("0.99")
    return f"{number.quantize(PRICE_QUANT, rounding=ROUND_HALF_UP)}"


def checklist_as_of(path: Path) -> str | None:
    """Read the checklist date from its file name."""
    match = re.fullmatch(r"rules7_checklist_(\d{8})\.csv", path.name)
    if match is None:
        return None
    try:
        day = datetime.strptime(match.group(1), "%Y%m%d").date()
    except ValueError:
        return None
    return day.isoformat()


def symbol_exchange(code: str) -> tuple[str, Exchange] | None:
    """Split SZ159980 into 159980 and SZSE."""
    upper = code.strip().upper()
    if upper.startswith("SZ") and upper[2:].isdigit():
        return upper[2:], Exchange.SZSE
    if upper.startswith("SH") and upper[2:].isdigit():
        return upper[2:], Exchange.SSE
    return None


def latest_checklist(root: Path = PLOTLY_ROOT) -> Path | None:
    """Return the newest rules7 checklist under a from_listing directory."""
    if not root.is_dir():
        return None
    best_tag = ""
    best_path: Path | None = None
    for directory in root.iterdir():
        match = re.fullmatch(r"(\d{8})_from_listing", directory.name)
        if match is None or not directory.is_dir():
            continue
        tag = match.group(1)
        path = directory / f"rules7_checklist_{tag}.csv"
        if path.is_file() and tag > best_tag:
            best_tag = tag
            best_path = path
    return best_path


def _rules7_level(
    parsed: tuple[str, Exchange],
    row: dict[str, str],
    alert: str,
    op: str,
    price: str,
    as_of: str,
    valid_on: str,
) -> Rules7Level:
    """Build one output row from the shared checklist fields."""
    symbol, exchange = parsed
    return Rules7Level(
        symbol=symbol,
        exchange=exchange,
        name=(row.get("名称") or "").strip(),
        position=(row.get("今日状态") or "").strip(),
        alert=alert,
        op=op,
        price=price,
        as_of=as_of,
        valid_on=valid_on,
    )


def levels_from_checklist(path: Path, code: str = RULES7_CODE) -> list[Rules7Level] | None:
    """Turn the SZ159980 checklist row into the lines to watch next session."""
    as_of = checklist_as_of(path)
    if as_of is None:
        print(f"清单文件名没有日期: {path}", file=sys.stderr)
        return None
    if not path.is_file():
        print(f"找不到 rules7 清单: {path}", file=sys.stderr)
        return None
    try:
        with path.open(encoding="utf-8-sig", newline="") as handle:
            reader = csv.DictReader(handle)
            fieldnames = tuple(reader.fieldnames or ())
            rows = list(reader)
    except OSError as exc:
        print(f"读取 rules7 清单失败: {path}: {exc}", file=sys.stderr)
        return None
    missing = [name for name in RULES7_NEEDED if name not in fieldnames]
    if missing:
        print(f"清单缺少列 {','.join(missing)}: {path}", file=sys.stderr)
        return None

    matched = [row for row in rows if (row.get("代码") or "").strip().upper() == code.upper()]
    if not matched:
        print(f"清单里没有 {code}: {path}", file=sys.stderr)
        return None
    if len(matched) != 1:
        print(f"清单里 {code} 重复: {path}", file=sys.stderr)
        return None
    row = matched[0]
    parsed = symbol_exchange(code)
    if parsed is None:
        print(f"{code} 代码无法对应交易所", file=sys.stderr)
        return None
    name = (row.get("名称") or "").strip()
    position = (row.get("今日状态") or "").strip()
    if not name:
        print(f"{code} 缺少名称: {path}", file=sys.stderr)
        return None
    if position not in {"持仓", "空仓"}:
        print(f"{code} 今日状态必须是持仓或空仓: {path}", file=sys.stderr)
        return None
    g1_text = (row.get("本笔已进入G1") or "").strip()
    if g1_text not in {"", "是"}:
        print(f"{code} 本笔已进入G1 无法识别: {path}", file=sys.stderr)
        return None
    valid_on = next_weekday(date.fromisoformat(as_of)).isoformat()
    levels: list[Rules7Level] = []
    if position == "持仓":
        stop = parse_price(row.get("回落止损价") or "")
        if stop is None:
            print(f"{code} 缺少回落止损价: {path}", file=sys.stderr)
            return None
        levels.append(_rules7_level(parsed, row, "回落止损", "le", stop, as_of, valid_on))
        if g1_text != "是":
            band = SELL_BAND.get((row.get("卖规则") or "").strip())
            if band is None:
                print(f"{code} 卖规则无法对应上轨: {path}", file=sys.stderr)
                return None
            column, alert = band
            rail = parse_price(row.get(column) or "")
            if rail is None:
                print(f"{code} 缺少{column}: {path}", file=sys.stderr)
                return None
            levels.append(
                _rules7_level(parsed, row, alert, "ge", band_price(rail), as_of, valid_on)
            )
        return levels

    buy = parse_price(row.get("买点价") or "")
    if buy is None:
        print(f"{code} 缺少买点价: {path}", file=sys.stderr)
        return None
    levels.append(_rules7_level(parsed, row, "买点价", "le", buy, as_of, valid_on))
    return levels


def write_rules7_watch(levels: list[Rules7Level], path: Path = RULES7_WATCH_PATH) -> None:
    """Write the watch file consumed by --rules7."""
    with path.open("w", encoding="utf-8", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=RULES7_COLUMNS, lineterminator="\n")
        writer.writeheader()
        for level in levels:
            writer.writerow(
                {
                    "symbol": level.symbol,
                    "exchange": level.exchange.value,
                    "name": level.name,
                    "position": level.position,
                    "alert": level.alert,
                    "op": level.op,
                    "price": level.price,
                    "as_of": level.as_of,
                    "valid_on": level.valid_on,
                }
            )


def _iso_day(text: str) -> str | None:
    """Return text when it is YYYY-MM-DD."""
    try:
        return datetime.strptime(text, "%Y-%m-%d").date().isoformat()
    except ValueError:
        return None


def load_rules7_watch(path: Path = RULES7_WATCH_PATH) -> list[Rules7Level] | None:
    """Read the watch file. Print the reason and return None on failure."""
    if not path.is_file():
        print(f"找不到 rules7 盯盘文件: {path}", file=sys.stderr)
        return None
    try:
        with path.open(encoding="utf-8-sig", newline="") as handle:
            reader = csv.DictReader(handle)
            fieldnames = tuple(reader.fieldnames or ())
            rows = list(reader)
    except OSError as exc:
        print(f"读取 rules7 盯盘文件失败: {path}: {exc}", file=sys.stderr)
        return None
    if fieldnames != RULES7_COLUMNS:
        print(f"rules7 盯盘文件表头无效: {path}", file=sys.stderr)
        return None
    if not rows:
        print(f"rules7 盯盘文件没有数据行: {path}", file=sys.stderr)
        return None

    levels: list[Rules7Level] = []
    for line_no, row in enumerate(rows, start=2):
        symbol = (row.get("symbol") or "").strip()
        exchange_name = (row.get("exchange") or "").strip().upper()
        name = (row.get("name") or "").strip()
        position = (row.get("position") or "").strip()
        alert = (row.get("alert") or "").strip()
        op = (row.get("op") or "").strip()
        price = parse_price(row.get("price") or "")
        as_of = _iso_day((row.get("as_of") or "").strip())
        valid_on = _iso_day((row.get("valid_on") or "").strip())
        if (
            not symbol
            or exchange_name not in Exchange.__members__
            or Exchange[exchange_name] not in SINA_PREFIX
            or not name
            or position not in {"持仓", "空仓"}
            or not alert
            or op not in {"le", "ge"}
            or price is None
            or as_of is None
            or valid_on is None
        ):
            print(f"{path}:{line_no} 盯盘行无效", file=sys.stderr)
            return None
        levels.append(
            Rules7Level(
                symbol=symbol,
                exchange=Exchange[exchange_name],
                name=name,
                position=position,
                alert=alert,
                op=op,
                price=price,
                as_of=as_of,
                valid_on=valid_on,
            )
        )
    symbols = {level.vt_symbol for level in levels}
    positions = {level.position for level in levels}
    as_ofs = {level.as_of for level in levels}
    valid_ons = {level.valid_on for level in levels}
    if len(symbols) != 1 or len(positions) != 1 or len(as_ofs) != 1 or len(valid_ons) != 1:
        print(f"rules7 盯盘文件必须是同一只标的的同一天: {path}", file=sys.stderr)
        return None
    return levels


def refresh_rules7_watch(
    root: Path = PLOTLY_ROOT,
    dest: Path = RULES7_WATCH_PATH,
) -> list[Rules7Level] | None:
    """Rewrite the watch file from the latest checklist and read it back."""
    checklist = latest_checklist(root)
    if checklist is None:
        print(f"找不到 rules7 清单: {root}", file=sys.stderr)
        return None
    levels = levels_from_checklist(checklist)
    if levels is None:
        return None
    write_rules7_watch(levels, dest)
    loaded = load_rules7_watch(dest)
    if loaded is None:
        return None
    print(f"已写入 {dest}")
    print(f"来源 {checklist}")
    return loaded


def load_rules7_state(path: Path | None = None) -> dict[str, dict[str, object]]:
    """Return sent alert names keyed by local code."""
    path = RULES7_STATE_PATH if path is None else path
    if not path.exists():
        return {}
    try:
        raw = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        return {}
    if not isinstance(raw, dict):
        return {}
    state: dict[str, dict[str, object]] = {}
    for vt_symbol, entry in raw.items():
        if not isinstance(entry, dict):
            continue
        trade_date = entry.get("date")
        alerts = entry.get("alerts")
        if (
            isinstance(trade_date, str)
            and isinstance(alerts, list)
            and all(isinstance(item, str) for item in alerts)
        ):
            state[str(vt_symbol)] = {"date": trade_date, "alerts": list(alerts)}
    return state


def rules7_sent(
    vt_symbol: str,
    trade_date: str,
    alert: str,
    path: Path | None = None,
) -> bool:
    """True when this alert was already accepted for the session date."""
    entry = load_rules7_state(path).get(vt_symbol)
    if not isinstance(entry, dict) or entry.get("date") != trade_date:
        return False
    alerts = entry.get("alerts")
    return isinstance(alerts, list) and alert in alerts


def remember_rules7(
    vt_symbol: str,
    trade_date: str,
    alert: str,
    path: Path | None = None,
) -> None:
    """Remember one accepted alert without dropping the others from that day."""
    path = RULES7_STATE_PATH if path is None else path
    state = load_rules7_state(path)
    entry = state.get(vt_symbol)
    alerts: list[str] = []
    if isinstance(entry, dict) and entry.get("date") == trade_date:
        stored = entry.get("alerts")
        if isinstance(stored, list):
            alerts = [item for item in stored if isinstance(item, str)]
    if alert not in alerts:
        alerts.append(alert)
    state[vt_symbol] = {"date": trade_date, "alerts": alerts}
    path.write_text(json.dumps(state, ensure_ascii=False), encoding="utf-8")


def notify_rules7(vt_symbol: str, trade_date: str, alert: str, text: str) -> None:
    """Post one rules7 line. A failure is printed and left for the next poll."""
    if rules7_sent(vt_symbol, trade_date, alert):
        print(f"{trade_date} {vt_symbol} {alert} 已经通知过")
        return
    if not post_feishu(vt_symbol, text):
        return
    remember_rules7(vt_symbol, trade_date, alert)
    print(f"{vt_symbol} 飞书已发送")


def opening_text(levels: list[Rules7Level]) -> str:
    """Daily price card sent on the first in-session quote."""
    head = levels[0]
    pieces = " ".join(f"{level.alert} {level.price}" for level in levels)
    return f"【盯盘】{head.valid_on} {head.vt_symbol} {head.position} {pieces}"


def on_rules7_tick(event: Event, levels: list[Rules7Level]) -> None:
    """Send the daily levels once, then one Feishu message per crossed line."""
    tick: TickData = event.data
    mine = [level for level in levels if level.vt_symbol == tick.vt_symbol]
    if not mine:
        return
    head = mine[0]
    moment = quote_moment(tick.datetime)
    day = f"{moment:%Y-%m-%d}"
    if day != head.valid_on or not in_continuous_auction():
        if day != head.valid_on:
            reason = f"行情日 {day} 不是盯盘日 {head.valid_on}"
        else:
            reason = "非连续竞价"
        print(
            f"{moment:%Y-%m-%d %H:%M:%S}  {tick.vt_symbol}  "
            f"最新 {tick.last_price:.4f}  "
            f"清单日 {head.as_of}  {reason}，不发飞书"
        )
        return
    prices = "  ".join(f"{level.alert} {level.price}" for level in mine)
    print(
        f"{moment:%Y-%m-%d %H:%M:%S}  {tick.vt_symbol}  "
        f"最新 {tick.last_price:.4f}  {prices}"
    )
    notify_rules7(head.vt_symbol, head.valid_on, OPENING_ALERT, opening_text(mine))
    for level in mine:
        if not level.crossed(tick.last_price):
            continue
        text = (
            f"【价格报警】{level.valid_on} {level.vt_symbol} {level.alert} "
            f"最新价 {tick.last_price:.4f} 阈值 {level.price} 清单日 {level.as_of}"
        )
        notify_rules7(level.vt_symbol, level.valid_on, level.alert, text)


def run_quotes(requests: list[SubscribeRequest], handler) -> int:
    """Connect Sina and block until the quote thread exits."""
    if load_poll_seconds() is None:
        return 1
    event_engine = EventEngine()
    main_engine = MainEngine(event_engine)
    main_engine.add_gateway(SinaGateway)
    event_engine.register(EVENT_TICK, handler)
    main_engine.connect({}, SinaGateway.default_name)
    for request in requests:
        main_engine.subscribe(request, SinaGateway.default_name)
    gateway = main_engine.get_gateway(SinaGateway.default_name)
    if isinstance(gateway, SinaGateway):
        gateway.wait()
    main_engine.close()
    return 0


def run_watchlist() -> int:
    """Watch every row in the hand-written watchlist."""
    targets = load_watchlist()
    if targets is None:
        return 1
    migrate_legacy_state(targets)
    by_symbol = {target.vt_symbol: target for target in targets}
    requests = [
        SubscribeRequest(symbol=target.symbol, exchange=target.exchange) for target in targets
    ]
    return run_quotes(requests, lambda event: on_tick(event, by_symbol))


def run_rules7() -> int:
    """Rewrite the SZ159980 file and watch only that symbol."""
    levels = refresh_rules7_watch()
    if levels is None:
        return 1
    targets = load_watchlist()
    if targets is None:
        return 1
    head = levels[0]
    listed = any(
        item.symbol == head.symbol and item.exchange == head.exchange for item in targets
    )
    if not listed:
        print(
            f"{head.vt_symbol} 不在盯盘名单 {WATCHLIST_PATH} 里，新浪网关无法订阅",
            file=sys.stderr,
        )
        return 1
    request = SubscribeRequest(symbol=head.symbol, exchange=head.exchange)
    return run_quotes([request], lambda event: on_rules7_tick(event, levels))


def _fig13_sender(monitor: Fig13Monitor, lock: threading.Lock, stop: threading.Event) -> None:
    """Send pending fig13 events without blocking quote sampling."""
    while not stop.is_set():
        with lock:
            pending = list(pending_events(monitor.state))
        for item in pending:
            attempts = int(item.get("attempts") or 0)
            text = str(item.get("text") or "")
            if attempts:
                text = retry_text(item)
            if post_feishu("159980.SZSE", text):
                with lock:
                    mark_sent(monitor.state, str(item.get("id")))
                    save_state(monitor.state)
            else:
                with lock:
                    for stored in monitor.state.events:
                        if stored.get("id") == item.get("id"):
                            stored["attempts"] = attempts + 1
                    save_state(monitor.state)
        stop.wait(1)


def _fig13_clock(monitor: Fig13Monitor, lock: threading.Lock, stop: threading.Event) -> None:
    """Fire the 14:55 position check even if no new quote arrives."""
    while not stop.is_set():
        now = datetime.now(CHINA_TZ)
        with lock:
            made = monitor.tail_if_due(now)
            if made:
                save_state(monitor.state)
        stop.wait(1)


def on_fig13_tick(event: Event, monitor: Fig13Monitor, lock: threading.Lock) -> None:
    """Validate one tick and record fig13 events."""
    tick: TickData = event.data
    if tick.vt_symbol != "159980.SZSE":
        return
    extra = tick.extra if isinstance(tick.extra, dict) else {}
    moment = quote_moment(tick.datetime)
    now = datetime.now(CHINA_TZ)
    with lock:
        made = monitor.on_quote(
            quote_moment=moment,
            now=now,
            last=tick.last_price,
            open_price=tick.open_price,
            high=tick.high_price,
            low=tick.low_price,
            pre_close=tick.pre_close,
            quote_time_ok=bool(extra.get("quote_time_ok")),
        )
        save_state(monitor.state)
    for item in made:
        print(item.get("text"))


def run_fig13() -> int:
    """Freeze today's fig13 rails and watch only SZ159980."""
    now = datetime.now(CHINA_TZ)
    rails = freeze_rails(now.date())
    if rails is None:
        return 1
    targets = load_watchlist()
    if targets is None:
        return 1
    if not any(item.symbol == "159980" and item.exchange == Exchange.SZSE for item in targets):
        print("159980.SZSE 不在盯盘名单里，新浪网关无法订阅", file=sys.stderr)
        return 1
    wait = seconds_until_open(datetime.now(CHINA_TZ))
    if wait > 0:
        print(f"等待开盘 {wait:.0f} 秒")
        time.sleep(wait)
    monitor = Fig13Monitor(rails, load_state(str(rails["valid_on"])))
    lock = threading.Lock()
    stop = threading.Event()
    sender = threading.Thread(target=_fig13_sender, args=(monitor, lock, stop), daemon=True)
    clock = threading.Thread(target=_fig13_clock, args=(monitor, lock, stop), daemon=True)
    sender.start()
    clock.start()

    event_engine = EventEngine()
    main_engine = MainEngine(event_engine)
    main_engine.add_gateway(SinaGateway)
    event_engine.register(EVENT_TICK, lambda event: on_fig13_tick(event, monitor, lock))
    main_engine.connect({"poll_seconds": POLL_SECONDS}, SinaGateway.default_name)
    main_engine.subscribe(
        SubscribeRequest(symbol="159980", exchange=Exchange.SZSE),
        SinaGateway.default_name,
    )
    gateway = main_engine.get_gateway(SinaGateway.default_name)
    if isinstance(gateway, SinaGateway):
        gateway.wait()
    main_engine.close()

    now = datetime.now(CHINA_TZ)
    with lock:
        quote_clock = monitor.state.last_quote[11:19] if len(monitor.state.last_quote) >= 19 else ""
        if not monitor.state.close_done and quote_clock >= "15:00:00":
            monitor.close_events(monitor.state.last_quote, monitor.state.last)
            save_state(monitor.state)
    stop.set()
    sender.join(timeout=20)
    clock.join(timeout=2)
    return 0


def main(argv: list[str] | None = None) -> int:
    """Run the watchlist, the rules7 file, or the fig13 rails."""
    parser = argparse.ArgumentParser(description="盯盘并通过飞书发送价格提醒")
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument(
        "--rules7",
        action="store_true",
        help="从最新 rules7 清单生成 watch_159980.csv，只盯 SZ159980",
    )
    mode.add_argument(
        "--fig13",
        action="store_true",
        help="冻结图13盘前轨道，只盯 SZ159980",
    )
    args = parser.parse_args(argv)
    if args.fig13:
        return run_fig13()
    if args.rules7:
        return run_rules7()
    return run_watchlist()


if __name__ == "__main__":
    sys.exit(main())
