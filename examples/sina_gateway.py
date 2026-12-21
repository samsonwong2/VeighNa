"""Sina ETF quote gateway. It publishes ticks and does not send orders."""

import csv
import re
import threading
import urllib.error
import urllib.request
from datetime import datetime, timedelta
from pathlib import Path
from zoneinfo import ZoneInfo

from vnpy.event import EventEngine
from vnpy.trader.constant import Exchange, Product
from vnpy.trader.gateway import BaseGateway
from vnpy.trader.object import CancelRequest, ContractData, OrderRequest, SubscribeRequest, TickData


EXAMPLES_DIR = Path(__file__).resolve().parent
WATCHLIST_PATH = EXAMPLES_DIR / "watchlist.csv"
SETTINGS_PATH = EXAMPLES_DIR / "settings.csv"
CHINA_TZ = ZoneInfo("Asia/Shanghai")
SINA_PREFIX = {
    Exchange.SSE: "sh",
    Exchange.SZSE: "sz",
}
SINA_REFERER = "https://finance.sina.com.cn"
SINA_QUOTE_RE = re.compile(r'hq_str_(\w+)="([^"]*)"')
MORNING_START = timedelta(hours=9, minutes=30)
MORNING_END = timedelta(hours=11, minutes=30)
AFTERNOON_START = timedelta(hours=13)
AFTERNOON_END = timedelta(hours=15)


class SinaGateway(BaseGateway):
    """Poll Sina once per interval and push TickData for subscribed ETFs."""

    default_name: str = "SINA"
    default_setting: dict[str, str | int | float | bool] = {}
    exchanges: list[Exchange] = [Exchange.SSE, Exchange.SZSE]

    def __init__(self, event_engine: EventEngine, gateway_name: str) -> None:
        """Store the engine and the empty subscription set."""
        super().__init__(event_engine, gateway_name)
        self.poll_seconds: int = 300
        self.catalog: dict[str, tuple[str, Exchange, str]] = {}
        self.subscribed: set[str] = set()
        self._lock: threading.Lock = threading.Lock()
        self._stop: threading.Event = threading.Event()
        self._thread: threading.Thread | None = None

    def connect(self, setting: dict) -> None:
        """Load ETF contracts and start the quote thread. Returns immediately."""
        if not self.load():
            return
        override = setting.get("poll_seconds") if isinstance(setting, dict) else None
        if isinstance(override, int) and not isinstance(override, bool) and override > 0:
            self.poll_seconds = override
        self._stop.clear()
        self._thread = threading.Thread(target=self._run, name="sina-gateway", daemon=False)
        self._thread.start()

    def load(self) -> bool:
        """Read the watchlist and settings, then push one contract per ETF."""
        poll_seconds = self._read_poll_seconds()
        catalog = self._read_catalog()
        if poll_seconds is None or catalog is None:
            return False
        self.poll_seconds = poll_seconds
        self.catalog = catalog
        for vt_symbol, (symbol, exchange, _sina_symbol) in catalog.items():
            self.on_contract(
                ContractData(
                    symbol=symbol,
                    exchange=exchange,
                    name=vt_symbol,
                    product=Product.ETF,
                    size=1,
                    pricetick=0.001,
                    gateway_name=self.gateway_name,
                )
            )
        return True

    def subscribe(self, req: SubscribeRequest) -> None:
        """Remember one local code. Outside the session, push its last price now."""
        with self._lock:
            if not self.catalog:
                self.write_log("请先连接 SINA，再订阅行情")
                return
            if req.vt_symbol not in self.catalog:
                self.write_log(f"未在盯盘名单中: {req.vt_symbol}")
                return
            self.subscribed.add(req.vt_symbol)
        if not in_continuous_auction():
            self.publish_once([req.vt_symbol])

    def publish_once(self, only: list[str] | None = None) -> None:
        """Fetch subscribed ETFs in one request and push a new TickData for each."""
        with self._lock:
            chosen = [
                (vt_symbol, self.catalog[vt_symbol])
                for vt_symbol in self.subscribed
                if vt_symbol in self.catalog and (only is None or vt_symbol in only)
            ]
        if not chosen:
            return

        sina_symbols = [item[1][2] for item in chosen]
        payloads = self._fetch_payloads(sina_symbols)
        for vt_symbol, (symbol, exchange, sina_symbol) in chosen:
            payload = payloads.get(sina_symbol)
            if payload is None:
                self.write_log(f"{sina_symbol} 新浪报价缺失")
                continue
            tick = self._tick_from_payload(symbol, exchange, sina_symbol, payload)
            if tick is not None:
                self.on_tick(tick)

    def send_order(self, req: OrderRequest) -> str:
        """This gateway does not trade."""
        self.write_log("本网关不交易")
        return ""

    def cancel_order(self, req: CancelRequest) -> None:
        """This gateway does not trade."""
        self.write_log("本网关不交易")

    def query_account(self) -> None:
        """This gateway has no trading account."""
        return

    def query_position(self) -> None:
        """This gateway has no positions."""
        return

    def close(self) -> None:
        """Stop the quote thread and wait until it exits."""
        self._stop.set()
        self.wait()

    def wait(self) -> None:
        """Block until the quote thread exits on its own or after close."""
        if self._thread is not None and self._thread.is_alive():
            self._thread.join()

    def _run(self) -> None:
        """Poll during the continuous auction. Outside it, push one snapshot."""
        self._stop.wait(0.5)
        while not self._stop.is_set():
            now = datetime.now(CHINA_TZ)
            clock = _minutes_of(now)
            if now.weekday() >= 5 or clock < MORNING_START or clock >= AFTERNOON_END:
                self.publish_once()
                self.write_log("非连续竞价，已推送最近成交价")
                return
            if not _in_session(now):
                self.publish_once()
                wake = _session_wake(now)
                if wake is None or self._stop.is_set():
                    return
                self.write_log(f"午休，休眠到 {wake:%H:%M}")
                self._stop.wait((wake - now).total_seconds())
                continue
            self.publish_once()
            self._stop.wait(self.poll_seconds)

    def _read_poll_seconds(self) -> int | None:
        """Read the shared poll interval. Log the reason on failure."""
        if not SETTINGS_PATH.exists():
            self.write_log(f"找不到轮询配置: {SETTINGS_PATH}")
            return None
        try:
            with SETTINGS_PATH.open(encoding="utf-8", newline="") as handle:
                reader = csv.DictReader(handle)
                fieldnames = tuple(reader.fieldnames or ())
                rows = list(reader)
        except OSError as exc:
            self.write_log(f"读取轮询配置失败: {SETTINGS_PATH}: {exc}")
            return None
        if fieldnames != ("poll_seconds",) or len(rows) != 1:
            self.write_log(f"轮询配置必须是表头 poll_seconds 加一行正整数: {SETTINGS_PATH}")
            return None
        try:
            poll_seconds = int((rows[0].get("poll_seconds") or "").strip())
        except ValueError:
            self.write_log(f"轮询秒数无法解析: {SETTINGS_PATH}")
            return None
        if poll_seconds <= 0:
            self.write_log(f"轮询秒数必须是正整数: {SETTINGS_PATH}")
            return None
        return poll_seconds

    def _read_catalog(self) -> dict[str, tuple[str, Exchange, str]] | None:
        """Read symbol and exchange. Threshold columns are ignored."""
        if not WATCHLIST_PATH.exists():
            self.write_log(f"找不到盯盘文件: {WATCHLIST_PATH}")
            return None
        try:
            with WATCHLIST_PATH.open(encoding="utf-8", newline="") as handle:
                reader = csv.DictReader(handle)
                fieldnames = tuple(reader.fieldnames or ())
                rows = list(reader)
        except OSError as exc:
            self.write_log(f"读取盯盘文件失败: {WATCHLIST_PATH}: {exc}")
            return None
        expected = ("symbol", "exchange", "take_profit", "stop_loss")
        if fieldnames != expected or not rows:
            self.write_log(f"盯盘文件表头或数据行无效: {WATCHLIST_PATH}")
            return None

        catalog: dict[str, tuple[str, Exchange, str]] = {}
        for line_no, row in enumerate(rows, start=2):
            symbol = (row.get("symbol") or "").strip()
            exchange_name = (row.get("exchange") or "").strip().upper()
            if not symbol or exchange_name not in Exchange.__members__:
                self.write_log(f"{WATCHLIST_PATH}:{line_no} 代码或交易所无效")
                return None
            exchange = Exchange[exchange_name]
            prefix = SINA_PREFIX.get(exchange)
            if prefix is None:
                self.write_log(f"{WATCHLIST_PATH}:{line_no} 交易所只接受 SSE 或 SZSE")
                return None
            vt_symbol = f"{symbol}.{exchange.value}"
            if vt_symbol in catalog:
                self.write_log(f"{WATCHLIST_PATH}:{line_no} 重复的标的 {vt_symbol}")
                return None
            catalog[vt_symbol] = (symbol, exchange, f"{prefix}{symbol}")
        return catalog

    def _fetch_payloads(self, sina_symbols: list[str]) -> dict[str, str]:
        """Return raw Sina quote bodies keyed by sina symbol."""
        if not sina_symbols:
            return {}
        request = urllib.request.Request(
            "https://hq.sinajs.cn/list=" + ",".join(sina_symbols),
            headers={"Referer": SINA_REFERER},
        )
        try:
            with urllib.request.urlopen(request, timeout=10) as response:
                text = response.read().decode("gbk", errors="replace")
        except (urllib.error.URLError, TimeoutError) as exc:
            self.write_log(f"获取新浪最新价失败: {exc}")
            return {}
        return {symbol: payload for symbol, payload in SINA_QUOTE_RE.findall(text)}

    def _tick_from_payload(
        self,
        symbol: str,
        exchange: Exchange,
        sina_symbol: str,
        payload: str,
    ) -> TickData | None:
        """Build one tick. Skip a symbol when its last price is missing or zero."""
        fields = payload.split(",")
        last_price = _field_float(fields, 3)
        if last_price is None or last_price <= 0:
            self.write_log(f"{sina_symbol} 新浪最新价无效")
            return None
        tick = TickData(
            symbol=symbol,
            exchange=exchange,
            datetime=_quote_datetime(fields),
            name=fields[0] if fields else symbol,
            volume=_field_float(fields, 8) or 0,
            turnover=_field_float(fields, 9) or 0,
            last_price=last_price,
            open_price=_field_float(fields, 1) or 0,
            high_price=_field_float(fields, 4) or 0,
            low_price=_field_float(fields, 5) or 0,
            pre_close=_field_float(fields, 2) or 0,
            bid_price_1=_field_float(fields, 11) or _field_float(fields, 6) or 0,
            ask_price_1=_field_float(fields, 23) or _field_float(fields, 7) or 0,
            bid_volume_1=_field_float(fields, 10) or 0,
            ask_volume_1=_field_float(fields, 22) or 0,
            gateway_name=self.gateway_name,
        )
        tick.extra = {"quote_time_ok": _quote_time_ok(fields)}
        return tick


def _field_float(fields: list[str], index: int) -> float | None:
    """Parse one Sina field. Return None when it is absent or not a number."""
    if index >= len(fields) or not fields[index].strip():
        return None
    try:
        return float(fields[index])
    except ValueError:
        return None


def _quote_time_ok(fields: list[str]) -> bool:
    """True only when Sina included a parseable quote date and time."""
    if len(fields) <= 31 or not fields[30].strip() or not fields[31].strip():
        return False
    try:
        datetime.strptime(
            f"{fields[30].strip()} {fields[31].strip()}",
            "%Y-%m-%d %H:%M:%S",
        )
    except ValueError:
        return False
    return True


def _quote_datetime(fields: list[str]) -> datetime:
    """Use the quote date and time when Sina provides them."""
    if _quote_time_ok(fields):
        moment = datetime.strptime(
            f"{fields[30].strip()} {fields[31].strip()}",
            "%Y-%m-%d %H:%M:%S",
        )
        return moment.replace(tzinfo=CHINA_TZ)
    return datetime.now(CHINA_TZ)


def _minutes_of(moment: datetime) -> timedelta:
    """Time of day as a timedelta, ignoring the date."""
    return timedelta(
        hours=moment.hour,
        minutes=moment.minute,
        seconds=moment.second,
        microseconds=moment.microsecond,
    )


def _session_wake(now: datetime) -> datetime | None:
    """Return the next session open, or None when watching should stop."""
    if now.weekday() >= 5:
        return None
    clock = _minutes_of(now)
    if clock < MORNING_START:
        return now.replace(hour=9, minute=30, second=0, microsecond=0)
    if MORNING_END <= clock < AFTERNOON_START:
        return now.replace(hour=13, minute=0, second=0, microsecond=0)
    if clock >= AFTERNOON_END:
        return None
    return now


def in_continuous_auction(moment: datetime | None = None) -> bool:
    """True during the weekday morning or afternoon continuous auction."""
    if moment is None:
        moment = datetime.now(CHINA_TZ)
    return _in_session(moment)


def _in_session(now: datetime) -> bool:
    """True during weekday continuous auction."""
    if now.weekday() >= 5:
        return False
    clock = _minutes_of(now)
    morning = MORNING_START <= clock < MORNING_END
    afternoon = AFTERNOON_START <= clock < AFTERNOON_END
    return morning or afternoon
