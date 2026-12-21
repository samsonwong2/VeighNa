"""Candidate pool, focus list, session calendar, and batch fig13 rails."""

from __future__ import annotations

import csv
import json
import os
import subprocess
import sys
from dataclasses import dataclass
from datetime import date, datetime
from pathlib import Path

EXAMPLES_DIR = Path(__file__).resolve().parent
INSTRUMENTS_PATH = Path("/home/huangtuo/data/qlib_data/all_fund_data/instruments/all.txt")
CALENDAR_PATH = Path("/home/huangtuo/data/qlib_data/cn_data/calendars/day_future.txt")
PLOTLY_ROOT = Path("/home/huangtuo/temp/plotly_outputs")
FOCUS_PATH = EXAMPLES_DIR / "etf_pool_focus.csv"
RULES_PATH = EXAMPLES_DIR / "etf_pool_rules.csv"
SETTINGS_PATH = EXAMPLES_DIR / "etf_pool_settings.csv"
RAILS_DIR = EXAMPLES_DIR / ".etf_pool_rails"
RESEARCH_PYTHON = Path("/home/huangtuo/miniconda3/bin/python")
COMPUTE_SCRIPT = EXAMPLES_DIR / "fig13_compute.py"
MODEL = "fig13-preopen-p75-p95"

SH_PREFIXES = ("51", "52", "53", "55", "56", "58")
SZ_PREFIXES = ("15",)

# Confirmed same-day round-trip names from the research T+0 set.
T0_CODES = frozenset(
    {
        "SH511010",
        "SH511030",
        "SH511090",
        "SH511260",
        "SZ159600",
        "SH518880",
        "SH513050",
        "SH513080",
        "SH513090",
        "SH513100",
        "SH513190",
        "SH513290",
        "SH513310",
        "SH513350",
        "SH513360",
        "SH513400",
        "SH513520",
        "SH513650",
        "SH513730",
        "SH513850",
        "SH513970",
        "SH520600",
        "SH520830",
        "SH520870",
        "SH520990",
        "SZ159312",
        "SZ159502",
        "SZ159509",
        "SZ159529",
        "SZ159561",
        "SZ159892",
        "SZ159980",
        "SZ159981",
        "SZ159985",
    }
)


@dataclass(frozen=True)
class Instrument:
    """One listed Shanghai or Shenzhen ETF."""

    code: str
    symbol: str
    exchange: str
    listed: str
    last_bar: str

    @property
    def vt_symbol(self) -> str:
        suffix = "SSE" if self.exchange == "SH" else "SZSE"
        return f"{self.symbol}.{suffix}"

    @property
    def t0(self) -> bool:
        return self.code in T0_CODES


@dataclass(frozen=True)
class PoolRule:
    """One optional scan rule. Missing fields skip only this rule."""

    vt_symbol: str
    kind: str
    value: float


def load_calendar(path: Path = CALENDAR_PATH) -> list[date] | None:
    """Read the pre-published session calendar, including future sessions."""
    if not path.is_file():
        print(f"找不到预发布交易日历: {path}", file=sys.stderr)
        return None
    days: list[date] = []
    try:
        lines = path.read_text(encoding="utf-8").splitlines()
    except OSError as exc:
        print(f"读取预发布交易日历失败: {path}: {exc}", file=sys.stderr)
        return None
    for line in lines:
        text = line.strip()
        if not text:
            continue
        try:
            days.append(datetime.strptime(text, "%Y-%m-%d").date())
        except ValueError:
            print(f"预发布交易日历日期无效: {text}", file=sys.stderr)
            return None
    return days or None


def previous_session(days: list[date], session: date) -> date | None:
    """Return the session immediately before session."""
    earlier = [day for day in days if day < session]
    return earlier[-1] if earlier else None


def session_pair(session: date, calendar: list[date] | None = None) -> tuple[date, date] | None:
    """Return (as_of, valid_on) when session is a published trading day."""
    days = calendar if calendar is not None else load_calendar()
    if days is None:
        return None
    if session not in days:
        print(f"{session.isoformat()} 不在预发布交易日历里，暂停分层盯盘", file=sys.stderr)
        return None
    as_of = previous_session(days, session)
    if as_of is None:
        print(f"{session.isoformat()} 没有上一交易日，暂停分层盯盘", file=sys.stderr)
        return None
    return as_of, session


def _is_etf(code: str) -> bool:
    if code.startswith("SH") and code[2:4] in SH_PREFIXES:
        return True
    if code.startswith("SZ") and code[2:4] in SZ_PREFIXES:
        return True
    return False


def load_instruments(path: Path = INSTRUMENTS_PATH, as_of: date | None = None) -> list[Instrument]:
    """Load active Shanghai and Shenzhen ETFs from the local fund list."""
    if not path.is_file():
        print(f"找不到基金清单: {path}", file=sys.stderr)
        return []
    rows: list[Instrument] = []
    latest = ""
    parsed: list[tuple[str, str, str]] = []
    for line in path.read_text(encoding="utf-8").splitlines():
        parts = line.split("\t")
        if len(parts) < 3:
            continue
        code, listed, last_bar = parts[0].strip(), parts[1].strip(), parts[2].strip()
        if not _is_etf(code):
            continue
        parsed.append((code, listed, last_bar))
        if last_bar > latest:
            latest = last_bar
    cutoff = as_of.isoformat() if as_of is not None else latest
    for code, listed, last_bar in parsed:
        if last_bar < cutoff:
            continue
        exchange = code[:2]
        symbol = code[2:]
        rows.append(Instrument(code, symbol, exchange, listed, last_bar))
    rows.sort(key=lambda item: item.code)
    return rows


def load_focus(path: Path = FOCUS_PATH) -> list[str]:
    """Read the focus vt_symbols. Holdings and this list always stay on the fast path."""
    if not path.is_file():
        return []
    symbols: list[str] = []
    with path.open(encoding="utf-8", newline="") as handle:
        reader = csv.DictReader(handle)
        for row in reader:
            symbol = (row.get("symbol") or "").strip()
            exchange = (row.get("exchange") or "").strip().upper()
            if not symbol or exchange not in {"SSE", "SZSE"}:
                continue
            vt = f"{symbol}.{exchange}"
            if vt not in symbols:
                symbols.append(vt)
    return symbols


def load_rules(path: Path = RULES_PATH) -> list[PoolRule]:
    """Read optional scan rules. A bad row is skipped."""
    if not path.is_file():
        return []
    rules: list[PoolRule] = []
    with path.open(encoding="utf-8", newline="") as handle:
        reader = csv.DictReader(handle)
        for row in reader:
            symbol = (row.get("symbol") or "").strip()
            exchange = (row.get("exchange") or "").strip().upper()
            kind = (row.get("kind") or "").strip()
            raw = (row.get("value") or "").strip()
            if not symbol or exchange not in {"SSE", "SZSE"} or kind not in {"pct", "price", "rail"}:
                continue
            try:
                value = float(raw)
            except ValueError:
                continue
            rules.append(PoolRule(f"{symbol}.{exchange}", kind, value))
    return rules


def load_settings(path: Path = SETTINGS_PATH) -> dict[str, int]:
    """Read pool cadence and batch limits."""
    defaults = {
        "pool_seconds": 60,
        "focus_seconds": 5,
        "batch_size": 80,
        "max_inflight": 2,
        "queue_soft_limit": 2000,
    }
    if not path.is_file():
        return defaults
    with path.open(encoding="utf-8", newline="") as handle:
        reader = csv.DictReader(handle)
        for row in reader:
            key = (row.get("key") or "").strip()
            raw = (row.get("value") or "").strip()
            if key not in defaults:
                continue
            try:
                number = int(raw)
            except ValueError:
                continue
            if number > 0:
                defaults[key] = number
    defaults["pool_seconds"] = min(300, max(60, defaults["pool_seconds"]))
    defaults["focus_seconds"] = min(5, max(3, defaults["focus_seconds"]))
    return defaults


def research_python() -> str:
    override = os.environ.get("FIG13_PYTHON", "").strip()
    if override:
        return override
    if RESEARCH_PYTHON.is_file():
        return str(RESEARCH_PYTHON)
    return sys.executable


def listing_dir(as_of: date, root: Path = PLOTLY_ROOT) -> Path:
    return root / f"{as_of:%Y%m%d}_from_listing"


def listing_codes(as_of: date, root: Path = PLOTLY_ROOT) -> list[str]:
    """Return SH/SZ codes that have a regime page in the listing directory."""
    folder = listing_dir(as_of, root)
    if not folder.is_dir():
        print(f"找不到上市目录: {folder}", file=sys.stderr)
        return []
    codes: list[str] = []
    seen: set[str] = set()
    for path in sorted(folder.glob("regime_transition_*_adaptive.html")):
        parts = path.name.split("_")
        if len(parts) < 3 or parts[0] != "regime" or parts[1] != "transition":
            continue
        code = parts[2]
        if not _is_etf(code) or code in seen:
            continue
        seen.add(code)
        codes.append(code)
    return codes


def instruments_for_codes(codes: list[str], known: list[Instrument] | None = None) -> list[Instrument]:
    """Keep listing codes, filling any name missing from the local fund list."""
    by_code = {item.code: item for item in (known or [])}
    rows: list[Instrument] = []
    for code in codes:
        item = by_code.get(code)
        if item is None:
            item = Instrument(code, code[2:], code[:2], "", "")
        rows.append(item)
    return rows


def freeze_pool_rails(
    session: date,
    *,
    calendar: list[date] | None = None,
    root: Path = PLOTLY_ROOT,
    rails_dir: Path = RAILS_DIR,
) -> dict[str, dict] | None:
    """Freeze next-session rails for every listing page of the prior session."""
    pair = session_pair(session, calendar)
    if pair is None:
        return None
    as_of, valid_on = pair
    rails_dir.mkdir(parents=True, exist_ok=True)
    snapshot_path = rails_dir / f"{valid_on.isoformat()}.json"
    if snapshot_path.is_file():
        try:
            saved = json.loads(snapshot_path.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError):
            saved = None
        if (
            isinstance(saved, dict)
            and saved.get("valid_on") == valid_on.isoformat()
            and saved.get("as_of") == as_of.isoformat()
            and isinstance(saved.get("rails"), dict)
        ):
            return saved["rails"]
    folder = listing_dir(as_of, root)
    if not folder.is_dir():
        print(f"找不到上市目录: {folder}", file=sys.stderr)
        return None
    env = os.environ.copy()
    env["PYTHONPATH"] = "/home/huangtuo/etf-daily/src"
    try:
        completed = subprocess.run(
            [research_python(), str(COMPUTE_SCRIPT), "--dir", str(folder)],
            check=False,
            capture_output=True,
            text=True,
            env=env,
            timeout=300,
        )
    except (OSError, subprocess.TimeoutExpired) as exc:
        print(f"批量计算图13轨道失败: {exc}", file=sys.stderr)
        return None
    if completed.returncode != 0:
        print(f"批量计算图13轨道失败: {(completed.stderr or completed.stdout).strip()}", file=sys.stderr)
        return None
    try:
        payload = json.loads(completed.stdout)
    except json.JSONDecodeError:
        print("批量图13轨道输出不是 JSON", file=sys.stderr)
        return None
    rails: dict[str, dict] = {}
    for row in payload.get("rails") or []:
        if not isinstance(row, dict) or row.get("as_of") != as_of.isoformat():
            continue
        code = str(row.get("code") or "")
        if not code:
            continue
        rails[code] = {
            "as_of": as_of.isoformat(),
            "valid_on": valid_on.isoformat(),
            "prev_close": float(row["prev_close"]),
            "path": float(row["path"]),
            "lower": float(row["lower"]),
            "upper": float(row["upper"]),
            "model": MODEL,
            "source": str(row.get("source") or ""),
            "code": code,
        }
    snapshot_path.write_text(
        json.dumps(
            {"as_of": as_of.isoformat(), "valid_on": valid_on.isoformat(), "rails": rails},
            ensure_ascii=False,
            indent=2,
        ),
        encoding="utf-8",
    )
    return rails


def code_from_vt(vt_symbol: str) -> str:
    symbol, exchange = vt_symbol.split(".", 1)
    prefix = "SH" if exchange == "SSE" else "SZ"
    return f"{prefix}{symbol}"
