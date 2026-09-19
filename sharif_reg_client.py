#!/usr/bin/env python3
"""
Sharif Course Registration Client - v4 (persistent, clean first shot)
=====================================================================

Fixes over v2/v3:

  1. CLEAN FIRST SHOT
     v2's pre-warm was an *authenticated* GET on the same client (the
     Authorization header lives on the client, so every request carried it).
     The server's tarpit window is per-student, not per-endpoint, so that GET
     started the 1 s clock and the very first POST landed inside it -> the
     first course always came back REPEATED_REQUEST.
     Now there are exactly two kinds of pre-T0 traffic:
       * auth_probe()   - ONE authenticated GET, fired only if we are at least
                          AUTH_PROBE_MIN_LEAD_S from T0 (default 15 s), used to
                          validate the token. It registers itself in the pacing
                          gate like any other authenticated send.
       * prewarm()      - the socket/TLS/HTTP-2 warm-up, sent with the
                          Authorization header STRIPPED off the request. It
                          cannot touch the per-student window, so it is safe at
                          T0-9 s, on a retry, or on a late start.
     Net effect: the first POST is the first authenticated request in well over
     a second, and it arrives with a hot HTTP/2 connection.

  2. PERSISTENT UNTIL SATISFIED
     _run_queue() now round-robins every course that is not yet registered and
     keeps going until all of them succeed, the run deadline expires, the quota
     guard trips, or a course comes back with a genuinely terminal verdict
     (overlap / unit limit / prerequisite / not allowed / already passed -
     retrying those can never change the answer, it only burns quota).
     CAPACITY_EXCEEDED, REPEATED_REQUEST, REGISTRATION_TIME_LIMIT, 429/5xx and
     transport errors are all retried indefinitely inside the deadline.
     Set max_run_s (or --max-run) to 0 for no time limit at all.

  3. PACE: FAST START, ONE-WAY RATCHET
     Send-to-send starts at BASE_PACE_S = 1.055 s, i.e. 5 ms above the 1.050 s
     server window. Because the script now retries, a pace that is too tight
     would livelock: every rejected request also restarts the server's window.
     So the pace has a one-way ratchet - proof that we were too fast (a
     REPEATED_REQUEST or a 429) raises it by PACE_FLOOR_STEP_S and it never
     drifts back down. It starts as fast as physically possible and only ever
     slows down when the server has literally told us to.

Inherited from v2:
  * server-`Date` edge-bounded clock sync, NTP cross-check, monotonic release
  * quota guard on remainingActions, single-instance lockfile, JSONL attempt log

Usage:
    python sharif_reg_client_v4.py                 # normal run
    python sharif_reg_client_v4.py --sync          # only measure clock skew
    python sharif_reg_client_v4.py --dry-run       # full rehearsal, no POSTs
    python sharif_reg_client_v4.py --force         # allow late start / big skew
    python sharif_reg_client_v4.py --max-run 0     # retry until it is done
    python sharif_reg_client_v4.py --pace 1.15     # override send-to-send pace
"""

from __future__ import annotations

import argparse
import json
import os
import signal
import socket
import struct
import sys
import threading
import time
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from email.utils import parsedate_to_datetime
from pathlib import Path
from types import FrameType
from typing import Any, Callable, Final, Optional

try:
    import httpx
except ImportError:  # pragma: no cover
    sys.exit('Missing dependency. Run: python -m pip install "httpx[http2]" rich')

try:
    from zoneinfo import ZoneInfo
except ImportError:  # pragma: no cover
    ZoneInfo = None  # type: ignore[assignment]

# Rich is optional on purpose: a missing pretty-printer must never cost you a term.
try:
    from rich.align import Align
    from rich.console import Console, Group, RenderableType
    from rich.live import Live
    from rich.panel import Panel
    from rich.prompt import Confirm, IntPrompt, Prompt
    from rich.table import Table
    from rich.text import Text

    RICH: Final[bool] = True
    console: Any = Console(highlight=False)
except ImportError:  # pragma: no cover
    RICH = False
    console = None

# --------------------------------------------------------------------------- #
# Constants
# --------------------------------------------------------------------------- #

API_URL: Final[str] = "https://my.edu.sharif.edu/api/reg"
WARMUP_URL: Final[str] = "https://my.edu.sharif.edu/courses/offered"
SYNC_URL: Final[str] = "https://my.edu.sharif.edu/"
ORIGIN: Final[str] = "https://my.edu.sharif.edu"

USER_AGENT: Final[str] = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36"
)

TIME_FORMATS: Final[tuple[str, ...]] = (
    "%Y-%m-%d %H:%M:%S.%f",
    "%Y-%m-%d %H:%M:%S",
    "%Y-%m-%dT%H:%M:%S.%f",
    "%Y-%m-%dT%H:%M:%S",
    "%Y-%m-%dT%H:%M:%S.%f%z",
    "%Y-%m-%dT%H:%M:%S%z",
)

# ---- timeline (seconds before T0) ----
SYNC_START_LEAD_S: Final[float] = 70.0   # begin clock sync
SYNC_END_LEAD_S: Final[float] = 12.0     # sync must be finished by here
AUTH_PROBE_MIN_LEAD_S: Final[float] = 15.0  # only token-check this far from T0
PREWARM_LEAD_S: Final[float] = 9.0       # ANONYMOUS socket warm-up
PREWARM_RETRY_LEAD_S: Final[float] = 6.0 # second chance if warm-up failed
TIGHT_LOOP_LEAD_S: Final[float] = 2.0    # stop wall-clock sleeping, go monotonic
RENDER_STOP_LEAD_S: Final[float] = 1.0   # stop drawing, pure spin from here

# ---- tarpit pacing ----
SERVER_WINDOW_S: Final[float] = 1.08    # documented server-side window
BASE_PACE_S: Final[float] = 1.08        # send-to-send start: 5 ms above the window
MAX_PACE_S: Final[float] = 1.400         # ratchet ceiling
PACE_FLOOR_STEP_S: Final[float] = 0.025  # one-way step, applied only on proof of throttle

# ---- clock sync ----
SYNC_SAMPLES: Final[int] = 28
SYNC_SPACING_S: Final[float] = 0.400
SYNC_GOOD_UNCERTAINTY_S: Final[float] = 0.120
MAX_SANE_SKEW_S: Final[float] = 300.0
MAX_SAFETY_GUARD_S: Final[float] = 0.150
NTP_HOSTS: Final[tuple[str, ...]] = ("pool.ntp.org", "time.google.com", "time.cloudflare.com")

# ---- run limits ----
DEFAULT_MAX_RUN_S: Final[float] = 900.0  # 15 min of retrying; 0 = no limit
MAX_ATTEMPTS_PER_COURSE: Final[int] = 400
CAPACITY_RETRIES_DEFAULT: Final[int] = 0  # 0 = keep retrying a full section forever
MAX_UNKNOWN_RETRIES: Final[int] = 25
QUOTA_FLOOR_DEFAULT: Final[int] = 1
CONFIG_DEFAULT: Final[str] = "config.json"
LOCK_DEFAULT: Final[str] = ".sharif_reg.lock"


class ResultCode:
    OK = "OK"
    SUCCESS = "SUCCESS"
    REPEATED_REQUEST = "REPEATED_REQUEST"
    TIME_LIMIT = "REGISTRATION_TIME_LIMIT"
    CAPACITY_EXCEEDED = "CAPACITY_EXCEEDED"
    CLASS_OVERLAP = "CLASS_OVERLAP"
    RATE_LIMITED = "HTTP_429"
    TRANSPORT = "TRANSPORT_ERROR"


SUCCESS_CODES: Final[frozenset[str]] = frozenset({ResultCode.OK, ResultCode.SUCCESS, "DONE", "ADDED"})

# Retried forever (within the run deadline): the request never really landed.
THROTTLE_CODES: Final[frozenset[str]] = frozenset(
    {ResultCode.REPEATED_REQUEST, ResultCode.RATE_LIMITED, ResultCode.TRANSPORT}
)

# Hopeless for this run; retrying only burns quota.
TERMINAL_CODES: Final[frozenset[str]] = frozenset(
    {
        ResultCode.CLASS_OVERLAP,
        "UNIT_LIMIT_EXCEEDED",
        "PREREQUISITE_NOT_MET",
        "NOT_ALLOWED",
        "ALREADY_PASSED",
    }
)

# Phrases that mean "you already have it" rather than "you were too fast".
ALREADY_HINTS: Final[tuple[str, ...]] = (
    "already registered",
    "already added",
    "already have",
    "duplicate course",
    "قبلا",
    "قبلاً",
    "اخذ شده",
)


class RowState:
    PENDING = "Pending"
    POLLING = "Polling"
    SUCCESS = "Success"
    FAILED = "Failed"
    SKIPPED = "Skipped"


class AbortRun(Exception):
    """Unwind the run loop cleanly (quota guard, auth failure)."""


# --------------------------------------------------------------------------- #
# Config
# --------------------------------------------------------------------------- #


@dataclass
class CourseSpec:
    course_id: str
    units: int

    @classmethod
    def from_raw(cls, raw: Any, index: int) -> "CourseSpec":
        if not isinstance(raw, dict):
            raise ValueError(f"courses[{index}] must be an object")
        try:
            course_id = str(raw["course_id"]).strip()
            units = int(raw["units"])
        except KeyError as exc:
            raise ValueError(f"courses[{index}] is missing key {exc.args[0]!r}") from exc
        except (TypeError, ValueError) as exc:
            raise ValueError(f"courses[{index}] has an invalid 'units' value") from exc
        if not course_id:
            raise ValueError(f"courses[{index}].course_id is empty")
        return cls(course_id=course_id, units=units)


@dataclass
class AppConfig:
    auth_token: str
    target_time: datetime
    network_offset_ms: int
    courses: list[CourseSpec] = field(default_factory=list)
    timezone_name: Optional[str] = None
    pace_s: float = BASE_PACE_S
    time_sync: str = "auto"          # auto | server | ntp | off
    retry_capacity: bool = True      # re-try a full section a few times
    capacity_retries: int = CAPACITY_RETRIES_DEFAULT
    max_run_s: float = DEFAULT_MAX_RUN_S
    quota_floor: int = QUOTA_FLOOR_DEFAULT

    @property
    def target_epoch(self) -> float:
        return self.target_time.timestamp()

    @classmethod
    def load(cls, path: Path) -> "AppConfig":
        try:
            raw = json.loads(path.read_text(encoding="utf-8"))
        except json.JSONDecodeError as exc:
            raise ValueError(f"{path} is not valid JSON: {exc}") from exc
        if not isinstance(raw, dict):
            raise ValueError(f"{path} must contain a JSON object")

        required = ("auth_token", "target_time", "network_offset_ms", "courses")
        missing = [key for key in required if key not in raw]
        if missing:
            raise ValueError(f"{path} is missing required field(s): {', '.join(missing)}")

        token = str(raw["auth_token"]).strip()
        if not token:
            raise ValueError("auth_token is empty")
        if token.lower().startswith("bearer "):
            token = token[7:].strip()

        courses_raw = raw["courses"]
        if not isinstance(courses_raw, list) or not courses_raw:
            raise ValueError("courses must be a non-empty array")

        try:
            offset = int(raw["network_offset_ms"])
        except (TypeError, ValueError) as exc:
            raise ValueError("network_offset_ms must be an integer (milliseconds)") from exc

        tz_name = raw.get("timezone")
        tz_name = str(tz_name).strip() if tz_name else None

        sync = str(raw.get("time_sync", "auto")).strip().lower()
        if sync not in {"auto", "server", "ntp", "off"}:
            raise ValueError("time_sync must be one of: auto, server, ntp, off")

        try:
            pace = float(raw.get("pace_s", BASE_PACE_S))
        except (TypeError, ValueError) as exc:
            raise ValueError("pace_s must be a number (seconds)") from exc
        if pace < SERVER_WINDOW_S:
            pace = SERVER_WINDOW_S + 0.005

        return cls(
            auth_token=token,
            target_time=parse_target_time(str(raw["target_time"]), tz_name),
            network_offset_ms=offset,
            courses=[CourseSpec.from_raw(item, i) for i, item in enumerate(courses_raw)],
            timezone_name=tz_name,
            pace_s=pace,
            time_sync=sync,
            retry_capacity=bool(raw.get("retry_capacity", True)),
            capacity_retries=int(raw.get("capacity_retries", CAPACITY_RETRIES_DEFAULT)),
            max_run_s=float(raw.get("max_run_s", DEFAULT_MAX_RUN_S)),
            quota_floor=int(raw.get("quota_floor", QUOTA_FLOOR_DEFAULT)),
        )

    def save(self, path: Path) -> None:
        payload = {
            "auth_token": self.auth_token,
            "target_time": self.target_time.strftime("%Y-%m-%d %H:%M:%S.%f")[:-3],
            "network_offset_ms": self.network_offset_ms,
            "timezone": self.timezone_name or local_tz_name(),
            "time_sync": self.time_sync,
            "pace_s": self.pace_s,
            "retry_capacity": self.retry_capacity,
            "capacity_retries": self.capacity_retries,
            "max_run_s": self.max_run_s,
            "quota_floor": self.quota_floor,
            "courses": [{"course_id": c.course_id, "units": c.units} for c in self.courses],
        }
        path.write_text(json.dumps(payload, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")


def local_tz_name() -> str:
    try:
        return datetime.now().astimezone().tzname() or "local"
    except Exception:
        return "local"


def parse_target_time(value: str, tz_name: Optional[str] = None) -> datetime:
    text = value.strip().replace("Z", "+0000")
    for fmt in TIME_FORMATS:
        try:
            parsed = datetime.strptime(text, fmt)
        except ValueError:
            continue
        if parsed.tzinfo is not None:
            return parsed
        if tz_name:
            if ZoneInfo is None:
                raise ValueError("timezone configured but zoneinfo is unavailable on this Python")
            try:
                return parsed.replace(tzinfo=ZoneInfo(tz_name))
            except Exception as exc:
                raise ValueError(f"unknown timezone {tz_name!r}: {exc}") from exc
        # No timezone anywhere: pin to the machine's current local offset explicitly
        # so .timestamp() can never be reinterpreted later in the run.
        return parsed.replace(tzinfo=datetime.now().astimezone().tzinfo)
    raise ValueError(f"target_time {value!r} must look like '2026-09-17 09:00:00.000'")


# --------------------------------------------------------------------------- #
# Clock synchronisation
# --------------------------------------------------------------------------- #


@dataclass
class ClockEstimate:
    """offset_s = server_clock - local_clock (add it to time.time())."""

    offset_s: float
    uncertainty_s: float
    source: str
    samples: int

    def describe(self) -> str:
        return (
            f"{self.offset_s * 1000:+.0f} ms +/- {self.uncertainty_s * 1000:.0f} ms "
            f"({self.source}, n={self.samples})"
        )


def _ntp_ts(data: bytes, offset: int) -> float:
    seconds, fraction = struct.unpack("!II", data[offset : offset + 8])
    return seconds + fraction / 2**32


def ntp_offset(
    hosts: tuple[str, ...] = NTP_HOSTS,
    timeout: float = 1.2,
    budget_s: float = 6.0,
) -> Optional[ClockEstimate]:
    """
    Bounded NTP. Runs in a daemon thread and is abandoned if it overruns the
    budget: DNS resolution ignores socket timeouts and must never be allowed to
    eat into the countdown.
    """
    box: dict[str, Optional[ClockEstimate]] = {"result": None}
    worker = threading.Thread(target=lambda: box.__setitem__("result", _ntp_offset_blocking(hosts, timeout)), daemon=True)
    worker.start()
    worker.join(max(0.5, budget_s))
    return box["result"]


def _ntp_offset_blocking(hosts: tuple[str, ...], timeout: float) -> Optional[ClockEstimate]:
    best: Optional[tuple[float, float, str]] = None
    NTP_DELTA = 2208988800.0
    packet = bytearray(48)
    packet[0] = 0x1B
    for host in hosts:
        for _ in range(2):
            try:
                with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sock:
                    sock.settimeout(timeout)
                    t1 = time.time()
                    sock.sendto(bytes(packet), (host, 123))
                    data, _ = sock.recvfrom(256)
                    t4 = time.time()
            except (OSError, socket.timeout):
                break
            if len(data) < 48:
                continue
            t2 = _ntp_ts(data, 32) - NTP_DELTA
            t3 = _ntp_ts(data, 40) - NTP_DELTA
            if t2 <= 0 or t3 <= 0:
                continue
            offset = ((t2 - t1) + (t3 - t4)) / 2.0
            delay = max((t4 - t1) - (t3 - t2), 0.0)
            if best is None or delay < best[1]:
                best = (offset, delay, host)
        if best is not None and best[1] < 0.050:
            break
    if best is None:
        return None
    return ClockEstimate(best[0], max(best[1] / 2.0, 0.005), f"NTP {best[2]}", 1)


def server_offset(
    url: str,
    samples: int,
    spacing_s: float,
    deadline_epoch: float,
    on_sample: Optional[Callable[[int, int, Optional[ClockEstimate]], None]] = None,
) -> Optional[ClockEstimate]:
    """
    Bound the server clock from `Date` headers.

    A response generated between local t1 and t2 carrying Date=S proves the
    server clock was in [S, S+1) at some point inside [t1, t2], i.e.
        offset >= S - t2   and   offset <= S + 1 - t1
    Intersecting many such windows (sampled across the second boundary) squeezes
    the offset down to tens of milliseconds even though Date has 1 s resolution.
    """
    lo, hi = -float("inf"), float("inf")
    best_mid: Optional[tuple[float, float]] = None
    taken = 0
    # Anonymous client: no auth header, so these probes never touch the
    # per-student request timestamp that drives REPEATED_REQUEST.
    with httpx.Client(
        http2=True,
        headers={"user-agent": USER_AGENT, "accept": "*/*", "cache-control": "no-cache"},
        timeout=httpx.Timeout(connect=4.0, read=6.0, write=4.0, pool=4.0),
        limits=httpx.Limits(max_connections=1, max_keepalive_connections=1, keepalive_expiry=90.0),
        follow_redirects=False,
        trust_env=False,
    ) as probe:
        for index in range(samples):
            if time.time() >= deadline_epoch:
                break
            t1 = time.time()
            try:
                response = probe.get(url)
            except httpx.HTTPError:
                time.sleep(spacing_s)
                continue
            t2 = time.time()
            raw_date = response.headers.get("date")
            if not raw_date:
                time.sleep(spacing_s)
                continue
            try:
                stamp = parsedate_to_datetime(raw_date)
            except (TypeError, ValueError):
                time.sleep(spacing_s)
                continue
            if stamp.tzinfo is None:
                stamp = stamp.replace(tzinfo=timezone.utc)
            server_second = stamp.timestamp()
            rtt = t2 - t1
            if rtt > 2.0:  # a stalled sample tells us nothing useful
                time.sleep(spacing_s)
                continue
            lo = max(lo, server_second - t2)
            hi = min(hi, server_second + 1.0 - t1)
            mid = server_second + 0.5 - (t1 + t2) / 2.0
            if best_mid is None or rtt < best_mid[1]:
                best_mid = (mid, rtt)
            taken += 1
            if on_sample is not None:
                current = None
                if lo <= hi:
                    current = ClockEstimate((lo + hi) / 2.0, (hi - lo) / 2.0, "server Date", taken)
                on_sample(index + 1, samples, current)
            # Jittered spacing so samples land all over the server's second.
            time.sleep(max(0.05, spacing_s * (0.75 + 0.5 * ((index % 5) / 4.0))))

    if taken == 0:
        return None
    if lo <= hi:
        return ClockEstimate((lo + hi) / 2.0, (hi - lo) / 2.0, "server Date", taken)
    # Inconsistent windows (clock stepped mid-sync): fall back to the fastest sample.
    assert best_mid is not None
    return ClockEstimate(best_mid[0], 0.5 + best_mid[1] / 2.0, "server Date (degraded)", taken)


# --------------------------------------------------------------------------- #
# Sleep helpers
# --------------------------------------------------------------------------- #


def sleep_until_epoch(
    epoch: float,
    *,
    on_tick: Optional[Callable[[float], None]] = None,
    tick_s: float = 0.05,
) -> None:
    while True:
        remaining = epoch - time.time()
        if remaining <= 0:
            return
        if on_tick is not None:
            on_tick(remaining)
        time.sleep(min(tick_s, remaining))


def spin_until_perf(deadline: float) -> None:
    """Monotonic release: coarse sleep, then fine sleep, then busy-wait."""
    while True:
        remaining = deadline - time.perf_counter()
        if remaining <= 0:
            return
        if remaining > 0.020:
            time.sleep(remaining - 0.015)
        elif remaining > 0.0015:
            time.sleep(0.0002)
        # final ~1.5 ms: pure spin, no syscall


# --------------------------------------------------------------------------- #
# UI
# --------------------------------------------------------------------------- #


@dataclass
class CourseRow:
    spec: CourseSpec
    state: str = RowState.PENDING
    rtt_ms: Optional[float] = None
    attempts: int = 0
    unknowns: int = 0
    result_code: str = "-"
    message: str = ""
    capacity_hits: int = 0

    @property
    def style(self) -> str:
        return {
            RowState.PENDING: "dim",
            RowState.POLLING: "yellow",
            RowState.SUCCESS: "bold green",
            RowState.FAILED: "red",
            RowState.SKIPPED: "dim",
        }[self.state]


@dataclass
class Dashboard:
    config: AppConfig
    rows: list[CourseRow]
    countdown_s: Optional[float] = None
    phase: str = "Starting"
    remaining_actions: Optional[int] = None
    footer: str = ""
    clock: Optional[ClockEstimate] = None
    pace_s: float = BASE_PACE_S
    fired_delta_ms: Optional[float] = None

    # ---- shared bits ----
    def _target_text(self) -> str:
        return self.config.target_time.strftime("%Y-%m-%d %H:%M:%S.%f")[:-3]

    def _clock_text(self) -> str:
        if self.countdown_s is None:
            return "--:--:--.---"
        if self.countdown_s <= 0:
            return "LIVE"
        total = max(self.countdown_s, 0.0)
        hrs, rem = divmod(int(total), 3600)
        mins, secs = divmod(rem, 60)
        millis = int((total - int(total)) * 1000)
        return f"{hrs:02d}:{mins:02d}:{secs:02d}.{millis:03d}"

    # ---- rich ----
    def header(self) -> "RenderableType":
        clock_text = self._clock_text()
        clock = (
            Text(" LIVE ", style="bold white on red")
            if clock_text == "LIVE"
            else Text(clock_text, style="bold cyan")
        )
        quota = "?" if self.remaining_actions is None else str(self.remaining_actions)
        quota_style = "green"
        if self.remaining_actions is not None and self.remaining_actions <= self.config.quota_floor + 1:
            quota_style = "bold red"
        skew = self.clock.describe() if self.clock else "not measured"
        if self.clock and self.clock.uncertainty_s > MAX_SAFETY_GUARD_S:
            skew += " [fuzzy]"
        skew_style = "white"
        if self.clock and self.clock.uncertainty_s > SYNC_GOOD_UNCERTAINTY_S:
            skew_style = "yellow"
        meta = Text.assemble(
            ("target ", "dim"), (self._target_text(), "white"),
            ("   lead ", "dim"), (f"-{self.config.network_offset_ms}ms", "white"),
            ("   guard ", "dim"),
            (f"+{min(self.clock.uncertainty_s, MAX_SAFETY_GUARD_S) * 1000 if self.clock else 0:.0f}ms", "white"),
            ("   pace ", "dim"), (f"{self.pace_s:.3f}s", "white"),
            ("   quota ", "dim"), (quota, quota_style),
        )
        meta2 = Text.assemble(
            ("clock ", "dim"), (skew, skew_style),
            ("   phase ", "dim"), (self.phase, "magenta"),
        )
        if self.fired_delta_ms is not None:
            meta2.append("   fired ", style="dim")
            meta2.append(f"{self.fired_delta_ms:+.0f} ms vs T0", style="bold white")
        return Panel(
            Group(Align.center(clock), Align.center(meta), Align.center(meta2)),
            title="Sharif Registration Client v4",
            border_style="cyan",
            padding=(0, 1),
        )

    def table(self) -> "RenderableType":
        table = Table(expand=True, header_style="bold white", border_style="grey37")
        table.add_column("#", width=3, justify="right")
        table.add_column("Course", width=14)
        table.add_column("Units", width=5, justify="right")
        table.add_column("Status", width=10)
        table.add_column("Tries", width=6, justify="right")
        table.add_column("RTT", width=10, justify="right")
        table.add_column("Result / message", overflow="fold")
        for idx, row in enumerate(self.rows, start=1):
            table.add_row(
                str(idx),
                row.spec.course_id,
                str(row.spec.units),
                Text(row.state, style=row.style),
                str(row.attempts) if row.attempts else "-",
                f"{row.rtt_ms:.1f} ms" if row.rtt_ms is not None else "-",
                Text(f"{row.result_code}  {row.message}".strip(), style=row.style),
            )
        return table

    def render(self) -> "RenderableType":
        parts: list[Any] = [self.header(), self.table()]
        if self.footer:
            parts.append(Align.center(Text(self.footer, style="italic dim")))
        return Group(*parts)

    # ---- plain fallback ----
    def plain(self) -> str:
        done = sum(1 for r in self.rows if r.state == RowState.SUCCESS)
        return (
            f"[{self._clock_text()}] {self.phase} | ok {done}/{len(self.rows)} "
            f"| pace {self.pace_s:.2f}s | {self.footer}"
        )


class UI:
    """Rich Live when available, throttled plain prints otherwise."""

    def __init__(self, dashboard: Dashboard) -> None:
        self.dashboard = dashboard
        self._live: Any = None
        self._last_plain = 0.0
        self._last_line = ""

    def __enter__(self) -> "UI":
        if RICH:
            self._live = Live(
                self.dashboard.render(), console=console, refresh_per_second=20, transient=False
            )
            self._live.__enter__()
        return self

    def __exit__(self, *exc: Any) -> None:
        if self._live is not None:
            self.refresh(force=True)
            self._live.__exit__(*exc)
            self._live = None
        else:
            self.refresh(force=True)

    def refresh(self, force: bool = False) -> None:
        if self._live is not None:
            self._live.update(self.dashboard.render(), refresh=force)
            return
        now = time.time()
        line = self.dashboard.plain()
        if line == self._last_line:
            return
        if force or now - self._last_plain > 1.0:
            self._last_plain = now
            self._last_line = line
            print(line, flush=True)

    def note(self, text: str) -> None:
        if RICH:
            console.print(text)
        else:
            print(text, flush=True)


def banner(lines: list[str], title: str, style: str = "cyan") -> None:
    if RICH:
        console.print(Panel.fit(Text("\n".join(lines)), title=title, border_style=style))
    else:
        print(f"== {title} ==")
        for line in lines:
            print(f"   {line}")


# --------------------------------------------------------------------------- #
# Single-instance lock (two bots = guaranteed REPEATED_REQUEST)
# --------------------------------------------------------------------------- #


class InstanceLock:
    def __init__(self, path: Path) -> None:
        self.path = path
        self.acquired = False

    def acquire(self) -> None:
        for _ in range(2):
            try:
                fd = os.open(self.path, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o644)
            except FileExistsError:
                if self._stale():
                    try:
                        self.path.unlink()
                    except OSError:
                        pass
                    continue
                raise SystemExit(
                    f"Another instance appears to be running (see {self.path}). "
                    "Two clients WILL trip the 1 s server window. "
                    f"If you are sure it is dead, delete {self.path} and retry."
                )
            else:
                with os.fdopen(fd, "w") as handle:
                    handle.write(str(os.getpid()))
                self.acquired = True
                return

    def _stale(self) -> bool:
        try:
            pid = int(self.path.read_text().strip() or "0")
        except (OSError, ValueError):
            return True
        if pid <= 0:
            return True
        try:
            os.kill(pid, 0)
        except OSError:
            return True
        return False

    def release(self) -> None:
        if self.acquired:
            try:
                self.path.unlink()
            except OSError:
                pass
            self.acquired = False


# --------------------------------------------------------------------------- #
# Registration client
# --------------------------------------------------------------------------- #


@dataclass
class Attempt:
    result_code: str
    message: str
    rtt_ms: float
    remaining_actions: Optional[int]
    http_status: Optional[int] = None
    raw: str = ""


class RegistrationClient:
    def __init__(self, config: AppConfig, *, dry_run: bool = False, log_path: Optional[Path] = None) -> None:
        self.config = config
        self.dry_run = dry_run
        self.rows = [CourseRow(spec=spec) for spec in config.courses]
        self.dashboard = Dashboard(config=config, rows=self.rows, pace_s=config.pace_s)
        self.remaining_actions: Optional[int] = None
        self.clock = ClockEstimate(0.0, 0.0, "local clock (unverified)", 0)
        self.pace_s = config.pace_s
        self.ui: Optional[UI] = None
        self.log_path = log_path
        # Both gates track AUTHENTICATED sends only: those are the ones the
        # server's per-student window cares about. The anonymous socket warm-up
        # deliberately does not touch them.
        self._next_send_perf = 0.0      # global send-to-send gate
        self._last_send_perf: Optional[float] = None
        self._throttle_events = 0
        self._fire_perf: Optional[float] = None
        self._run_deadline_perf = float("inf")
        self._requests: dict[str, Any] = {}

        self.client = httpx.Client(
            http2=True,
            headers={
                "accept": "application/json",
                "authorization": self.config.auth_token,
                "content-type": "application/json",
                "origin": ORIGIN,
                "referer": WARMUP_URL,
                "user-agent": USER_AGENT,
                "accept-language": "en-US,en;q=0.9",
            },
            timeout=httpx.Timeout(connect=5.0, read=15.0, write=5.0, pool=5.0),
            limits=httpx.Limits(max_connections=1, max_keepalive_connections=1, keepalive_expiry=600.0),
            follow_redirects=False,
            trust_env=False,
        )

    # ---- plumbing ----

    def close(self) -> None:
        self.client.close()

    def _refresh(self, force: bool = False) -> None:
        if self.ui is not None:
            self.ui.refresh(force=force)

    def _log(self, event: str, **payload: Any) -> None:
        if self.log_path is None:
            return
        record = {
            "ts": datetime.now(timezone.utc).isoformat(timespec="milliseconds"),
            "server_ts": datetime.fromtimestamp(
                time.time() + self.clock.offset_s, timezone.utc
            ).isoformat(timespec="milliseconds"),
            "event": event,
        }
        record.update(payload)
        try:
            with self.log_path.open("a", encoding="utf-8") as handle:
                handle.write(json.dumps(record, ensure_ascii=False) + "\n")
        except OSError:
            pass

    def server_now(self) -> float:
        return time.time() + self.clock.offset_s

    @property
    def safety_guard_s(self) -> float:
        """
        Arriving early costs a full pace cycle (the server answers
        REGISTRATION_TIME_LIMIT and we may not retry for ~1.3 s); arriving a few
        tens of ms late costs only those ms. So when the clock estimate is fuzzy,
        aim slightly inside the window rather than at its edge.
        """
        return min(self.clock.uncertainty_s, MAX_SAFETY_GUARD_S)

    @property
    def fire_epoch_local(self) -> float:
        """Local wall-clock instant at which to release the first POST."""
        return (
            self.config.target_epoch
            - self.clock.offset_s
            - (self.config.network_offset_ms / 1000.0)
            + self.safety_guard_s
        )

    # ---- phase 1: clock ----

    def synchronise_clock(self, *, force: bool = False) -> None:
        mode = self.config.time_sync
        if mode == "off":
            self.dashboard.clock = self.clock
            return

        self.dashboard.phase = "Clock sync"
        self.dashboard.footer = "Measuring skew against the registration server"
        self._refresh(force=True)

        sync_deadline = self.config.target_epoch - self.clock.offset_s - SYNC_END_LEAD_S
        if sync_deadline - time.time() < 3.0:
            sync_deadline = time.time() + 6.0  # late start: grab a quick read anyway

        server_est: Optional[ClockEstimate] = None
        if mode in {"auto", "server"}:
            def on_sample(done: int, total: int, current: Optional[ClockEstimate]) -> None:
                self.dashboard.footer = (
                    f"Date probe {done}/{total}"
                    + (f" -> {current.describe()}" if current else "")
                )
                self._refresh()

            server_est = server_offset(
                SYNC_URL, SYNC_SAMPLES, SYNC_SPACING_S, sync_deadline, on_sample
            )

        ntp_est: Optional[ClockEstimate] = None
        budget_left = sync_deadline - time.time()
        needs_ntp = server_est is None or server_est.uncertainty_s > SYNC_GOOD_UNCERTAINTY_S
        if mode in {"auto", "ntp"} and needs_ntp and budget_left > 3.0:
            self.dashboard.footer = "Cross-checking with NTP"
            self._refresh()
            ntp_est = ntp_offset(budget_s=min(6.0, budget_left - 1.0))
        elif mode in {"auto", "ntp"} and needs_ntp:
            self._log("ntp_skipped", budget_left_s=budget_left)

        chosen: Optional[ClockEstimate] = None
        if server_est and ntp_est:
            # The server's clock is what gates the window; NTP is the precise ruler.
            # Use NTP only when it agrees with the server's bounded estimate.
            if abs(ntp_est.offset_s - server_est.offset_s) <= server_est.uncertainty_s + 0.05:
                chosen = ntp_est
            else:
                chosen = server_est
                self._log(
                    "clock_disagreement",
                    server_offset_ms=server_est.offset_s * 1000,
                    ntp_offset_ms=ntp_est.offset_s * 1000,
                )
        else:
            chosen = server_est or ntp_est

        if chosen is None:
            self.dashboard.footer = "Clock sync failed - falling back to the local clock"
            self._log("clock_sync_failed")
            self._refresh(force=True)
            return

        if abs(chosen.offset_s) > MAX_SANE_SKEW_S and not force:
            raise AbortRun(
                f"Measured clock skew is {chosen.offset_s:+.1f}s ({chosen.source}). "
                "That usually means a wrong timezone in config.json. "
                "Fix it, or re-run with --force to accept the measurement."
            )

        self.clock = chosen
        self.dashboard.clock = chosen
        self.dashboard.footer = f"Clock locked: {chosen.describe()}"
        self._log("clock_locked", offset_ms=chosen.offset_s * 1000,
                  uncertainty_ms=chosen.uncertainty_s * 1000, source=chosen.source)
        self._refresh(force=True)

    # ---- phase 0: token check (far from T0) ----

    def auth_probe(self) -> None:
        """
        The ONE authenticated request before the first POST.

        Its only job is to prove the token is still good while there is still
        time to fix it. It is skipped entirely when we are within
        AUTH_PROBE_MIN_LEAD_S of T0, because an authenticated GET that close
        would start the server's per-student window and steal the first shot -
        exactly the v2 bug. It registers itself in the pacing gate, so even if
        it does run late the gate will hold the first POST off it.
        """
        if self.dry_run:
            return

        lead = self.config.target_epoch - time.time()
        if lead < AUTH_PROBE_MIN_LEAD_S:
            self.dashboard.phase = "Auth check skipped"
            self.dashboard.footer = (
                f"Only {lead:.1f}s to T0 - skipping the token probe to keep the window clean"
            )
            self._log("auth_probe_skipped", lead_s=lead)
            self._refresh(force=True)
            return

        self.dashboard.phase = "Auth check"
        self.dashboard.footer = "Validating the token (single authenticated GET)"
        self._refresh(force=True)

        self._gate()
        started = time.perf_counter()
        self._last_send_perf = started
        self._next_send_perf = started + self.pace_s
        try:
            response = self.client.get(WARMUP_URL)
            rtt = (time.perf_counter() - started) * 1000
        except httpx.HTTPError as exc:
            # Non-fatal: the network may simply be cold. The real POST will tell us.
            self.dashboard.footer = f"Token probe could not connect ({type(exc).__name__})"
            self._log("auth_probe_failed", error=str(exc))
            self._refresh(force=True)
            return

        self._log("auth_probe", status=response.status_code, http=response.http_version, rtt_ms=rtt)
        if response.status_code in (401, 403):
            raise AbortRun(
                f"Auth rejected (HTTP {response.status_code}) {int(lead)}s before T0. "
                "Refresh auth_token in config.json and re-run - there is still time."
            )
        self.dashboard.footer = (
            f"Token OK: HTTP {response.status_code} over {response.http_version} in {rtt:.1f} ms"
        )
        self._refresh(force=True)

    # ---- phase 2: socket ----

    def prewarm(self, label: str = "Pre-warming") -> bool:
        """
        Warm DNS + TCP + TLS + HTTP/2 on the very connection the POSTs will use,
        WITHOUT identifying ourselves.

        The Authorization header lives on the client, so it is stripped off this
        one request explicitly. An anonymous GET cannot advance the server's
        per-student request timestamp, which is what makes it safe to send this
        9 s before T0, again on a retry, and even immediately before firing on a
        late start. Its response code is irrelevant - 200, 401, 404, all fine;
        the point is the hot socket. Token validity is auth_probe()'s job.
        """
        if self.dry_run:
            return True
        self.dashboard.phase = label
        self.dashboard.footer = f"GET {WARMUP_URL} (anonymous)"
        self._refresh()
        try:
            request = self.client.build_request("GET", WARMUP_URL)
            request.headers.pop("authorization", None)
            started = time.perf_counter()
            response = self.client.send(request)
            rtt = (time.perf_counter() - started) * 1000
        except httpx.HTTPError as exc:
            self.dashboard.footer = f"Pre-warm failed ({type(exc).__name__}); will retry"
            self._log("prewarm_failed", error=str(exc))
            self._refresh()
            return False
        self.dashboard.footer = (
            f"Socket warm: HTTP {response.status_code} over {response.http_version} in {rtt:.1f} ms"
        )
        self._log(
            "prewarm",
            status=response.status_code,
            http=response.http_version,
            rtt_ms=rtt,
            anonymous=True,
        )
        self._refresh()
        return True

    # ---- phase 3: the wait ----

    def wait_for_target(self, *, force: bool = False) -> None:
        fire_local = self.fire_epoch_local
        now = time.time()

        if now >= fire_local:
            late_by = now - fire_local
            if late_by > 60.0 and not force:
                raise AbortRun(
                    f"Target time passed {late_by / 60:.1f} min ago. "
                    "Re-run with --force to fire immediately, or fix target_time."
                )
            self.dashboard.phase = "Late start"
            self.dashboard.footer = f"T0 was {late_by:.1f}s ago - firing now"
            self._refresh(force=True)
            self.prewarm("Warm-up")
            self.dashboard.countdown_s = 0.0
            self._fire_perf = time.perf_counter()
            return

        def tick(remaining: float) -> None:
            self.dashboard.countdown_s = remaining
            self._refresh()

        # Idle wait -> warm-up -> quiet -> monotonic spin.
        warm_epoch = fire_local - PREWARM_LEAD_S
        warm_retry_epoch = fire_local - PREWARM_RETRY_LEAD_S
        tight_epoch = fire_local - TIGHT_LOOP_LEAD_S

        if time.time() < warm_epoch:
            self.dashboard.phase = "Waiting"
            sleep_until_epoch(warm_epoch, on_tick=tick)

        warm_ok = self.prewarm()
        if not warm_ok and time.time() < warm_retry_epoch:
            sleep_until_epoch(warm_retry_epoch, on_tick=tick)
            self.prewarm("Pre-warm retry")

        self.dashboard.phase = "Armed (radio silence)"
        self.dashboard.footer = "Zero authenticated traffic from here to T0"
        sleep_until_epoch(tight_epoch, on_tick=tick)

        # Anchor the monotonic clock ONCE. From here a wall-clock step (ntpd,
        # chrony, manual change) cannot shift the shot.
        wall = time.time()
        perf = time.perf_counter()
        deadline = perf + (fire_local - wall)
        self._fire_perf = deadline

        self.dashboard.phase = "Tight loop"
        self.dashboard.footer = "Monotonic release"
        while True:
            remaining = deadline - time.perf_counter()
            if remaining <= RENDER_STOP_LEAD_S:
                break
            self.dashboard.countdown_s = remaining
            self._refresh()
            time.sleep(0.01)

        self.dashboard.countdown_s = 0.0
        self.dashboard.footer = ""
        spin_until_perf(deadline)

    # ---- phase 4: firing ----

    def _gate(self) -> None:
        """Hold until the send-to-send window has elapsed. Never skipped."""
        if self._last_send_perf is None:
            return
        deadline = self._next_send_perf
        while True:
            remaining = deadline - time.perf_counter()
            if remaining <= 0:
                return
            if remaining > 0.060:
                self.dashboard.countdown_s = remaining
                self._refresh()
                time.sleep(0.04)
            else:
                spin_until_perf(deadline)
                return

    def _classify(self, attempt: Attempt) -> str:
        code = (attempt.result_code or "").upper()
        message = (attempt.message or "").lower()
        if code in SUCCESS_CODES:
            return "success"
        if code == ResultCode.REPEATED_REQUEST:
            # Ambiguous by design: same code for "too fast" and "already have it".
            # Only the message can tell us; default to "too fast" and retry.
            if any(hint in message for hint in ALREADY_HINTS):
                return "success"
            return "throttle"
        if code == ResultCode.TIME_LIMIT:
            return "window"
        if code == ResultCode.CAPACITY_EXCEEDED:
            return "capacity"
        if code in TERMINAL_CODES:
            return "terminal"
        if code in THROTTLE_CODES:
            return "throttle"
        if code.startswith("HTTP_"):
            try:
                status = int(code.split("_", 1)[1])
            except ValueError:
                return "unknown"
            if status == 429 or 500 <= status < 600:
                return "throttle"
            return "unknown"
        return "unknown"

    def _post_once(self, spec: CourseSpec) -> Attempt:
        payload = {"action": "add", "course": spec.course_id, "units": spec.units}

        self._gate()
        send_perf = time.perf_counter()
        gap = None if self._last_send_perf is None else send_perf - self._last_send_perf
        self._last_send_perf = send_perf
        self._next_send_perf = send_perf + self.pace_s

        if self.dry_run:
            time.sleep(0.02)
            self._log("attempt", course=spec.course_id, dry_run=True, gap_s=gap)
            return Attempt(ResultCode.OK, "dry-run (simulated ok)", 20.0, 99, 200, "")

        started = time.perf_counter()
        try:
            request = self._requests.get(spec.course_id)
            if request is None:
                request = self.client.build_request("POST", API_URL, json=payload)
            response = self.client.send(request)
            rtt_ms = (time.perf_counter() - started) * 1000
        except (httpx.TimeoutException, httpx.HTTPError) as exc:
            rtt_ms = (time.perf_counter() - started) * 1000
            # A rebuilt request is required after a failed send.
            self._requests.pop(spec.course_id, None)
            self._log("attempt", course=spec.course_id, error=str(exc), rtt_ms=rtt_ms, gap_s=gap)
            return Attempt(ResultCode.TRANSPORT, type(exc).__name__, rtt_ms, self.remaining_actions)

        # httpx requests are single-use.
        self._requests[spec.course_id] = self.client.build_request("POST", API_URL, json=payload)

        body_text = response.text.strip()
        self._log(
            "attempt",
            course=spec.course_id,
            status=response.status_code,
            rtt_ms=rtt_ms,
            gap_s=gap,
            pace_s=self.pace_s,
            body=body_text[:400],
        )

        if response.status_code in (401, 403):
            raise AbortRun(f"Auth rejected (HTTP {response.status_code}). Refresh auth_token.")

        if response.status_code == 429:
            retry_after = response.headers.get("retry-after")
            wait_s = None
            if retry_after:
                try:
                    wait_s = float(retry_after)
                except ValueError:
                    wait_s = None
            if wait_s:
                self._next_send_perf = max(self._next_send_perf, time.perf_counter() + wait_s)
            return Attempt(ResultCode.RATE_LIMITED, "rate limited (429)", rtt_ms,
                           self.remaining_actions, 429, body_text[:200])

        try:
            body = response.json()
        except ValueError:
            upper = body_text.upper()
            for code in (ResultCode.REPEATED_REQUEST, ResultCode.TIME_LIMIT,
                         ResultCode.CAPACITY_EXCEEDED, ResultCode.CLASS_OVERLAP, ResultCode.OK):
                if upper.startswith(code):
                    return Attempt(code, body_text[:120], rtt_ms, self.remaining_actions,
                                   response.status_code, body_text[:200])
            snippet = body_text.replace("\n", " ")[:60]
            return Attempt(f"HTTP_{response.status_code}", snippet or "non-JSON body", rtt_ms,
                           self.remaining_actions, response.status_code, body_text[:200])

        attempt = self._parse_body(body, rtt_ms)
        attempt.http_status = response.status_code
        attempt.raw = body_text[:200]
        return attempt

    def _parse_body(self, body: Any, rtt_ms: float) -> Attempt:
        result_code = "UNKNOWN"
        message = ""
        remaining: Optional[int] = None
        if isinstance(body, dict):
            raw_remaining = body.get("remainingActions")
            if isinstance(raw_remaining, (int, float)) and not isinstance(raw_remaining, bool):
                remaining = int(raw_remaining)
            jobs = body.get("jobs")
            if isinstance(jobs, list) and jobs and isinstance(jobs[0], dict):
                job = jobs[0]
                result_code = str(job.get("result") or job.get("status") or "UNKNOWN")
                message = str(job.get("message") or job.get("description") or "")
            else:
                message = str(body.get("message") or body.get("error") or "")
                if body.get("result"):
                    result_code = str(body["result"])
        elif isinstance(body, str):
            result_code = body.strip().upper() or "UNKNOWN"
        return Attempt(result_code, message, rtt_ms, remaining)

    def _enforce_quota(self, attempt: Attempt) -> None:
        if attempt.remaining_actions is None:
            return
        self.remaining_actions = attempt.remaining_actions
        self.dashboard.remaining_actions = attempt.remaining_actions
        if attempt.remaining_actions <= self.config.quota_floor:
            raise AbortRun(
                f"Quota guard: remainingActions = {attempt.remaining_actions} "
                f"(<= {self.config.quota_floor}). Stopping before the server locks you out."
            )

    def _ratchet_pace(self, reason: str) -> None:
        """
        One-way pace ratchet.

        We start at BASE_PACE_S (5 ms over the window) because that is the
        fastest legal cadence. But every rejected request ALSO restarts the
        server's window, so if our real send-to-send arrival gap is even
        occasionally under 1.050 s we would thrash forever. So: each proof that
        we were too fast (REPEATED_REQUEST, HTTP 429) nudges the pace up one
        step, permanently for this run. It never recovers downward - drifting
        back to a pace the server has already rejected is how you lose a course.
        """
        self._throttle_events += 1
        now = time.perf_counter()
        if self.pace_s < MAX_PACE_S:
            old = self.pace_s
            self.pace_s = min(round(self.pace_s + PACE_FLOOR_STEP_S, 4), MAX_PACE_S)
            self.dashboard.pace_s = self.pace_s
            self._log("pace_ratchet", reason=reason, old_pace_s=old, new_pace_s=self.pace_s)
        # Re-arm the gate from NOW: the server just told us its window is open
        # later than we assumed, so measure the wait from this response.
        self._next_send_perf = max(self._next_send_perf, now + self.pace_s)

    def _retire(self, row: CourseRow, note: str) -> None:
        row.state = RowState.FAILED
        if note:
            row.message = f"{row.message} [{note}]".strip() if row.message else note

    def _run_queue(self) -> None:
        """
        Round-robin every unregistered course and keep going until they are all
        in, the deadline expires, the quota guard trips, or the server returns a
        verdict that retrying cannot possibly change.

        Round-robin (not "hammer course 1 until it lands") matters: a course
        sitting on CAPACITY_EXCEEDED must not block the five that are free, and
        a section someone drops mid-run gets picked up on the next lap.
        """
        start_perf = self._fire_perf or time.perf_counter()
        unlimited = self.config.max_run_s <= 0
        self._run_deadline_perf = (
            float("inf") if unlimited else start_perf + self.config.max_run_s
        )

        queue: list[CourseRow] = list(self.rows)          # config order = priority
        total = len(queue)
        lap = 1
        lap_left = len(queue)
        first = True
        stopped_reason = ""

        while queue:
            if time.perf_counter() > self._run_deadline_perf:
                budget = f"{self.config.max_run_s:g}s"
                for row in queue:
                    self._retire(row, f"run deadline {budget} reached")
                stopped_reason = (
                    f"run deadline ({budget}) reached with {len(queue)} course(s) unresolved"
                )
                break

            row = queue.pop(0)
            row.state = RowState.POLLING
            done = sum(1 for r in self.rows if r.state == RowState.SUCCESS)
            self.dashboard.phase = f"Lap {lap} - {row.spec.course_id}"
            self.dashboard.footer = (
                f"{done}/{total} registered, {len(queue) + 1} still in rotation"
                + ("" if unlimited else
                   f", {max(self._run_deadline_perf - time.perf_counter(), 0):.0f}s left")
            )
            self._refresh()

            attempt = self._post_once(row.spec)
            row.attempts += 1
            row.rtt_ms = attempt.rtt_ms
            row.result_code = attempt.result_code
            row.message = attempt.message

            if first:
                first = False
                if self._fire_perf is not None:
                    self.dashboard.fired_delta_ms = (
                        (self._last_send_perf or time.perf_counter()) - self._fire_perf
                    ) * 1000 - self.config.network_offset_ms

            self._enforce_quota(attempt)
            verdict = self._classify(attempt)

            if verdict == "success":
                row.state = RowState.SUCCESS

            elif verdict == "terminal":
                # Overlap / unit limit / prerequisite / not allowed / already passed.
                # No number of retries changes any of these; they only burn quota.
                self._retire(row, "terminal - retrying cannot change this")

            elif verdict == "throttle":
                if attempt.result_code in (ResultCode.REPEATED_REQUEST, ResultCode.RATE_LIMITED):
                    self._ratchet_pace(attempt.result_code)
                if row.attempts < MAX_ATTEMPTS_PER_COURSE:
                    row.state = RowState.POLLING
                    queue.append(row)
                else:
                    self._retire(row, f"gave up after {row.attempts} attempts")

            elif verdict == "window":
                # Registration not open yet (we were early) or already closed.
                if row.attempts < MAX_ATTEMPTS_PER_COURSE:
                    row.state = RowState.POLLING
                    queue.append(row)
                else:
                    self._retire(row, f"window never opened in {row.attempts} attempts")

            elif verdict == "capacity":
                row.capacity_hits += 1
                give_up = not self.config.retry_capacity or (
                    self.config.capacity_retries > 0
                    and row.capacity_hits > self.config.capacity_retries
                )
                if give_up or row.attempts >= MAX_ATTEMPTS_PER_COURSE:
                    self._retire(row, f"full after {row.capacity_hits} capacity hit(s)")
                else:
                    row.state = RowState.POLLING
                    queue.append(row)

            else:  # unknown / unparseable
                row.unknowns += 1
                if row.unknowns <= MAX_UNKNOWN_RETRIES and row.attempts < MAX_ATTEMPTS_PER_COURSE:
                    row.state = RowState.POLLING
                    queue.append(row)
                else:
                    self._retire(row, f"{row.unknowns} unreadable response(s)")

            self._log(
                "verdict",
                course=row.spec.course_id,
                lap=lap,
                attempt=row.attempts,
                result_code=attempt.result_code,
                verdict=verdict,
                state=row.state,
                pace_s=self.pace_s,
                in_rotation=len(queue),
            )

            lap_left -= 1
            if lap_left <= 0:
                lap += 1
                lap_left = len(queue)
            self._refresh()

        if all(r.state == RowState.SUCCESS for r in self.rows):
            stopped_reason = "every requested course is registered"
        elif not stopped_reason:
            stopped_reason = "nothing left worth retrying"
        self.dashboard.footer = stopped_reason

    def run(self, *, force: bool = False) -> int:
        with UI(self.dashboard) as ui:
            self.ui = ui
            try:
                self.auth_probe()
                self.synchronise_clock(force=force)
                self.wait_for_target(force=force)
                self._run_queue()
                ok = sum(1 for r in self.rows if r.state == RowState.SUCCESS)
                reason = self.dashboard.footer
                self.dashboard.phase = "Done" if ok == len(self.rows) else "Finished"
                summary = f"{ok}/{len(self.rows)} course(s) registered"
                self.dashboard.footer = f"{summary} - {reason}" if reason else summary
                self._log("run_complete", registered=ok, total=len(self.rows),
                          final_pace_s=self.pace_s, throttle_events=self._throttle_events)
            except AbortRun as exc:
                self.dashboard.phase = "Aborted"
                self.dashboard.footer = str(exc)
                for row in self.rows:
                    if row.state in (RowState.PENDING, RowState.POLLING):
                        row.state = RowState.SKIPPED
                self._log("abort", reason=str(exc))
            except KeyboardInterrupt:
                self.dashboard.phase = "Cancelled"
                self.dashboard.footer = "Interrupted by user."
            finally:
                self.dashboard.countdown_s = 0.0
                self._refresh(force=True)
                self.ui = None

        failures = [r for r in self.rows if r.state != RowState.SUCCESS]
        if failures and RICH:
            console.print("\n[bold]Not registered:[/bold]")
            for row in failures:
                console.print(f"  [yellow]{row.spec.course_id}[/yellow] -> {row.result_code} {row.message}")
        if self.log_path is not None:
            msg = f"Attempt log: {self.log_path}"
            console.print(f"\n[dim]{msg}[/dim]") if RICH else print(msg)
        return 0 if not failures else 2


# --------------------------------------------------------------------------- #
# Wizard + entrypoint
# --------------------------------------------------------------------------- #


def run_config_wizard(path: Path) -> AppConfig:
    if not RICH:
        raise SystemExit(f"No {path} found and rich is unavailable. Create {path} manually.")
    banner(
        [f"No {path.name} found. Building one now.", "Nothing below needs a code change later."],
        "Setup wizard",
    )
    token = Prompt.ask("[bold]JWT token[/bold] (raw, no 'Bearer ')").strip()
    while not token:
        token = Prompt.ask("[red]Token cannot be empty[/red]. JWT token").strip()
    if token.lower().startswith("bearer "):
        token = token[7:].strip()

    tz_default = "Asia/Tehran"
    tz_name = Prompt.ask("[bold]Timezone[/bold] of the target time", default=tz_default).strip() or tz_default

    default_target = (datetime.now() + timedelta(minutes=5)).strftime("%Y-%m-%d %H:%M:%S.000")
    while True:
        raw_time = Prompt.ask("[bold]Target time[/bold] (YYYY-MM-DD HH:MM:SS.mmm)", default=default_target)
        try:
            target = parse_target_time(raw_time, tz_name)
            break
        except ValueError as exc:
            console.print(f"[red]{exc}[/red]")

    offset = IntPrompt.ask("[bold]Network lead[/bold] in ms (fire this early)", default=15)

    courses: list[CourseSpec] = []
    console.print("\n[dim]Add courses in the exact priority order you want them attempted.[/dim]")
    while True:
        course_id = Prompt.ask(f"  Course #{len(courses) + 1} id (e.g. 40103-1)").strip()
        if not course_id:
            console.print("  [red]Course id cannot be empty.[/red]")
            continue
        units = IntPrompt.ask("  Units", default=3)
        courses.append(CourseSpec(course_id=course_id, units=units))
        if not Confirm.ask("  Add another course?", default=True):
            break

    config = AppConfig(
        auth_token=token,
        target_time=target,
        network_offset_ms=offset,
        courses=courses,
        timezone_name=tz_name,
    )
    config.save(path)
    console.print(f"\n[green]Saved [bold]{path}[/bold] with {len(courses)} course(s).[/green]\n")
    return config


def sync_only() -> int:
    banner(["Measuring clock skew. No authenticated requests are sent."], "Clock check")
    server_est = server_offset(SYNC_URL, SYNC_SAMPLES, SYNC_SPACING_S, time.time() + 25.0)
    ntp_est = ntp_offset()
    for label, est in (("server", server_est), ("NTP", ntp_est)):
        text = est.describe() if est else "unavailable"
        print(f"  {label:<7} {text}")
    if server_est and ntp_est:
        delta = (ntp_est.offset_s - server_est.offset_s) * 1000
        print(f"  server vs NTP: {delta:+.0f} ms")
    if not server_est and not ntp_est:
        print("  Could not reach either source. Check your connection.")
        return 1
    return 0


def main() -> int:
    parser = argparse.ArgumentParser(
        description="Sharif registration client v4 (persistent retry, clean first shot)"
    )
    parser.add_argument("--config", default=CONFIG_DEFAULT, help="path to config.json")
    parser.add_argument("--dry-run", action="store_true", help="full rehearsal, no POSTs")
    parser.add_argument("--sync", action="store_true", help="only measure clock skew and exit")
    parser.add_argument("--force", action="store_true", help="allow late start / large measured skew")
    parser.add_argument("--no-log", action="store_true", help="do not write the attempt log")
    parser.add_argument(
        "--max-run", type=float, default=None, metavar="SECONDS",
        help="total retry budget after T0; 0 means keep going until every course is in",
    )
    parser.add_argument(
        "--pace", type=float, default=None, metavar="SECONDS",
        help=f"send-to-send pace (default {BASE_PACE_S:.3f}s, server window {SERVER_WINDOW_S:.3f}s)",
    )
    args = parser.parse_args()

    def handler(signum: int, frame: Optional[FrameType]) -> None:
        raise KeyboardInterrupt

    for sig in (signal.SIGINT, getattr(signal, "SIGTERM", signal.SIGINT)):
        try:
            signal.signal(sig, handler)
        except (ValueError, OSError):
            pass

    if args.sync:
        return sync_only()

    config_path = Path(args.config).expanduser()
    try:
        config = AppConfig.load(config_path) if config_path.exists() else run_config_wizard(config_path)
    except ValueError as exc:
        banner([str(exc)], "Bad configuration", style="red")
        return 1
    except KeyboardInterrupt:
        print("\nSetup cancelled.")
        return 130

    if args.max_run is not None:
        config.max_run_s = args.max_run
    if args.pace is not None:
        config.pace_s = max(args.pace, SERVER_WINDOW_S + 0.005)

    lock = InstanceLock(config_path.parent / LOCK_DEFAULT)
    lock.acquire()

    log_path = None
    if not args.no_log:
        stamp = datetime.now().strftime("%Y%m%d_%H%M%S")
        log_path = config_path.parent / f"reg_log_{stamp}.jsonl"

    budget = "unlimited" if config.max_run_s <= 0 else f"{config.max_run_s:.0f}s"
    banner(
        [
            f"{len(config.courses)} course(s), target {config.target_time.isoformat(timespec='milliseconds')}",
            f"pace {config.pace_s:.3f}s send-to-send (ratchets up to {MAX_PACE_S:.3f}s on throttle)",
            f"lead {config.network_offset_ms} ms, retry budget {budget}, retries until all are in",
            "Socket warm-up is anonymous, so the first POST is your first",
            "authenticated request in >1 s - that was the v2 first-course failure.",
            "Close every my.edu.sharif.edu browser tab: their background calls",
            "are authenticated too and land inside your 1 s window.",
        ],
        "Pre-flight",
    )

    client = RegistrationClient(config, dry_run=args.dry_run, log_path=log_path)
    try:
        return client.run(force=args.force)
    finally:
        client.close()
        lock.release()


if __name__ == "__main__":
    raise SystemExit(main())
