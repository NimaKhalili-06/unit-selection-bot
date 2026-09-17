#!/usr/bin/env python3
"""
Scheduled Student API Client (Production/Minimal Version)
=========================================================

A configuration-driven, high-precision course registration client.
Optimised for the 1.050s Nginx Tarpit and 'REPEATED_REQUEST' backend quirks.

Usage:
    python sharif_reg_client_prod.py
    python sharif_reg_client_prod.py --dry-run
"""

from __future__ import annotations

import argparse
import itertools
import json
import signal
import sys
import time
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from enum import Enum
from pathlib import Path
from typing import Any, Callable, Final, Optional, Sequence

try:
    import httpx
except ImportError:
    sys.exit('Missing dependency. Run: python -m pip install "httpx[http2]" rich')

from rich.align import Align
from rich.console import Console, Group, RenderableType
from rich.live import Live
from rich.panel import Panel
from rich.prompt import Confirm, IntPrompt, Prompt
from rich.table import Table
from rich.text import Text

# --------------------------------------------------------------------------- #
# Constants
# --------------------------------------------------------------------------- #

API_URL: Final[str] = "https://my.edu.sharif.edu/api/reg"
WARMUP_URL: Final[str] = "https://my.edu.sharif.edu/courses/offered"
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
)

PREWARM_LEAD_S: Final[float] = 10.0
TIGHT_LOOP_LEAD_S: Final[float] = 2.0

# WAF Concurrency Limit tuning
INTER_COURSE_DELAY_S: Final[float] = 1.050
QUOTA_FLOOR: Final[int] = 1
CONFIG_DEFAULT: Final[str] = "config.json"

console: Final[Console] = Console(highlight=False)


class ResultCode(str, Enum):
    OK = "OK"
    REPEATED_REQUEST = "REPEATED_REQUEST"
    TIME_LIMIT = "REGISTRATION_TIME_LIMIT"
    CAPACITY_EXCEEDED = "CAPACITY_EXCEEDED"
    CLASS_OVERLAP = "CLASS_OVERLAP"
    RATE_LIMITED = "HTTP_429"


TERMINAL_CODES: Final[frozenset[str]] = frozenset(
    {
        ResultCode.CAPACITY_EXCEEDED.value,
        ResultCode.CLASS_OVERLAP.value,
    }
)


class RowState(str, Enum):
    PENDING = "Pending"
    POLLING = "Polling"
    SUCCESS = "Success"
    FAILED = "Failed"
    SKIPPED = "Skipped"


class AbortRun(Exception):
    """Raised to unwind the run loop cleanly (quota guard, auth failure)."""


# --------------------------------------------------------------------------- #
# Configuration
# --------------------------------------------------------------------------- #


@dataclass(slots=True)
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


@dataclass(slots=True)
class AppConfig:
    auth_token: str
    target_time: datetime
    network_offset_ms: int
    courses: list[CourseSpec] = field(default_factory=list)

    @property
    def target_epoch(self) -> float:
        return self.target_time.timestamp()

    @property
    def fire_epoch(self) -> float:
        return self.target_epoch - (self.network_offset_ms / 1000.0)

    @classmethod
    def load(cls, path: Path) -> "AppConfig":
        try:
            raw = json.loads(path.read_text(encoding="utf-8"))
        except json.JSONDecodeError as exc:
            raise ValueError(f"{path} is not valid JSON: {exc}") from exc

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

        return cls(
            auth_token=token,
            target_time=parse_target_time(str(raw["target_time"])),
            network_offset_ms=offset,
            courses=[CourseSpec.from_raw(item, i) for i, item in enumerate(courses_raw)],
        )

    def save(self, path: Path) -> None:
        payload = {
            "auth_token": self.auth_token,
            "target_time": self.target_time.strftime("%Y-%m-%d %H:%M:%S.%f")[:-3],
            "network_offset_ms": self.network_offset_ms,
            "courses": [{"course_id": c.course_id, "units": c.units} for c in self.courses],
        }
        path.write_text(json.dumps(payload, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")


def parse_target_time(value: str) -> datetime:
    text = value.strip()
    for fmt in TIME_FORMATS:
        try:
            return datetime.strptime(text, fmt)
        except ValueError:
            continue
    raise ValueError(f"target_time {value!r} must look like '2026-09-17 09:00:00.000'")


def run_config_wizard(path: Path) -> AppConfig:
    console.print(
        Panel.fit(
            Text.from_markup(
                f"[bold]No [cyan]{path.name}[/cyan] found.[/bold]\n"
                "Let's build one. After this, nothing here needs a code change."
            ),
            title="Setup wizard",
            border_style="cyan",
        )
    )

    token = Prompt.ask("[bold]JWT token[/bold] (paste the raw token, no 'Bearer ')").strip()
    while not token:
        token = Prompt.ask("[red]Token cannot be empty[/red]. JWT token").strip()
    if token.lower().startswith("bearer "):
        token = token[7:].strip()

    default_target = (datetime.now() + timedelta(minutes=5)).strftime("%Y-%m-%d %H:%M:%S.000")
    while True:
        raw_time = Prompt.ask(
            "[bold]Target time[/bold] (YYYY-MM-DD HH:MM:SS.mmm, local clock)",
            default=default_target,
        )
        try:
            target = parse_target_time(raw_time)
            break
        except ValueError as exc:
            console.print(f"[red]{exc}[/red]")

    offset = IntPrompt.ask("[bold]Network offset[/bold] in ms (fire this early)", default=15)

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
    )
    config.save(path)
    console.print(f"\n[green]Saved [bold]{path}[/bold] with {len(courses)} course(s).[/green]\n")
    return config


# --------------------------------------------------------------------------- #
# Clock helpers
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
    while True:
        remaining = deadline - time.perf_counter()
        if remaining <= 0:
            return
        if remaining > 0.050:
            time.sleep(remaining - 0.040)
        elif remaining > 0.002:
            time.sleep(0.0005)


# --------------------------------------------------------------------------- #
# UI state
# --------------------------------------------------------------------------- #


@dataclass(slots=True)
class CourseRow:
    spec: CourseSpec
    state: RowState = RowState.PENDING
    rtt_ms: Optional[float] = None
    attempts: int = 0
    result_code: str = "-"
    message: str = ""

    @property
    def style(self) -> str:
        return {
            RowState.PENDING: "dim",
            RowState.POLLING: "yellow",
            RowState.SUCCESS: "bold green",
            RowState.FAILED: "red",
            RowState.SKIPPED: "dim",
        }[self.state]


@dataclass(slots=True)
class Dashboard:
    config: AppConfig
    rows: list[CourseRow]
    countdown_s: Optional[float] = None
    phase: str = "Waiting"
    remaining_actions: Optional[int] = None
    footer: str = ""
    late_by_s: Optional[float] = None

    def header(self) -> RenderableType:
        target = self.config.target_time.strftime("%Y-%m-%d %H:%M:%S.%f")[:-3]
        if self.countdown_s is None:
            clock = Text("--:--:--.---", style="bold cyan")
        elif self.countdown_s <= 0:
            clock = Text(" LIVE ", style="bold white on red")
        else:
            total = max(self.countdown_s, 0.0)
            hrs, rem = divmod(int(total), 3600)
            mins, secs = divmod(rem, 60)
            millis = int((total - int(total)) * 1000)
            clock = Text(f"{hrs:02d}:{mins:02d}:{secs:02d}.{millis:03d}", style="bold cyan")

        quota = "?" if self.remaining_actions is None else str(self.remaining_actions)
        quota_style = "green"
        if self.remaining_actions is not None and self.remaining_actions <= QUOTA_FLOOR + 1:
            quota_style = "bold red"

        meta = Text.assemble(
            ("target ", "dim"), (target, "white"),
            ("   offset ", "dim"), (f"-{self.config.network_offset_ms}ms", "white"),
            ("   phase ", "dim"), (self.phase, "magenta"),
            ("   quota ", "dim"), (quota, quota_style),
        )
        return Panel(
            Group(Align.center(clock), Align.center(meta)),
            title="Scheduled Student API Client",
            border_style="cyan",
            padding=(0, 1),
        )

    def table(self) -> RenderableType:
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
                Text(row.state.value, style=row.style),
                str(row.attempts) if row.attempts else "-",
                f"{row.rtt_ms:.1f} ms" if row.rtt_ms is not None else "-",
                Text(f"{row.result_code}  {row.message}".strip(), style=row.style),
            )
        return table

    def render(self) -> RenderableType:
        parts: list[RenderableType] = [self.header(), self.table()]
        if self.footer:
            parts.append(Align.center(Text(self.footer, style="italic dim")))
        return Group(*parts)


# --------------------------------------------------------------------------- #
# Registration runner
# --------------------------------------------------------------------------- #


@dataclass(slots=True)
class Attempt:
    result_code: str
    message: str
    rtt_ms: float
    remaining_actions: Optional[int]


class RegistrationClient:
    def __init__(self, config: AppConfig, *, dry_run: bool = False) -> None:
        self.config = config
        self.dry_run = dry_run
        self.rows: list[CourseRow] = [CourseRow(spec=spec) for spec in config.courses]
        self.dashboard = Dashboard(config=config, rows=self.rows)
        self.remaining_actions: Optional[int] = None
        self._live: Optional[Live] = None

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

    def close(self) -> None:
        self.client.close()

    def _refresh(self) -> None:
        if self._live is not None:
            self._live.update(self.dashboard.render(), refresh=True)

    def prewarm(self) -> None:
        self.dashboard.phase = "Pre-warming"
        self.dashboard.footer = f"GET {WARMUP_URL}"
        self._refresh()
        try:
            started = time.perf_counter()
            resp = self.client.get(WARMUP_URL)
            rtt = (time.perf_counter() - started) * 1000
            self.dashboard.footer = f"Socket warm: HTTP {resp.status_code} over {resp.http_version} in {rtt:.1f} ms"
        except httpx.HTTPError:
            self.dashboard.footer = "Pre-warm failed; will connect on first POST"
        self._refresh()

    def wait_for_target(self) -> None:
        fire_epoch = self.config.fire_epoch

        if time.time() >= fire_epoch:
            late_by = time.time() - fire_epoch
            self.dashboard.late_by_s = late_by
            self.dashboard.phase = "Late start"
            self.dashboard.footer = f"Started {late_by:.1f}s late. Bypassing timer."
            self._refresh()
            if not self.dry_run:
                self.prewarm()
            self.dashboard.countdown_s = 0.0
            return

        prewarm_epoch = fire_epoch - PREWARM_LEAD_S
        tight_epoch = fire_epoch - TIGHT_LOOP_LEAD_S

        def tick(remaining: float) -> None:
            self.dashboard.countdown_s = remaining
            self._refresh()

        if time.time() < prewarm_epoch:
            self.dashboard.phase = "Waiting"
            sleep_until_epoch(prewarm_epoch, on_tick=tick)

        if not self.dry_run:
            self.prewarm()

        self.dashboard.phase = "Armed"
        sleep_until_epoch(tight_epoch, on_tick=tick)

        self.dashboard.phase = "Tight loop"
        self.dashboard.footer = "Monotonic spin: microsecond release"
        wall = time.time()
        perf = time.perf_counter()
        deadline = perf + (fire_epoch - wall)

        while True:
            remaining = deadline - time.perf_counter()
            if remaining <= 0.010:
                break
            self.dashboard.countdown_s = remaining
            self._refresh()
            time.sleep(0.01)

        spin_until_perf(deadline)
        self.dashboard.countdown_s = 0.0
        self.dashboard.footer = ""

    def _post_once(self, spec: CourseSpec) -> Attempt:
        payload = {"action": "add", "course": spec.course_id, "units": spec.units}
        started = time.perf_counter()

        if self.dry_run:
            time.sleep(0.02)
            return Attempt(ResultCode.OK.value, "dry-run (simulated ok)", 20.0, 99)

        try:
            response = self.client.post(API_URL, json=payload)
            rtt_ms = (time.perf_counter() - started) * 1000
        except (httpx.TimeoutException, httpx.HTTPError) as exc:
            rtt_ms = (time.perf_counter() - started) * 1000
            return Attempt("TRANSPORT_ERROR", str(exc), rtt_ms, self.remaining_actions)

        if response.status_code in (401, 403):
            raise AbortRun(f"Auth rejected (HTTP {response.status_code}). Refresh auth_token.")

        if response.status_code == 429:
            return Attempt(ResultCode.RATE_LIMITED.value, "Rate limited (429)", rtt_ms, self.remaining_actions)

        if response.status_code == 200:
            txt = response.text.strip()
            if txt.startswith("REPEATED_REQUEST"):
                return Attempt(ResultCode.REPEATED_REQUEST.value, "already registered", rtt_ms, self.remaining_actions)

        try:
            body = response.json()
        except ValueError:
            snippet = response.text.strip().replace("\n", " ")[:40]
            return Attempt(f"HTTP_{response.status_code}", snippet or "non-JSON body", rtt_ms, self.remaining_actions)

        return self._parse_body(body, rtt_ms)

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

        return Attempt(result_code, message, rtt_ms, remaining)

    def _enforce_quota(self, attempt: Attempt) -> None:
        if attempt.remaining_actions is None:
            return
        self.remaining_actions = attempt.remaining_actions
        self.dashboard.remaining_actions = attempt.remaining_actions

        if attempt.remaining_actions <= QUOTA_FLOOR:
            raise AbortRun(f"Quota guard: remainingActions = {attempt.remaining_actions} (<= {QUOTA_FLOOR}). Aborting.")

    def _sleep_paced(self, start_perf: float) -> None:
        elapsed = time.perf_counter() - start_perf
        sleep_duration = max(0.0, INTER_COURSE_DELAY_S - elapsed)
        deadline = time.perf_counter() + sleep_duration
        while True:
            remaining = deadline - time.perf_counter()
            if remaining <= 0:
                return
            self._refresh()
            time.sleep(min(0.05, remaining))

    def _run_paced_queue(self) -> None:
        active_courses = list(self.rows)

        while active_courses:
            start_perf = time.perf_counter()
            row = active_courses.pop(0)

            self.dashboard.phase = f"Cycling ({len(active_courses) + 1} active)"
            self._refresh()

            attempt = self._post_once(row.spec)
            row.attempts += 1
            row.rtt_ms = attempt.rtt_ms
            row.result_code = attempt.result_code
            row.message = attempt.message

            self._enforce_quota(attempt)

            # Success paths
            if attempt.result_code in (ResultCode.OK.value, ResultCode.REPEATED_REQUEST.value):
                row.state = RowState.SUCCESS
            # Hard failures
            elif attempt.result_code in TERMINAL_CODES:
                row.state = RowState.FAILED
            # Soft waits: enqueue to try again later
            elif attempt.result_code in (ResultCode.TIME_LIMIT.value, ResultCode.RATE_LIMITED.value, "TRANSPORT_ERROR"):
                row.state = RowState.POLLING
                active_courses.append(row)
            # Unrecognised: drop from queue to be safe
            else:
                row.state = RowState.FAILED

            self._refresh()

            # The 1.05s strict Nginx throttle (Dynamic Cooldown)
            if active_courses:
                self._sleep_paced(start_perf)

    def run(self) -> int:
        with Live(self.dashboard.render(), console=console, refresh_per_second=20, transient=False) as live:
            self._live = live
            try:
                self.wait_for_target()
                self._run_paced_queue()
                self.dashboard.phase = "Done"
                self.dashboard.footer = "All active courses processed."
            except AbortRun as exc:
                self.dashboard.phase = "Aborted"
                self.dashboard.footer = str(exc)
                for row in self.rows:
                    if row.state in (RowState.PENDING, RowState.POLLING):
                        row.state = RowState.SKIPPED
            except KeyboardInterrupt:
                self.dashboard.phase = "Cancelled"
                self.dashboard.footer = "Interrupted by user."
            finally:
                self.dashboard.countdown_s = 0.0
                self._refresh()
                self._live = None

        return 0

def main() -> int:
    parser = argparse.ArgumentParser(description="Scheduled Student API Client")
    parser.add_argument("--dry-run", action="store_true", help="run without POSTs")
    args = parser.parse_args()

    def handler(signum: int, frame: Optional[FrameType]) -> None:
        raise KeyboardInterrupt
    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            signal.signal(sig, handler)
        except (ValueError, OSError):
            pass

    config_path = Path(CONFIG_DEFAULT).expanduser()
    try:
        config = AppConfig.load(config_path) if config_path.exists() else run_config_wizard(config_path)
    except ValueError as exc:
        console.print(Panel(Text(str(exc), style="bold red"), title="Bad configuration", border_style="red"))
        return 1
    except KeyboardInterrupt:
        console.print("\n[yellow]Setup cancelled.[/yellow]")
        return 130

    client = RegistrationClient(config, dry_run=args.dry_run)
    try:
        return client.run()
    finally:
        client.close()


if __name__ == "__main__":
    raise SystemExit(main())