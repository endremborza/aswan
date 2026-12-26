"""The pace of the requests on one route: slower at each refusal, faster again as
requests are answered, and stopped when slowing down does not end the refusals.

A route is an exit of a proxy (``ProxyBase.routes``) for one depot. Its state
is a file under ``STATE_PATH`` that every worker process on the route shares
under a lock, so it holds across handlers, actors and runs: a restarted run keeps
the pace and the waits the last one left. A worker claims a route of its proxy,
one no other worker holds while there is one, and moves to another live route
when its own stops.
"""

import fcntl
import json
import logging
import os
import random
import shlex
import subprocess
import tempfile
import time
from collections.abc import Iterator, Sequence
from contextlib import contextmanager
from dataclasses import asdict, dataclass, field
from datetime import datetime
from pathlib import Path
from time import sleep
from typing import TextIO

from .constants import ALERT_ENV_VAR, STATE_PATH
from .exceptions import RouteStopped
from .utils import replace_text

logger = logging.getLogger(__name__)

PACE_DIR = "pace"
CLAIM_SUFFIX = ".claim"
ALERT_TIMEOUT_SECS = 120
ASIDE_KEPT = 100


@dataclass(frozen=True)
class Pace:
    """How a handler paces its requests on its route.

    At level 0, ``interval`` seconds pass between requests on average, each gap
    drawn from a long-tailed distribution. A refusal waits ``wait`` seconds,
    times ``factor`` to the power of the level, then climbs a level, which
    multiplies the interval by ``factor``. ``recover_after`` answered requests in
    a row step a level back down. A refusal at level ``levels`` stops the route.
    """

    interval: float
    wait: float
    factor: float = 2.0
    levels: int = 6
    recover_after: int = 20

    def gap(self, level: int) -> float:
        return self.interval * self.factor**level * (0.5 + random.expovariate(2))

    def wait_at(self, level: int) -> float:
        return self.wait * self.factor**level * random.uniform(1, 1.5)


@dataclass
class RouteState:
    level: int = 0
    streak: int = 0
    not_before: float = 0.0
    stopped: str = ""
    climbed_at: float = 0.0
    aside: list[str] = field(default_factory=list)


class Throttle:
    """A pace on route ``route`` of depot ``depot``, for one worker."""

    def __init__(self, pace: Pace, depot: str, route: str):
        self.pace = pace
        self.depot = depot
        self.route = route
        self.path = route_path(depot, route)
        self.name = f"{depot}/{route}"
        self._sent_at = 0.0

    def before_request(self) -> None:
        """Wait for this request's turn on the route; raises :class:`RouteStopped`
        on a stopped route.

        A turn is taken when it comes, not booked ahead, so a hold or a stop that
        lands while this worker waits applies to its request too."""
        while True:
            with self._state() as state:
                if state.stopped:
                    raise RouteStopped(f"{self.name} stopped {state.stopped}")
                now = time.time()
                if now >= state.not_before:
                    state.not_before = now + self.pace.gap(state.level)
                    self._sent_at = now
                    return
                delay = state.not_before - now
            sleep(delay)

    def answered(self, url: str | None = None) -> None:
        with self._state() as state:
            if url in state.aside:
                state.aside.remove(url)
            state.streak += 1
            if state.level and state.streak >= self.pace.recover_after:
                state.level -= 1
                state.streak = 0

    def refused(self, reason: str, url: str | None = None) -> None:
        """Climb a level and hold the route for its wait; at the top level, stop
        the route, alert and raise :class:`RouteStopped`.

        A refusal of a request sent before the route's last climb, or of a url set
        aside (:meth:`set_aside`), leaves the pace as it is."""
        wait = None
        with self._state() as state:
            state.streak = 0
            was_stopped = bool(state.stopped)
            counted = (
                not was_stopped
                and self._sent_at >= state.climbed_at
                and url not in state.aside
            )
            if counted and state.level >= self.pace.levels:
                state.stopped = f"{datetime.now():%Y-%m-%d %H:%M} after {reason}"
            elif counted:
                wait = self.pace.wait_at(state.level)
                state.level += 1
                state.climbed_at = time.time()
                state.not_before = max(state.not_before, state.climbed_at + wait)
        if state.stopped:
            if not was_stopped:
                alert(
                    f"aswan {self.depot} {self.route} stopped", self._stop_note(state)
                )
            raise RouteStopped(f"{self.name} stopped {state.stopped}")
        if wait is None:
            logger.info("refusal not counted route=%s reason=%s", self.name, reason)
            return
        logger.warning(
            "refused route=%s level=%s wait=%.0f reason=%s",
            self.name,
            state.level,
            wait,
            reason,
        )

    def set_aside(self, url: str) -> None:
        """Mark ``url`` as refused on every attempt: until it is answered, its
        refusals leave the pace as it is. The route keeps the last
        ``ASIDE_KEPT``."""
        with self._state() as state:
            if url not in state.aside:
                state.aside = [*state.aside, url][-ASIDE_KEPT:]

    def _stop_note(self, state: RouteState) -> str:
        return (
            f"Route `{self.name}` was refused at its slowest pace, level "
            f"{state.level}, and stopped {state.stopped}.\n\n"
            f"No request goes out on it until `aswan pace {self.depot} --resume`; "
            "its workers moved to the live routes of their proxy, and a run with "
            "none left ended. A resumed route stops again at its first counted "
            "refusal.\n"
        )

    @contextmanager
    def _state(self) -> Iterator[RouteState]:
        with locked(self.path):
            state = read_state(self.path)
            yield state
            write_state(self.path, state)


@dataclass
class Claim:
    """A worker's hold on a route: no other worker claims it while ``lock`` is
    open; without a lock, the route is shared."""

    route: str
    lock: TextIO | None = None

    def release(self) -> None:
        if self.lock is not None:
            self.lock.close()
            self.lock = None


def claim(depot: str, routes: Sequence[str]) -> Claim | None:
    """A route of ``routes`` that is not stopped: one no other worker of ``depot``
    holds, else one shared with a worker; None when every route is stopped."""
    live = [r for r in routes if not read_state(route_path(depot, r)).stopped]
    if not live:
        return None
    shuffled = random.sample(live, len(live))
    if len(live) == 1:
        return Claim(shuffled[0])
    for route in shuffled:
        path = route_path(depot, route).with_suffix(CLAIM_SUFFIX)
        path.parent.mkdir(parents=True, exist_ok=True)
        lock = path.open("a")
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            lock.close()
            continue
        return Claim(route, lock)
    return Claim(shuffled[0])


def route_path(depot: str, route: str) -> Path:
    return STATE_PATH / PACE_DIR / depot / f"{route}.json"


def route_states(depot: str | None = None) -> dict[Path, RouteState]:
    root = STATE_PATH / PACE_DIR
    pattern = f"{depot}/*.json" if depot else "*/*.json"
    return {p: read_state(p) for p in sorted(root.glob(pattern))}


def resume(depot: str) -> list[Path]:
    """Lift the stop off every stopped route of ``depot``; the routes resumed.

    A resumed route keeps its level: its first refusal stops it again."""
    resumed = []
    for path, state in route_states(depot).items():
        if not state.stopped:
            continue
        with locked(path):
            state = read_state(path)
            state.stopped = ""
            write_state(path, state)
        resumed.append(path)
    return resumed


@contextmanager
def locked(path: Path) -> Iterator[None]:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.with_suffix(".lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        yield


def read_state(path: Path) -> RouteState:
    if not path.exists():
        return RouteState()
    return RouteState(**json.loads(path.read_text()))


def write_state(path: Path, state: RouteState) -> None:
    replace_text(path, json.dumps(asdict(state)))


def alert(subject: str, body: str) -> None:
    """Log ``body``, then hand it to the command ``ALERT_ENV_VAR`` names, if set,
    as the path of a markdown file named after ``subject``."""
    logger.critical("%s: %s", subject, body)
    command = os.environ.get(ALERT_ENV_VAR)
    if not command:
        return
    with tempfile.TemporaryDirectory() as tmp:
        path = Path(tmp) / f"{subject}.md"
        path.write_text(body)
        try:
            done = subprocess.run(
                [*shlex.split(command), str(path)],
                capture_output=True,
                text=True,
                timeout=ALERT_TIMEOUT_SECS,
            )
        except (OSError, subprocess.TimeoutExpired) as e:
            logger.error("alert command failed: %s", e)
            return
    if done.returncode:
        logger.error("alert command failed: %s", done.stderr.strip())
