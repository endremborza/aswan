import multiprocessing as mp
import os
import subprocess
import sys
import time

import pytest

from aswan import Pace, RouteStopped, SshTunnel, TunnelError, pace, security
from aswan.constants import ALERT_ENV_VAR
from aswan.pace import Throttle, claim

FAKE_SSH = """
import socket, sys, time
host, port = sys.argv[sys.argv.index("-D") + 1].rsplit(":", 1)
if sys.argv[-1] == "unreachable":
    sys.exit("ssh: connect to host unreachable: Connection refused")
s = socket.socket()
s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
s.bind((host, int(port)))
s.listen()
time.sleep(60)
"""

INSTANT = Pace(interval=0, wait=0, levels=2, recover_after=2)
SHARED = Pace(interval=0.01, wait=0.1, levels=3)
WORKERS = 4
WORKERS_START_SECS = 5


class _Clock:
    """pace's clock and sleep: a sleep moves the clock on at once."""

    def __init__(self):
        self.slept: list[float] = []
        self._ahead = 0.0

    def time(self) -> float:
        return time.time() + self._ahead

    def sleep(self, secs: float) -> None:
        self.slept.append(secs)
        self._ahead += secs


@pytest.fixture
def clock(monkeypatch) -> _Clock:
    out = _Clock()
    monkeypatch.setattr(pace, "time", out)
    monkeypatch.setattr(pace, "sleep", out.sleep)
    return out


def _level(throttle: Throttle) -> int:
    return pace.read_state(throttle.path).level


def _refuse(throttle: Throttle, url: str | None = None) -> None:
    throttle.before_request()
    throttle.refused("429", url)


def test_refusals_climb_levels_and_answers_in_a_row_step_down():
    throttle = Throttle(INSTANT, "depot", "route")
    for _ in range(INSTANT.levels):
        _refuse(throttle)
    assert _level(throttle) == INSTANT.levels
    for _ in range(INSTANT.recover_after):
        throttle.answered()
    assert _level(throttle) == INSTANT.levels - 1


def test_a_refusal_holds_the_route_for_its_wait(clock):
    held = Pace(interval=0, wait=1)
    throttle = Throttle(held, "depot", "route")
    _refuse(throttle)
    throttle.before_request()
    assert clock.slept and sum(clock.slept) >= held.wait


def test_a_hold_reaches_a_worker_already_waiting_for_its_turn(clock):
    first, waiting = (Throttle(SHARED, "depot", "route") for _ in range(2))
    first.before_request()
    first.refused("429")
    waiting.before_request()
    assert sum(clock.slept) >= SHARED.wait


def test_a_refusal_of_a_request_sent_before_the_last_climb_is_not_counted():
    first, second = (Throttle(INSTANT, "depot", "route") for _ in range(2))
    first.before_request()
    second.before_request()
    first.refused("429")
    second.refused("429")
    assert _level(first) == 1


def test_a_url_set_aside_is_not_counted_until_answered():
    url = "https://example.com/broken"
    throttle = Throttle(INSTANT, "depot", "route")
    throttle.set_aside(url)
    _refuse(throttle, url)
    assert _level(throttle) == 0
    throttle.answered(url)
    _refuse(throttle, url)
    assert _level(throttle) == 1


def test_a_refusal_at_the_top_level_stops_the_route_for_every_worker():
    throttle = Throttle(INSTANT, "depot", "route")
    for _ in range(INSTANT.levels):
        _refuse(throttle)
    with pytest.raises(RouteStopped):
        _refuse(throttle)
    other = Throttle(INSTANT, "depot", "route")
    with pytest.raises(RouteStopped):
        other.before_request()
    assert pace.resume("depot") == [throttle.path]
    with pytest.raises(RouteStopped):
        _refuse(other)


def test_a_stop_hands_its_alert_to_the_command(tmp_path, monkeypatch):
    got = tmp_path / "got"
    got.mkdir()
    monkeypatch.setenv(ALERT_ENV_VAR, f"cp -t {got}")
    throttle = Throttle(Pace(interval=0, wait=0, levels=0), "depot", "route")
    with pytest.raises(RouteStopped):
        throttle.refused("405")
    (alert,) = got.iterdir()
    assert alert.name == "aswan depot route stopped.md"
    assert "aswan pace depot --resume" in alert.read_text()


def test_a_stop_whose_alert_command_fails_still_stops_the_route(monkeypatch):
    monkeypatch.setenv(ALERT_ENV_VAR, "aswan-test-no-such-command")
    throttle = Throttle(Pace(interval=0, wait=0, levels=0), "depot", "route")
    with pytest.raises(RouteStopped):
        throttle.refused("405")
    assert pace.read_state(throttle.path).stopped


def _shared_route_worker(start_at: float, out: "mp.Queue") -> None:
    """Sends on one route of a site that refuses every request: the send times,
    then the time its route stopped."""
    throttle = Throttle(SHARED, "depot", "route")
    sent = []
    time.sleep(max(0.0, start_at - time.time()))
    try:
        while True:
            throttle.before_request()
            sent.append(time.time())
            throttle.refused("429")
    except RouteStopped:
        out.put((sent, time.time()))


def test_workers_sharing_a_route_follow_its_holds_and_its_stop():
    spawn = mp.get_context("spawn")
    out = spawn.Queue()
    start_at = time.time() + WORKERS_START_SECS
    workers = [
        spawn.Process(target=_shared_route_worker, args=(start_at, out))
        for _ in range(WORKERS)
    ]
    for w in workers:
        w.start()
    results = [out.get(timeout=WORKERS_START_SECS * 6) for _ in workers]
    for w in workers:
        w.join()
    sends = sorted(t for sent, _ in results for t in sent)
    stopped_at = min(stop for _, stop in results)
    holds = sum(SHARED.wait * SHARED.factor**level for level in range(SHARED.levels))
    assert sends[-1] - sends[0] >= holds
    assert sends[-1] <= stopped_at


def test_workers_spread_over_the_routes_then_share_them():
    routes = ["a", "b"]
    first, second = claim("depot", routes), claim("depot", routes)
    assert first and second and {first.route, second.route} == set(routes)
    shared = claim("depot", routes)
    assert shared and shared.lock is None
    first.release()
    again = claim("depot", routes)
    assert again and again.route == first.route and again.lock is not None


def test_a_stopped_route_is_left_to_the_live_ones():
    stopping = Pace(interval=0, wait=0, levels=0)
    with pytest.raises(RouteStopped):
        Throttle(stopping, "depot", "a").refused("405")
    for _ in range(3):
        live = claim("depot", ["a", "b"])
        assert live and live.route == "b"
    with pytest.raises(RouteStopped):
        Throttle(stopping, "depot", "b").refused("405")
    assert claim("depot", ["a", "b"]) is None


@pytest.fixture
def fake_ssh(tmp_path, monkeypatch):
    ssh = tmp_path / "bin" / "ssh"
    ssh.parent.mkdir()
    ssh.write_text(f"#!{sys.executable}\n{FAKE_SSH}")
    ssh.chmod(0o755)
    monkeypatch.setenv("PATH", f"{ssh.parent}{os.pathsep}{os.environ['PATH']}")
    monkeypatch.setattr(security, "TUNNEL_CHECK_SECS", 0.05)
    return ssh


class _Tunnels(SshTunnel):
    ssh_hosts = ("aswan-test-host", "aswan-test-other")


class _Unreachable(SshTunnel):
    ssh_hosts = ("unreachable",)


def _until(condition, secs: float = security.TUNNEL_START_SECS) -> bool:
    deadline = time.monotonic() + secs
    while not condition():
        if time.monotonic() > deadline:
            return False
        time.sleep(security.TUNNEL_CHECK_SECS)
    return True


def test_each_host_is_a_route_on_a_tunnel_open_while_the_run_is(fake_ssh):
    tunnel = _Tunnels()
    assert tunnel.max_at_once == len(_Tunnels.ssh_hosts)
    route = tunnel.routes[-1]
    tunnel.take_route(route)
    port = security.tunnel_port(_Tunnels.ssh_hosts[-1])
    assert port in security.TUNNEL_PORTS
    address = f"{tunnel.prefix}://{security.LOCALHOST}:{port}"
    assert tunnel.get_requests_dict() == {"http": address, "https": address}
    ports = [security.tunnel_port(host) for host in _Tunnels.ssh_hosts]
    with tunnel.connect():
        assert all(map(security.listening, ports))
    assert not any(map(security.listening, ports))


def test_a_tunnel_ssh_cannot_open_fails_with_its_message(fake_ssh):
    with pytest.raises(TunnelError, match="Connection refused"):
        with _Unreachable().connect():
            pass


def test_a_tunnel_found_listening_is_used_and_replaced_when_it_dies(fake_ssh):
    host = _Tunnels.ssh_hosts[0]
    port = security.tunnel_port(host)
    left = subprocess.Popen([fake_ssh, "-D", f"{security.LOCALHOST}:{port}", host])
    try:
        assert _until(lambda: security.listening(port))
        with security._tunnel(host):
            left.kill()
            left.wait()
            assert _until(lambda: security.listening(port))
        assert not security.listening(port)
    finally:
        left.kill()
        left.wait()


def test_a_run_that_lost_the_race_for_a_port_starts_no_more_ssh(fake_ssh, monkeypatch):
    host = _Tunnels.ssh_hosts[0]
    starts = []
    start, listening = security._start_ssh, security.listening

    def counted(*args):
        starts.append(args)
        return start(*args)

    # the loser checked the port just before the winner bound it
    checks = [False]

    def first_free(port: int) -> bool:
        return checks.pop() if checks else listening(port)

    with security._tunnel(host):
        monkeypatch.setattr(security, "_start_ssh", counted)
        monkeypatch.setattr(security, "listening", first_free)
        with security._tunnel(host):
            time.sleep(security.TUNNEL_CHECK_SECS * 10)
    assert len(starts) == 1


def test_hosts_whose_tunnel_ports_coincide_are_refused():
    by_port: dict[int, str] = {}
    for i in range(len(security.TUNNEL_PORTS) + 1):
        name = f"aswan-test-{i}"
        if (port := security.tunnel_port(name)) in by_port:
            break
        by_port[port] = name

    class _Colliding(SshTunnel):
        ssh_hosts = (by_port[port], name)

    with pytest.raises(TunnelError, match="share a tunnel port"):
        _Colliding()
