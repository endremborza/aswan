import os
import sqlite3
import threading
import zipfile
from functools import partial
from pathlib import Path

import pytest
from atqo import parallel_map
from sqlalchemy.exc import OperationalError

import aswan
from aswan.constants import Statuses
from aswan.depot import base
from aswan.depot.base import (
    CONTEXT_JSON,
    EVENTS_ZIP,
    STATUS_DB_ZIP,
    STATUS_RUNS_JSON,
    Run,
    get_sorted_coll_events,
)
from aswan.models import CollEvent, RegEvent

from ..helpers import get_cev, seed_run, statuses

LOCK_HOLD_SECS = 0.5


def test_coll_event_handling(test_depot: aswan.AswanDepot):
    class At(aswan.RequestHandler):
        pass

    class Bt(aswan.RequestHandler):
        pass

    coll_events = map(
        lambda args: CollEvent(*args),
        [
            ["x", "At", Statuses.PROCESSED, 10, "of1"],
            ["x", "At", Statuses.PROCESSED, 12, "of2"],
            ["y", "At", Statuses.CONNECTION_ERROR, 12, "of3"],
            ["x", "Bt", Statuses.PROCESSED, 10, "of4"],
            ["z", "Bt", Statuses.PROCESSED, 13, "of5"],
            ["z", "Bt", Statuses.PARSING_ERROR, 14, "of6"],
        ],
    )

    test_depot.current.integrate_events(coll_events)
    _ghe = partial(test_depot.get_handler_events, from_current=True)

    cevs1 = [*_ghe(At, only_latest=True, only_successful=True)]
    assert len(cevs1) == 1
    assert cevs1[0].cev.extend().output_file == "of2"

    cevs2 = [*_ghe(At, only_latest=False, only_successful=True)]
    assert len(cevs2) == 2
    assert set([cev.cev.extend().output_file for cev in cevs2]) == {"of2", "of1"}

    cevs3 = [*_ghe(Bt, only_latest=True, only_successful=False)]
    assert len(cevs3) == 2
    assert set([cev.cev.extend().output_file for cev in cevs3]) == {"of4", "of6"}

    cevs4 = [*_ghe(Bt, only_latest=False, only_successful=False)]
    assert len(cevs4) == 3
    assert set([cev.cev.extend().output_file for cev in cevs4]) == {"of4", "of5", "of6"}


def test_getting_latest_run(test_depot: aswan.AswanDepot):
    test_depot.current.integrate_events([get_cev(output_file="of-x")])
    first_status = test_depot.save_current()  # returns Status object
    test_depot.current.purge()
    test_depot.init_w_complete()
    test_depot.current.integrate_events([get_cev(output_file="of-y", timestamp=7)])
    test_depot.save_current()
    latest = next(test_depot.get_handler_events())
    assert latest.cev.output_file == "of-y"
    assert latest.timestamp == 7
    assert len(list(test_depot.get_handler_events(post_status=first_status))) == 1


def test_handler_events_read_only_the_selected_events(test_depot: aswan.AswanDepot):
    kept = get_cev(handler="A")
    unreadable = [
        get_cev(handler="B"),
        get_cev(handler="A", status=Statuses.PARSING_ERROR),
        RegEvent("link-2", "A"),
    ]
    run_dir = test_depot.runs_path / "1000-unreadable"
    run_dir.mkdir()
    with zipfile.ZipFile(run_dir / EVENTS_ZIP, "w") as zf:
        zf.writestr(*kept.encode())
        for ev in unreadable:
            zf.writestr(ev.encode()[0], b"\xff")
    events = list(test_depot.get_handler_events("A", only_latest=False))
    assert [ev.url for ev in events] == [kept.url]


def test_read_contents_pairs_events_with_contents(test_depot: aswan.AswanDepot):
    store = test_depot.object_store
    shared, own = store.dump({"shared": 1}), store.dump("own")
    events = [
        get_cev(url="u1", output_file=shared),
        get_cev(url="u2", output_file=shared),
        get_cev(url="u3", output_file=own),
        get_cev(url="u4", output_file=""),
    ]
    test_depot.current.integrate_events(events)
    test_depot.save_current()
    pairs = test_depot.read_contents(test_depot.get_handler_events(only_latest=False))
    assert sorted((ev.url, str(c)) for ev, c in pairs) == [
        ("u1", "{'shared': 1}"),
        ("u2", "{'shared': 1}"),
        ("u3", "own"),
        ("u4", "None"),
    ]


def test_constructing_and_reading_creates_nothing(tmp_path, monkeypatch):
    monkeypatch.setattr(aswan.security, "CONFIG_PATH", tmp_path / "config")
    depot = aswan.Project("never-run", tmp_path / "depots").depot
    assert list(depot.get_handler_events()) == []
    assert list(depot.get_handler_events(from_current=True)) == []
    assert not depot.object_store.has("0" * 128 + ".json")
    assert list(tmp_path.iterdir()) == []


def test_parallel_proc(test_depot: aswan.AswanDepot):
    test_depot.current.integrate_events([get_cev(output_file="of-x")])
    test_depot.save_current()
    lc = list(parallel_map(str, test_depot.get_handler_events(from_current=True)))
    assert lc
    lo = list(parallel_map(str, test_depot.get_handler_events()))
    assert lo == lc


def test_depobj_init(tmp_path):
    wd = Path.cwd()
    os.chdir(tmp_path)
    try:
        Run()
    finally:
        os.chdir(wd)


def test_depot_cleanup(test_depot: aswan.AswanDepot):
    seed_run(test_depot, output_file="of-x")
    seed_run(test_depot, output_file="of-y")
    run_dirs = list(test_depot.runs_path.iterdir())
    assert len(run_dirs) == 2
    for run_dir in run_dirs:
        assert (run_dir / CONTEXT_JSON).exists()


def test_depot_restatus(test_depot: aswan.AswanDepot):
    test_depot.current.integrate_events([get_cev(output_file="of-x")])
    test_depot.save_current()
    # Remove the status files to force recomputation
    (test_depot.root / STATUS_DB_ZIP).unlink(missing_ok=True)
    (test_depot.root / STATUS_RUNS_JSON).unlink(missing_ok=True)
    new_comp = test_depot.get_complete_status()
    assert len(new_comp.integrated_runs) == 1
    still_comp = test_depot.get_complete_status()
    assert still_comp.name == new_comp.name


def test_restatus_without_status_db_replays_every_run(test_depot: aswan.AswanDepot):
    seed_run(test_depot, url="u1")
    seed_run(test_depot, url="u2")
    (test_depot.root / STATUS_DB_ZIP).unlink()
    assert set(statuses(test_depot)) == {("A", "u1"), ("A", "u2")}


def test_latest_event_is_the_retry_of_a_same_second_session_break():
    broken = get_cev(status=Statuses.SESSION_BROKEN, timestamp=5)
    failed = get_cev(status=Statuses.CONNECTION_ERROR, timestamp=5)
    for events in ([broken, failed], [failed, broken]):
        assert next(get_sorted_coll_events(events)).status == failed.status


@pytest.mark.parametrize("timeout_secs", [LOCK_HOLD_SECS / 10, LOCK_HOLD_SECS * 10])
def test_a_write_waits_out_a_readers_lock(
    test_depot: aswan.AswanDepot, monkeypatch, timeout_secs
):
    monkeypatch.setattr(base, "DB_BUSY_TIMEOUT_SECS", timeout_secs)
    current = test_depot.current.setup()
    reader = sqlite3.connect(
        current.db_path, isolation_level=None, check_same_thread=False
    )
    reader.execute("begin")
    reader.execute("select count(*) from source_urls").fetchone()
    release = threading.Timer(LOCK_HOLD_SECS, reader.rollback)
    release.start()
    write = partial(current.integrate_events, [RegEvent("u", "H")])
    if timeout_secs < LOCK_HOLD_SECS:
        with pytest.raises(OperationalError, match="locked"):
            write()
    else:
        write()
    release.join()
    reader.close()


@pytest.mark.skipif(not Path("/proc/self/fd").exists(), reason="needs /proc")
def test_purge_leaves_no_file_of_the_run_open(test_depot: aswan.AswanDepot):
    current = test_depot.current
    current.integrate_events([RegEvent("u", "H")])
    current.purge()
    assert not [p for p in _open_paths() if p.startswith(str(current.root))]


def _open_paths() -> list[str]:
    paths = []
    for fd in os.listdir("/proc/self/fd"):
        try:
            paths.append(os.readlink(f"/proc/self/fd/{fd}"))
        except OSError:
            continue
    return paths
