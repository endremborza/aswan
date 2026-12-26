import ctypes
import multiprocessing as mp
import os
import signal
import socket
import sys
import time

import pytest
import requests
from sqlalchemy import create_engine
from sqlalchemy.orm import Session

from aswan import AswanDepot, Project, pace, security
from aswan.constants import ALERT_ENV_VAR, CONFIG_PATH, STATE_PATH
from aswan.models import Base
from aswan.tests.godel_src.app import godel_app_creator, test_app_default_port
from aswan.tests.proxy_src import proxy_app_creator, proxy_port

# Launch test servers with spawn: other tests build a Project (atqo's
# MultiProcAPI), leaving worker threads alive, and forking from a multi-threaded
# process is a deprecated, deadlock-prone pattern under Python 3.12+.
_SPAWN = mp.get_context("spawn")


def _die_with_parent():
    """Linux: SIGKILL this server if pytest dies, so an interrupted run can't
    leak a Flask process that keeps holding the port and poisons the next run."""
    if sys.platform != "linux":
        return
    try:
        ctypes.CDLL("libc.so.6", use_errno=True).prctl(1, signal.SIGKILL)
    except Exception:
        pass


def _port_in_use(port: int) -> bool:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        return s.connect_ex(("127.0.0.1", port)) == 0


def _run_app(app_creator, port_no, verbose):
    _die_with_parent()
    if not verbose:
        sys.stdout = open(os.devnull, "w")
        sys.stderr = open(os.devnull, "w")
    app_creator().run(port=port_no)


class AppRunner:
    def __init__(self, app_creator, port_no, verbose=True):
        self.app_creator = app_creator
        self._port_no = port_no
        self.app_address = f"http://localhost:{port_no}"
        self._process: mp.process.BaseProcess | None = None
        self._verbose = verbose

    def start(self):
        if _port_in_use(self._port_no):
            raise RuntimeError(
                f"port {self._port_no} already in use — a stale test server is "
                "likely still running; free it before starting (the spawned "
                "server would otherwise fail to bind silently)"
            )
        self._process = _SPAWN.Process(
            target=_run_app, args=(self.app_creator, self._port_no, self._verbose)
        )
        self._process.start()
        for i in range(10):
            try:
                requests.get(self.app_address, timeout=15)
                assert self._process.is_alive()
                break
            except requests.exceptions.ConnectionError as e:
                if i > 5:
                    raise e
            time.sleep(0.2)
        return self

    def stop(self):
        self._process.kill()
        self._process.join()
        self._process.close()


@pytest.fixture(autouse=True)
def _own_state(tmp_path, monkeypatch):
    """Keep tests, and the worker processes they start, off the user's route
    state, proxy host lists and alert command."""
    xdg_state, xdg_config = tmp_path / "xdg-state", tmp_path / "xdg-config"
    monkeypatch.setenv("XDG_STATE_HOME", str(xdg_state))
    monkeypatch.setenv("XDG_CONFIG_HOME", str(xdg_config))
    monkeypatch.setattr(pace, "STATE_PATH", xdg_state / STATE_PATH.name)
    monkeypatch.setattr(security, "STATE_PATH", xdg_state / STATE_PATH.name)
    monkeypatch.setattr(security, "CONFIG_PATH", xdg_config / CONFIG_PATH.name)
    monkeypatch.delenv(ALERT_ENV_VAR, raising=False)


@pytest.fixture(scope="session")
def godel_test_app(request):
    ar = AppRunner(godel_app_creator, test_app_default_port, verbose=False)
    ar.start()
    yield
    ar.stop()


@pytest.fixture(scope="session")
def engine():
    return create_engine("sqlite://")


@pytest.fixture(scope="session")
def tables(engine):
    Base.metadata.create_all(engine)
    yield
    Base.metadata.drop_all(engine)


@pytest.fixture
def dbsession(engine, tables):
    connection = engine.connect()
    transaction = connection.begin()
    session = Session(bind=connection)
    yield session
    session.close()
    transaction.rollback()
    connection.close()


@pytest.fixture
def test_depot(tmp_path):
    return AswanDepot("TD1", tmp_path).setup(True)


@pytest.fixture
def test_project(tmp_path):
    return Project("TP1", tmp_path)


@pytest.fixture(scope="session")
def test_proxy():
    ar = AppRunner(proxy_app_creator, proxy_port)
    ar.start()
    yield
    ar.stop()
