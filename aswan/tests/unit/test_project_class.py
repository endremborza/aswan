import time
from pathlib import Path
from typing import Any

import pytest

from aswan import Project
from aswan.models import RegEvent
from aswan.tests.godel_src.handlers import AuthedProxy
from aswan.url_handler import (
    BrowserHandler,
    RelayHandler,
    RequestHandler,
    UrlHandlerBase,
)


def test_run_preps(test_project: Project):
    @test_project.register_handler
    class AH(RequestHandler):
        test_urls = ["test-1"]

    @test_project.register_handler
    class BH(BrowserHandler):
        pass


def test_wrong_setup(test_project: Project):
    @test_project.register_handler
    class BH(BrowserHandler):
        proxy_cls = AuthedProxy
        headless: bool = True

    with pytest.raises(RuntimeError):
        test_project._create_scheduler()


class CLH(RequestHandler):
    def load_cache(self, url):  # pragma: no cover
        return "thing"


def test_overflow(test_project: Project):
    test_project.debug = True
    test_project.max_cpu_use = 2
    test_project.batch_size = 5
    test_project.min_queue_size = 3
    test_project.run(urls_to_register={CLH: list(map(str, range(30)))})


class _Timed(RequestHandler):
    log_dir = ""

    def load_cache(self, url):
        start = time.time()
        time.sleep(0.2)
        (Path(self.log_dir) / f"{self.name}-{url}").write_text(f"{start} {time.time()}")
        return "done"


class T1(_Timed):
    pass


class T2(_Timed):
    pass


class T3(_Timed):
    pass


class T4(_Timed):
    pass


def test_max_in_parallel_caps_urls_across_handlers(tmp_path):
    project = Project("TPAR", tmp_path / "depots", max_cpu_use=1, max_in_parallel=1)
    handlers = [T1, T2, T3, T4]
    for handler in handlers:
        project.register_handler(handler)
        project._handler_dic[handler.__name__].log_dir = str(tmp_path)
    project.run(urls_to_register={h: ["a", "b"] for h in handlers})
    spans = sorted(
        tuple(map(float, p.read_text().split())) for p in tmp_path.glob("T*-*")
    )
    assert len(spans) == 2 * len(handlers)
    assert all(end <= start for (_, end), (start, _) in zip(spans, spans[1:]))


def test_handler_hooks_declare_what_overrides_may_return():
    hooks = {"parse": Any, "handle_driver": Any, "is_session_broken": bool}
    for handler in (RequestHandler, BrowserHandler, RelayHandler):
        for hook, returns in hooks.items():
            assert getattr(handler, hook).__annotations__["return"] is returns
    assert isinstance(UrlHandlerBase.test_urls, tuple)


def test_commit_refuse(test_project: Project):
    depot = test_project.depot.setup(init=True)
    depot.current.integrate_events([RegEvent("link-1", "H")])
    depot.current.next_batch(2)
    with pytest.raises(ValueError):
        test_project.commit_current_run()
