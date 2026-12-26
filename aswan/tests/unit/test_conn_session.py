from http import HTTPStatus

import pytest
from bs4 import BeautifulSoup

import aswan.tests.godel_src.handlers as ghandlers
from aswan import (
    AswanDepot,
    BrokenSessionError,
    BrowserSoupHandler,
    Pace,
    RequestJsonHandler,
    RequestSoupHandler,
    RouteStopped,
    Statuses,
    pace,
)
from aswan.connection_session import ConnectionSession, HandlingTask
from aswan.security import NoProxy
from aswan.tests.godel_src.app import test_app_default_address

_URL = f"{test_app_default_address}/test_page/Axiom.html"
_404_URL = f"{test_app_default_address}/test_page/Nonexistent"
_CHALLENGE_URL = f"{test_app_default_address}/test_challenge"


class _Setup:
    def __init__(self, tmp_path, Handler, url=_URL, browser=False) -> None:
        self.depot = AswanDepot("depot", tmp_path)
        self.cm = ConnectionSession(is_browser=browser, depot_path=self.depot.root)
        self.task = HandlingTask(Handler(), url)
        self.ostr = self.cm.store

    def run(self):
        return self.cm.consume(self.task)

    def get_res(self, succ=False):
        return next(
            self.depot.get_handler_events(from_current=True, only_successful=succ)
        )


def test_godel_defaults(tmp_path, godel_test_app):
    class H(RequestSoupHandler):
        def parse(self, soup: "BeautifulSoup"):
            return {"url": self._url, "links": soup.find_all("a")}

    setup = _Setup(tmp_path, H)

    setup.run()
    setup.cm.stop()

    uh_res = setup.get_res()

    assert uh_res.url == _URL
    assert uh_res.handler_name == "H"
    assert uh_res.status == Statuses.PROCESSED


def test_session_breaking(tmp_path, godel_test_app):
    class BH(BrowserSoupHandler):
        # TODO: even though I make browser soup handler
        # conn session needs to be set to browser...
        _run = 0

        def parse(self, soup: "BeautifulSoup"):
            if self._run < 1:
                self._run = 2
                raise BrokenSessionError("")
            return soup.find_all("a")

    setup = _Setup(tmp_path, BH, browser=True)
    setup.run()
    uh_res = setup.get_res()
    assert uh_res.status == Statuses.SESSION_BROKEN

    setup.run()
    uh_res2 = setup.get_res(succ=True)
    assert uh_res2.status == Statuses.PROCESSED
    setup.cm.stop()


def test_caching(tmp_path, godel_test_app):
    class H(RequestSoupHandler):
        def load_cache(self, url):
            if url == _URL:
                return {"x": 742}

    setup = _Setup(tmp_path, H)
    setup.run()
    uhr = setup.get_res()
    assert uhr.content == {"x": 742}


def test_404_err(tmp_path, godel_test_app, test_proxy):
    s2 = _Setup(tmp_path, ghandlers.GetMain, _404_URL)
    s2.run()
    uhr = s2.get_res()
    assert uhr.status == Statuses.SESSION_BROKEN


def test_a_202_challenge_is_a_failed_fetch(tmp_path, godel_test_app):
    class H(RequestSoupHandler):
        max_retries = 1

        def parse(self, soup: "BeautifulSoup"):
            raise AssertionError("a challenge reached parse")

        def is_session_broken(self, result: "int | Exception") -> bool:
            return False

    s = _Setup(tmp_path, H, _CHALLENGE_URL)
    s.run()
    uhr = s.get_res()
    assert uhr.status == Statuses.CONNECTION_ERROR
    assert uhr.content["e_msg"].endswith(str(HTTPStatus.ACCEPTED.value))


def test_url_params(godel_test_app):
    cm = ConnectionSession()

    out = cm.get_parsed_response(
        f"{test_app_default_address}/test_param",
        RequestJsonHandler(),
        params={"param": r'{"s":10}'},
    )
    assert out == {"s": 10}


def test_a_paced_handler_counts_refusals_but_not_gone_pages(tmp_path, godel_test_app):
    class Paced(RequestSoupHandler):
        pace = Pace(interval=0, wait=0)
        max_retries = 1

    route = pace.route_path("depot", NoProxy().routes[0])
    for url, level in [(_404_URL, 0), (_CHALLENGE_URL, 1)]:
        _Setup(tmp_path, Paced, url).run()
        assert pace.read_state(route).level == level


def test_a_url_refused_on_every_attempt_fails_and_stops_counting(
    tmp_path, godel_test_app
):
    class Paced(RequestSoupHandler):
        pace = Pace(interval=0, wait=0)
        max_retries = 2

    route = pace.route_path("depot", NoProxy().routes[0])
    setup = _Setup(tmp_path, Paced, _CHALLENGE_URL)
    setup.run()
    assert setup.get_res().status == Statuses.CONNECTION_ERROR
    state = pace.read_state(route)
    assert (state.level, state.aside) == (Paced.max_retries, [_CHALLENGE_URL])
    setup.run()
    assert pace.read_state(route).level == Paced.max_retries


class _TwoRoutes(NoProxy):
    @property
    def routes(self) -> list[str]:
        return ["proxy-a", "proxy-b"]


def test_a_session_moves_off_a_stopped_route_until_none_is_left(
    tmp_path, godel_test_app
):
    class Paced(RequestSoupHandler):
        proxy_cls = _TwoRoutes
        pace = Pace(interval=0, wait=0, levels=0)
        max_retries = 1

    depot = AswanDepot("depot", tmp_path)
    session = ConnectionSession(depot_path=depot.root, proxy_cls=_TwoRoutes)
    with pytest.raises(RouteStopped):
        session.consume(HandlingTask(Paced(), _CHALLENGE_URL))
    states = pace.route_states("depot").values()
    assert len(states) == len(_TwoRoutes().routes)
    assert all(state.stopped for state in states)


class _Answers:
    """A session answering every request with one status, counting the requests."""

    driver = None

    def __init__(self, status: int) -> None:
        self.status, self.requests = status, 0

    def start(self, proxy) -> None:
        pass

    def stop(self) -> None:
        pass

    def get_response_content(self, handler, url) -> int:
        self.requests += 1
        return self.status


@pytest.mark.parametrize("paced", [False, True])
def test_a_gone_page_is_asked_for_once(tmp_path, paced):
    class H(RequestSoupHandler):
        pace = Pace(interval=0, wait=0) if paced else None
        max_retries = 3

    cs = ConnectionSession(depot_path=AswanDepot("depot", tmp_path).root)
    cs.session = _Answers(HTTPStatus.NOT_FOUND)
    event, *_ = cs.consume(HandlingTask(H(), _404_URL))
    assert cs.session.requests == 1
    assert event.status == Statuses.CONNECTION_ERROR
