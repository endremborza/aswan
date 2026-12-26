from collections import defaultdict
from collections.abc import Collection, Iterable
from functools import partial

from sqlalchemy import func
from sqlalchemy.orm import Session
from sqlalchemy.sql import and_

from .constants import Statuses
from .models import CollEvent, RegEvent, SourceUrl


def add_urls(session: Session, handler: str, urls: Iterable[str], overwrite=False):
    url_set = set(urls)
    filter_q = and_(SourceUrl.url.in_(tuple(url_set)), SourceUrl.handler == handler)
    present = session.query(SourceUrl).filter(filter_q)
    _ud = dict(current_status=Statuses.TODO)
    if overwrite:
        present.update(_ud, synchronize_session="fetch")
    present_urls = set([s.url for s in present.all()])
    ps_url = partial(SourceUrl, handler=handler, **_ud)
    surls = [ps_url(url=url) for url in url_set if url not in present_urls]
    session.bulk_save_objects(surls)
    session.commit()


def update_sources(session: Session, handler: str, urls: Iterable[str], status):
    session.query(SourceUrl).filter(
        SourceUrl.handler == handler, SourceUrl.url.in_(urls)
    ).update({"current_status": status})


def get_next_batch(
    session: Session,
    size: int,
    to_processing=True,
    parser=list,
    handlers: Collection[str] | None = None,
) -> list[SourceUrl]:
    to_try = [Statuses.TODO, Statuses.SESSION_BROKEN]
    query = _of_handlers(
        session.query(SourceUrl).filter(SourceUrl.current_status.in_(to_try)), handlers
    )
    surls = query.limit(size).all()
    if to_processing:
        for surl in surls:
            surl.current_status = Statuses.PROCESSING
        session.commit()
    return parser(surls)


def get_grouped_surls(session: Session):
    return (
        session.query(SourceUrl.current_status, SourceUrl.handler, func.count())
        .group_by(SourceUrl.current_status, SourceUrl.handler)
        .all()
    )


def reset_surls(session: Session, statuses, handlers: Collection[str] | None = None):
    _of_handlers(
        session.query(SourceUrl).filter(SourceUrl.current_status.in_(tuple(statuses))),
        handlers,
    ).update({"current_status": Statuses.TODO}, synchronize_session="fetch")
    session.commit()


def _of_handlers(query, handlers: Collection[str] | None):
    """``query`` limited to ``handlers``; a depot's status carries the urls of every
    earlier run, including handlers the running project no longer registers."""
    if handlers is None:
        return query
    return query.filter(SourceUrl.handler.in_(tuple(handlers)))


def integrate_events(
    session: Session, events: Iterable[RegEvent | CollEvent], dump_dir=None
):
    reg_urls = defaultdict(list)
    latest: dict[tuple[str, str], CollEvent] = {}
    for event in events:
        if dump_dir:
            event.dump(dump_dir)
        if isinstance(event, RegEvent):
            reg_urls[(event.handler, event.overwrite)].append(event.url)
        elif isinstance(event, CollEvent):
            key = (event.handler, event.url)
            if key not in latest or event.recency >= latest[key].recency:
                latest[key] = event

    coll_urls = defaultdict(list)
    for event in latest.values():
        coll_urls[(event.handler, event.status)].append(event.url)

    # Registrations first: a batch can hold a whole replayed run, where a URL's
    # registration and collection both appear and the collection must win.
    for url_dic, fun in [(reg_urls, add_urls), (coll_urls, update_sources)]:
        for (handler, suff), urls in url_dic.items():
            fun(session, handler, urls, suff)
    session.commit()
