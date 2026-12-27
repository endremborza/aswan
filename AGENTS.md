# aswan

Parallel web data collection framework. Pulls URLs through a pool of worker actors, parses responses into structured events, and stores results in a versioned, content-addressed depot that supports replay, merge, and remote sync.

## Where to look

- `aswan/project.py` — `Project`, the user-facing orchestrator. Owns the `AswanDepot`, registers handlers, spins up the atqo `Scheduler` (with `max_in_parallel`, a resource every session slot takes one unit of), drives `run` / `continue_run` / `commit_current_run`, and holds the proxies' `connect()` open until the scheduler has finished or stopped its workers.
- `aswan/url_handler.py` — `UrlHandlerBase` + the request/browser/json/soup/relay subclasses users override.
- `aswan/pace.py` — `Pace` (a handler's pacing policy), `Throttle` (a route's shared state: a JSON file per depot and route under `STATE_PATH`, read and written under an flock by every worker) and `claim` (a worker's hold on a route, an flock held while the worker lives). The session claims a route of its proxy, gives each worker's handler copy that route's throttle, gates every attempt through `before_request`, and counts answers and refusals; a turn is taken when it comes, a refusal of a request sent before the last climb is not counted, a URL refused on every attempt fails as a connection error and is set aside (its refusals not counted until it is answered), and a counted refusal at the top level stops the route, alerts and raises `RouteStopped`, on which the session moves to another live route, or, with none left, lets it end the run.
- `aswan/security.py` — `ProxyBase` (hosts, routes, requests and Chrome settings, and `connect()`, the context a run holds open around its scheduler) and `SshTunnel`, SOCKS proxies through `ssh -D` to each of its hosts, one route per host on a port derived from the host name (hosts whose ports coincide are refused), started and kept alive by the run's main process, which uses a listener it finds on the port and starts ssh again whenever the port stops listening.
- `aswan/connection_session.py` — `ConnectionSession(ActorBase)`: the worker that lives in each subprocess. `get_session_slot` builds one `atqo.ActorSlot` per handler — one shared `ConnectionSession` class backing many slots, each with its own init kwargs and resource profile.
- `aswan/depot/base.py` — `AswanDepot` (status, runs, `merge`, `push` / `pull`, `read_contents`: a batch of events with their contents, in store order), `Current`, `Status`, `Run`. The depot is filesystem-only: SQLite for status, zipped blobs for events, content-addressed files for objects.
- `aswan/depot/sync.py` — push/pull: runs and status files via `rsync --ignore-existing`, the object store's ark via dirark's index-first `push_ark` / `pull_ark`. Linux-only by design.
- `aswan/object_store.py` — content-addressed blob storage. A thin wrapper over `dirark.BlobStore`: `dump_*` returns `<blake2b>.<ext>`, `read` / `read_many` decode by extension (`read_many` in store order, each ark frame decoded once), `commit()` packs staging into the depot's ark (called from `AswanDepot.save_current`), `push` / `pull` sync the ark.
- `aswan/metadata_handling.py` — SQLAlchemy ORM operations on the source-URL status table.
- `aswan/models.py` — `SourceUrl`, `RegEvent`, `CollEvent` dataclasses + on-disk dump/load (filename-encoded metadata, joined-bytes blob body).
- `aswan/legacy.py` — `migrate_depot`, behind `aswan migrate`: copies a pre-1.0 depot's runs (and its `current-run`'s events, as one more run) into a current depot, re-storing each object from its zip file under `object-store/<xx>/` and rewriting the event's `output_file`. Skips run ids the target holds (resume, live pulls, merging copies); a run with a missing object is reported, not written. Object reads run in a thread pool: the legacy store is one small file per object, usually on NFS.
- `aswan/simplified_functions.py` — `get_soup`, `get_json`, `run_simple_project` for one-off use without subclassing.
- `aswan/_relay_session.py` — `RelaySession`, the external-fetch bridge. Per url: issue `make_command(url)`, await the worker's POST on the `[relay]` HTTP port (Flask in a worker thread) for at most `relay_timeout` seconds, then issue `make_followup(response)`. Pull-based workers poll `GET /url`. A response that lands after an attempt timed out answers the next attempt.
- `aswan/cli.py` — the `aswan` console script, typed handlers dispatched by protocli: `monitor` (the dashboard; depot names complete from `depot_root()`), `migrate` and `pace` (every route's pace; `--resume` lifts a depot's stops). `aswan --help-all` prints every usage.
- `aswan/monitor_app.py` — Dash dashboard (`[monitor]` extra).
- `conftest.py` — function-scoped `test_depot` / `test_project` (under `tmp_path`), session-scoped `godel_test_app` / `test_proxy` servers, and the autouse `_own_state`, which points `XDG_STATE_HOME`, `XDG_CONFIG_HOME` (so the worker processes a test starts too) and the alert command away from the user's.
- `aswan/tests/helpers.py` — `get_cev`, `seed_run`, `statuses` for building and inspecting real depots in tests.
- `aswan/tests/godel_src/` — the integration test fixture: a Flask app serving fake Wikipedia pages, plus handlers exercising every code path. `tests/integration/test_godel.py` is the end-to-end test: test run, real runs, commits, push/pull to a local remote and a replica's replayed status.

## Dependencies (sibling libraries)

These live next to aswan in the user's workspace at `../atqo` and `../dirark` and are co-developed. They primarily exist to serve aswan, so improvements that conceptually belong in those libraries (new primitives, API ergonomics, bug fixes) **should be made there directly**, not patched around in aswan. Read their source when changing any API surface aswan consumes.

- `../atqo` — async task queue orchestrator. aswan uses `ActorBase`, `ActorSlot`, `Scheduler`, `SchedulerTask`, `MultiProcAPI`. `ActorSlot` lets one actor class back multiple resource profiles, so aswan registers one slot per handler instead of minting a subclass each.
- `../dirark` — content-addressed directory archival (tar.zst + SQLite index, blake2b-keyed, index-first rsync sync). Used at runtime via `dirark.BlobStore`, which backs `aswan.ObjectStore`.

## Architecture in one sentence

`Project` → `AswanDepot` → (`Current` over SQLite + filesystem events, `ObjectStore` backed by `dirark.BlobStore`, immutable `runs/`); workers are one shared, pickled `ConnectionSession` class dispatched by atqo's `Scheduler` to `MultiProcAPI` subprocesses, each opening its own depot handle.

## Status model

Flat — no DAG. A `Status` is just a list of integrated run IDs; the full materialized view lives in `status.sqlite.zip` + `status-runs.json` at the depot root. `get_complete_status()` reconciles missing runs by replaying their events into a temp SQLite (per run: registrations first, then each URL's latest collection), then re-zips; without the zip every run is replayed. A migrated pre-1.0 depot carries no status: its DAG artifacts (`status-cache.pkl`, `statuses/`) are left behind and the first `get_complete_status()` replays every run.

A test run is marked in `current-run/context.json` (`Run.is_test`): `save_current` refuses it and the next `set_as_current` discards it.

## Running

```bash
uv run pytest                          # unit + integration
uv run pytest aswan/tests/unit         # unit only
branb test                             # coverage-reported test (configured in pyproject)
```

Integration tests spin up Flask subprocesses (test app + test proxy) and a multi-process scheduler; they need the ports `test_app_default_port` (`godel_src/app.py`), `proxy_port` (`tests/proxy_src.py`) and `RELAY_PORT` (`constants.py`) free, plus `rsync` and Chrome.

Optional extras: `[relay]` (Flask + flask-cors), `[soup]` (bs4), `[browser]` (selenium), `[monitor]` (dash), `[legacy]` (pyyaml, for `migrate`), `[socks]` (PySocks, for `SshTunnel`), `[test]` (branthebuilder, pytest-timeout).

## Conventions

- The Python `pyproject.toml` requires, type hints everywhere, `uv` for env, `ruff` for format.
- Dependencies kept deliberately small — see `pyproject.toml`. Heavy/optional features (selenium, flask, dash, beautifulsoup) live in extras and are imported lazily inside the modules that need them.
- No `pyyaml`, `structlog`, `html5lib`, `typer`, `fabric`, `zimmauth` in the core dep tree.
- Tests do not mock the depot — they construct real depots under `tmp_path`.
- **A migration lives for one release.** The release that changes a stored format ships the migration from the format before it, in a module and a command of its own that no read or write path imports; the library's next release deletes them. PyPI keeps the release that has it, so the migration still runs pinned (`uvx --from 'aswan[legacy]==<that version>' aswan migrate <old> <new>`), and the error refusing the old format names that pinned command.
- No notebooks: worked examples live in README.md.

## Known sharp edges

- Only the main process writes `current-run/db.sqlite`: workers dump events and stage objects, and their results ride back through the scheduler for `Current.apply_events`. `Current.setup()` disposes the previous engine because the db file may have been replaced (purge, status extract) under its pooled connections.
- Status replay applies missing runs in run-start order on top of the stored status, so a run older than ones already integrated (e.g. pulled late from another machine) overwrites their statuses for the URLs they share.
- Two machines pushing to one remote at the same moment can claim the same fresh ark tar (dirark `push_ark` is not atomic).
