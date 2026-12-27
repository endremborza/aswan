## v1.1.0

- **Breaking:** requires `dirark>=1.1.0,<1.2` and `atqo>=3.0,<3.1`. A depot written by aswan 1.0 keeps a format-1 ark, which now raises `dirark.ArkFormatError`: run `dirark migrate <depot>/object-store/ark` before opening it.
- **Breaking:** a request handler's fetch delivers content only on `CONTENT_STATUSES` (200, 203). Any other status, a bot challenge's 202 or a bodiless 204 included, is a failed attempt that reports its status.
- **Breaking:** a 404 or 410 that neither `is_refusal` nor `is_session_broken` claims fails at once as a connection error instead of being retried `max_retries` times. `RequestHandler.is_session_broken` treats every `GONE_STATUSES` status as not breaking the session, not only 404.
- **Breaking:** the handler hooks `get_sleep_time` and `get_retry_sleep_time` are gone: pacing is `Pace`, and the session no longer sleeps between attempts.
- **Breaking:** `ObjectStore.read_json`, `read_str` and `read_pickle` are gone: `read(name)` decodes by extension.
- **Breaking:** `Project(max_in_parallel=)` is keyword-only; it caps URLs in flight across all handlers. `get_session_slot` takes a new required argument.
- Handlers can pace their requests per route (`Pace`): spacing that holds and slows at refusals, steps back down after answered streaks, and stops the route with an alert at its slowest level. `run()` raises `RouteStopped` when every route of a paced handler's proxy has stopped, and `aswan pace <depot> --resume` lifts the stops. A paced URL refused on every attempt is a connection error and is set aside on its route. `is_refusal` and `handler.throttle` are available to handlers.
- Route state lives under `$XDG_STATE_HOME/aswan`, keyed by depot name, and is shared across workers and runs; the config directory follows `XDG_CONFIG_HOME`.
- Constructing a `Project`, an `AswanDepot` or a proxy creates nothing on disk, and reading a depot never writes to it.
- New: `SshTunnel` proxies (SOCKS through `ssh -D`, one route per host, the `socks` extra), with `ProxyBase.routes`, `take_route` and `connect()`, and the `RouteStopped` and `TunnelError` exceptions. Tunnels are kept alive by port, and hosts whose ports coincide are refused.
- New: `AswanDepot.read_contents` and `ObjectStore.read_many` read a batch of events' content in store order, decoding each ark frame once.
- `get_handler_events` selects by handler and status from the event file names, so it skips other events without reading them, and returns the most recent run first. `ParsedCollectionEvent.timestamp` is now public (was `_time`).
- A run holds each proxy's `connect()` open until the scheduler has finished or stopped its workers, and cleans the scheduler up on any exception. Batches and resets are limited to the project's registered handlers.
- The current run's SQLite connection waits out other connections' locks (`DB_BUSY_TIMEOUT_SECS`), and `purge` closes the db first so a network file system can delete the directory. `pull` creates the depot root itself, and the proxy host list is replaced atomically.
- Handler hooks (`parse`, `handle_driver`, `start_session`, `is_session_broken`, `pre_parse`) declare return types, and `test_urls` is an `Iterable`.

---

## v1.0.1

tighten reqs

---

## v1.0.0

- **Breaking:** requires Python ≥3.12 (previously ≥3.10).
- **Breaking:** core install is now minimal — BeautifulSoup, Selenium, Flask/Flask-CORS and PyYAML moved behind the new `soup`, `browser`, `relay` and `legacy` extras; the `remote` extra and its zimmauth dependency are gone.
- **Breaking:** remote push/pull now sync over `rsync` and dirark's object-store protocol instead of fabric/zimmauth; set `ASWAN_REMOTE` to an rsync-reachable path instead of configuring `ASWAN_AUTH_HEX`/`ASWAN_AUTH_PASS`.
- **Breaking:** depot storage format changed (content-addressed object store via dirark's BlobStore, flat `status.sqlite.zip` + `status-runs.json` instead of the status DAG); convert existing depots with the new `aswan migrate <legacy> <target>` command.
- **Breaking:** the CLI dashboard is now invoked as `aswan monitor <project>` instead of `aswan <project>`.
- **Breaking:** `WebExtHandler` is renamed to `RelayHandler` (`[webext]` extra → `[relay]`, `WE_*` constants → `RELAY_*`), with no backward-compatible alias.
- **Breaking:** `Project.run`/`continue_run` dropped the `force_sync` parameter and `Project()` dropped `distributed_api`; added `stall_timeout`/`task_timeout` to bound hung runs.
- **Breaking:** re-registering a URL the depot has already collected is now a no-op even if it previously failed; pass `overwrite=True` to force a refetch.
- **Breaking:** `aswan.utils.get_url_root` removed.
- Added `aswan migrate` to convert pre-1.0 depots into the current format: resumable, merges several legacy copies into one target, and reports any run it couldn't bring over.
- Fixed browser sessions leaking chromedriver/chrome processes by calling `driver.quit()` instead of `.close()`.
- Fixed status replay so a URL's collection always wins over its own registration in the same batch, and a session-broken result always loses a same-second tie to its retry.
- Fixed stalls under heavy parallel load: workers no longer write the current-run SQLite directly, avoiding contention when many workers finish at once.
