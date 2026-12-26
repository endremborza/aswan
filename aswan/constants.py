import os
from pathlib import Path

HEADERS = {
    "Accept": "text/html,application/xhtml+xml,"
    "application/xml;q=0.9,image/webp,*/*;q=0.8",
    "Accept-Encoding": "gzip, deflate, br",
    "Accept-Language": "en-US,en;q=0.5",
    "Cache-Control": "max-age=0",
    "Connection": "keep-alive",
    "Upgrade-Insecure-Requests": "1",
    "User-Agent": "Mozilla/5.0 (X11; Ubuntu; Linux x86_64; rv:76.0)"
    " Gecko/20100101 Firefox/76.0",
}


DEPOT_ROOT_ENV_VAR = "ASWAN_DEPOT_ROOT"
REMOTE_ENV_VAR = "ASWAN_REMOTE"
DEFAULT_DEPOT_ROOT = Path.home() / "aswan-depots"
CONFIG_PATH = (
    Path(os.environ.get("XDG_CONFIG_HOME") or Path.home() / ".config") / "aswan"
)
STATE_PATH = (
    Path(os.environ.get("XDG_STATE_HOME") or Path.home() / ".local" / "state") / "aswan"
)
ALERT_ENV_VAR = "ASWAN_ALERT_COMMAND"


ONE_MINUTE = 60
ONE_HOUR = ONE_MINUTE * 60
ONE_DAY = ONE_HOUR * 24
ONE_WEEK = ONE_DAY * 7
ONE_YEAR = ONE_DAY * 365


class Statuses:
    TODO = "todo"
    PROCESSING = "processing"
    PROCESSED = "D"
    CACHE_LOADED = "CL"
    PARSING_ERROR = "PE"
    CONNECTION_ERROR = "CE"
    SESSION_BROKEN = "SB"


SUCCESS_STATUSES = [Statuses.PROCESSED, Statuses.CACHE_LOADED]

RELAY_PORT = 5500
RELAY_URL_ROUTE = "url"
RELAY_CONTENT_K = "content"
RELAY_URL_K = "url"
RELAY_REG_K = "register"
