import base64
import json
import logging
import random
import socket
import subprocess
import threading
import time
import zipfile
import zlib
from collections import Counter
from collections.abc import Iterator
from contextlib import AbstractContextManager, ExitStack, contextmanager, nullcontext
from dataclasses import dataclass
from functools import cached_property

from .constants import CONFIG_PATH, ONE_YEAR, STATE_PATH
from .exceptions import TunnelError
from .utils import replace_text

logger = logging.getLogger(__name__)

LOCALHOST = "127.0.0.1"
# below the ephemeral ports (Linux: 32768 up), where any program's listener may land
TUNNEL_PORTS = range(28000, 29000)
TUNNEL_START_SECS = 30
TUNNEL_CHECK_SECS = 5
TUNNEL_DIR = "tunnels"
SSH_ROUTE_PREFIX = "ssh-"
SSH_OPTIONS = (
    "-N",
    "-o",
    "ExitOnForwardFailure=yes",
    "-o",
    "BatchMode=yes",
    "-o",
    "ServerAliveInterval=30",
    "-o",
    "ServerAliveCountMax=3",
)


@dataclass
class ProxyAuth:
    user: str
    password: str


class ProxyBase:
    max_at_once = None
    expiration_secs = ONE_YEAR

    prefix = "http"
    port_no = 80

    def __init__(self):
        name = type(self).__name__
        self.res_id = f"proxy-{name}"
        self.requirements: dict[str, int] = {self.res_id: 1} if self.max_at_once else {}
        self.needs_auth = self.get_creds() is not None

    @cached_property
    def host(self) -> str | None:
        """A host of the list, loaded (and refreshed once expired) on first use."""
        return random.choice(self._hosts)

    @cached_property
    def _hosts(self) -> list:
        self._update_hosts()
        return json.loads(self._get_path().read_text()) or [None]

    def get_creds(self) -> "ProxyAuth | None":
        """if authentication is needed"""
        pass

    @property
    def routes(self) -> list[str]:
        """The exits of this proxy, each paced on its own; a worker takes one."""
        return [self.res_id]

    def take_route(self, route: str) -> None:
        """Send this worker's requests out on ``route``, one of :attr:`routes`."""

    def connect(self) -> AbstractContextManager:
        """Held open by a project's run around its scheduler: the routes its
        workers reach the proxy by."""
        return nullcontext()

    def set_new_host(self):
        self.host = random.choice(self._hosts)
        return self.host

    def get_requests_dict(self):
        auth = self.get_creds()
        suffix = f"{self.host}:{self.port_no}"
        if auth is None:
            constring = f"{self.prefix}://{suffix}"
        else:
            constring = f"{self.prefix}://{auth.user}:{auth.password}@{suffix}"
        return {"http": constring, "https": constring}

    def get_chrome_options(self):
        return get_chrome_options(
            host=self.host,
            auth=self.get_creds(),
            prefix=self.prefix,
            port_no=self.port_no,
        )

    def _load_host_list(self) -> list:
        return []

    def _update_hosts(self):
        ppath = self._get_path()
        try:
            expired = (time.time() - ppath.lstat().st_mtime) > self.expiration_secs
        except FileNotFoundError:
            expired = True

        if expired:
            replace_text(ppath, json.dumps(self._load_host_list()))

    def _get_path(self):
        file_path = CONFIG_PATH / f"{type(self).__name__}-hosts.json"
        file_path.parent.mkdir(exist_ok=True, parents=True)
        return file_path


class NoProxy(ProxyBase):
    def get_chrome_options(self):
        from selenium.webdriver import ChromeOptions

        return ChromeOptions()

    def get_requests_dict(self):
        return {}


DEFAULT_PROXY = NoProxy


class SshTunnel(ProxyBase):
    """SOCKS proxies through ``ssh -D``, one to each host of ``ssh_hosts``: hosts
    ssh reaches without a prompt (``~/.ssh/config``, a key ssh finds by itself).

    Each host is a route of its own (:mod:`aswan.pace`), listening on a port of
    ``TUNNEL_PORTS`` derived from its name, so every worker process finds it. A
    worker sends its requests through the host whose route it took, and as many
    workers run at once as there are hosts, and two hosts whose ports coincide
    raise :class:`TunnelError`. A run opens each tunnel whose port does not already
    listen, starts ssh again whenever the port stops listening, and closes what it
    opened. ssh's messages go to a log per host under ``STATE_PATH``. Requests
    need PySocks (the ``socks`` extra).
    """

    ssh_hosts: tuple[str, ...] = ()
    prefix = "socks5h"

    def __init__(self):
        ports = Counter(map(tunnel_port, self.ssh_hosts))
        if shared := [h for h in self.ssh_hosts if ports[tunnel_port(h)] > 1]:
            raise TunnelError(f"ssh hosts share a tunnel port: {shared}")
        self.max_at_once = len(self.ssh_hosts)
        super().__init__()

    @property
    def routes(self) -> list[str]:
        return [f"{SSH_ROUTE_PREFIX}{host}" for host in self.ssh_hosts]

    def take_route(self, route: str) -> None:
        self.host = route.removeprefix(SSH_ROUTE_PREFIX)

    @property
    def port_no(self) -> int:
        return tunnel_port(self.host)

    @cached_property
    def _hosts(self) -> list:
        return list(self.ssh_hosts)

    def set_new_host(self):
        return self.host

    def get_requests_dict(self):
        address = f"{self.prefix}://{LOCALHOST}:{self.port_no}"
        return {"http": address, "https": address}

    def get_chrome_options(self):
        return get_chrome_options(LOCALHOST, self.port_no, prefix="socks5")

    @contextmanager
    def connect(self) -> Iterator[None]:
        with ExitStack() as tunnels:
            for host in self.ssh_hosts:
                tunnels.enter_context(_tunnel(host))
            yield


def tunnel_port(ssh_host: str) -> int:
    return TUNNEL_PORTS[zlib.crc32(ssh_host.encode()) % len(TUNNEL_PORTS)]


@contextmanager
def _tunnel(ssh_host: str) -> Iterator[None]:
    """The tunnel to ``ssh_host`` while the context is open: a listener found on
    its port is used as it is, and whenever the port stops listening, ssh starts
    again. Only an ssh started here is closed."""
    port = tunnel_port(ssh_host)
    ssh = None if listening(port) else _start_ssh(ssh_host, port)
    done = threading.Event()

    def keep() -> None:
        nonlocal ssh
        while not done.wait(TUNNEL_CHECK_SECS):
            if listening(port):
                continue
            logger.warning("tunnel to %s on port %s is down", ssh_host, port)
            _stop(ssh)
            try:
                ssh = _start_ssh(ssh_host, port)
            except TunnelError as e:
                ssh = None
                logger.error("%s", e)

    keeper = threading.Thread(
        target=keep, name=f"{SSH_ROUTE_PREFIX}{ssh_host}", daemon=True
    )
    keeper.start()
    try:
        yield
    finally:
        done.set()
        keeper.join()
        _stop(ssh)


def _stop(ssh: subprocess.Popen | None) -> None:
    if ssh is not None and ssh.poll() is None:
        ssh.terminate()
        ssh.wait()


def _start_ssh(ssh_host: str, port: int) -> subprocess.Popen:
    log = STATE_PATH / TUNNEL_DIR / f"{ssh_host}.log"
    log.parent.mkdir(parents=True, exist_ok=True)
    with log.open("w") as err:
        ssh = subprocess.Popen(
            ["ssh", *SSH_OPTIONS, "-D", f"{LOCALHOST}:{port}", ssh_host],
            stdin=subprocess.DEVNULL,
            stdout=subprocess.DEVNULL,
            stderr=err,
            start_new_session=True,
        )
    deadline = time.monotonic() + TUNNEL_START_SECS
    while not listening(port):
        if ssh.poll() is not None:
            raise TunnelError(
                f"ssh {ssh_host} exited {ssh.returncode}: " + log.read_text().strip()
            )
        if time.monotonic() > deadline:
            ssh.terminate()
            raise TunnelError(f"ssh {ssh_host}: port {port} silent")
        time.sleep(0.2)
    logger.info("ssh tunnel to %s on port %s", ssh_host, port)
    return ssh


def listening(port: int) -> bool:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        return s.connect_ex((LOCALHOST, port)) == 0


manifest_json = """
{
    "version": "1.0.0",
    "manifest_version": 2,
    "name": "Chrome Proxy",
    "permissions": [
        "proxy",
        "tabs",
        "unlimitedStorage",
        "storage",
        "<all_urls>",
        "webRequest",
        "webRequestBlocking"
    ],
    "background": {
        "scripts": ["background.js"]
    },
    "minimum_chrome_version":"22.0.0"
}
"""

background_js = """
var config = {
        mode: "fixed_servers",
        rules: {
        singleProxy: {
            scheme: "http",
            host: "%s",
            port: parseInt(%s)
        },
        bypassList: ["localhost"]
        }
    };

chrome.proxy.settings.set({value: config, scope: "regular"}, function() {});

function callbackFn(details) {
    return {
        authCredentials: {
            username: "%s",
            password: "%s"
        }
    };
}

chrome.webRequest.onAuthRequired.addListener(
            callbackFn,
            {urls: ["<all_urls>"]},
            ['blocking']
);
"""


def get_chrome_options(host, port_no, auth: "ProxyAuth | None" = None, prefix="http"):
    from selenium import webdriver

    chrome_options = webdriver.ChromeOptions()
    if auth is None:
        chrome_options.add_argument(f"--proxy-server={prefix}://{host}:{port_no}")
        chrome_options.add_argument(
            f'--host-resolver-rules="MAP * ~NOTFOUND , EXCLUDE {host}"'
        )
    else:
        ext_file = CONFIG_PATH / "proxy-exts" / f"{host}.zip"
        ext_file.parent.mkdir(exist_ok=True, parents=True)
        with zipfile.ZipFile(ext_file, "w") as zp:
            zp.writestr("manifest.json", manifest_json)
            zp.writestr(
                "background.js",
                background_js % (host, port_no, auth.user, auth.password),
            )
        chrome_options.add_encoded_extension(
            base64.b64encode(ext_file.read_bytes()).decode("UTF-8")
        )
    return chrome_options
