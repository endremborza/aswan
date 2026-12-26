"""Aswan's content-addressed object store, layered over `dirark.BlobStore`.

Workers stage raw bytes (keyed by blake2b checksum) and the main process packs
them into the depot's ark via `commit()` from `AswanDepot.save_current`. The
returned "name" is the blake2b checksum suffixed with a type extension; the
extension drives `read()` deserialization (json/str/bytes/pickle).
"""

import json
import pickle
from collections import defaultdict
from collections.abc import Callable, Iterable, Iterator
from pathlib import Path
from typing import Any

from dirark import BlobStore


class _Exts:
    txt = "txt"
    pkl = "pkl"
    blob = "blob"
    json = "json"


class ObjectStore:
    """Content-addressed blob store used by `AswanDepot`.

    Names returned by `dump_*` are `<blake2b_hex>.<ext>` and round-trip through
    the matching `read_*`. The underlying `BlobStore` deduplicates by content.
    """

    def __init__(self, root: Path | str) -> None:
        self.root_path = Path(root)
        self._blobs = BlobStore(self.root_path)

    def purge(self) -> None:
        self._blobs.purge()

    def commit(self) -> None:
        """Pack staged blobs into the ark. Call from main process only."""
        self._blobs.commit()

    def merge_from(self, other: "ObjectStore") -> None:
        self._blobs.merge_from(other._blobs)

    def push(self, remote: str) -> None:
        self._blobs.push(remote)

    def pull(self, remote: str) -> None:
        self._blobs.pull(remote)

    def dump(self, obj: list | dict | str | bytes) -> str:
        if type(obj).__name__ == "BeautifulSoup":
            obj = obj.encode("utf-8")
        if isinstance(obj, (list, dict)):
            return self.dump_json(obj)
        if isinstance(obj, str):
            return self.dump_str(obj)
        if isinstance(obj, bytes):
            return self.dump_bytes(obj)
        return self.dump_pickle(obj)

    def dump_json(self, obj: list | dict) -> str:
        return self.dump_str(json.dumps(obj), _Exts.json)

    def dump_str(self, s: str, ext: str | None = None) -> str:
        return self.dump_bytes(s.encode("utf-8"), ext or _Exts.txt)

    def dump_pickle(self, obj) -> str:
        return self.dump_bytes(pickle.dumps(obj), _Exts.pkl)

    def dump_bytes(self, buf: bytes, ext: str | None = None) -> str:
        checksum = self._blobs.write(buf)
        return f"{checksum}.{ext or _Exts.blob}"

    def read(self, name: str) -> Any:
        return _decode(name, self.read_bytes(name))

    def read_many(self, names: Iterable[str]) -> Iterator[tuple[str, Any]]:
        """Yield (name, object) once per distinct name, in the order the store
        holds them: each frame of the ark is decoded once, whatever the order of
        `names`. An unknown name raises KeyError before anything is yielded."""
        by_checksum: dict[str, list[str]] = defaultdict(list)
        for name in dict.fromkeys(names):
            by_checksum[_strip_ext(name)].append(name)
        for checksum, buf in self._blobs.read_many(by_checksum):
            for name in by_checksum[checksum]:
                yield name, _decode(name, buf)

    def read_json(self, name: str) -> list | dict:
        return _from_json(self.read_bytes(name))

    def read_str(self, name: str) -> str:
        return _from_str(self.read_bytes(name))

    def read_pickle(self, name: str) -> Any:
        return pickle.loads(self.read_bytes(name))

    def read_bytes(self, name: str) -> bytes:
        return self._blobs.read(_strip_ext(name))

    def has(self, name: str) -> bool:
        return self._blobs.has(_strip_ext(name))


def _strip_ext(name: str) -> str:
    return name.rsplit(".", 1)[0]


def _from_str(buf: bytes) -> str:
    return buf.decode("utf-8")


def _from_json(buf: bytes) -> list | dict:
    return json.loads(_from_str(buf))


_DECODERS: dict[str, Callable[[bytes], Any]] = {
    _Exts.blob: bytes,
    _Exts.txt: _from_str,
    _Exts.json: _from_json,
    _Exts.pkl: pickle.loads,
}


def _decode(name: str, buf: bytes) -> Any:
    return _DECODERS[name.rsplit(".", 1)[-1]](buf)
