"""
catalog.py:

In-memory catalog of F Prime data products found among files downlinked into YAMCS, for the F´ Data Products page.

Products are detected by sniffing the data product header (including its CRC) through fprime-gds's
DataProductDecoder.decode_header() and listed with their container (resolved through the topology dictionary) and
header time stamp. Decoding runs on one daemon worker thread fed by a bounded queue, either on request or
automatically when the auto-decode flag is set, and writes <ContainerShortName>_<sec:08d>_<usec:08d>.json (the name
`fprime-dp decode --rename-id` produces; the full container name replaces a short name that several containers
share, Dp_<id:08d> the name of a container the dictionary lacks). Publishing the JSON (to a YAMCS bucket) is delegated to a `publisher`
callable so this module stays free of YAMCS client code.

The catalog lists nothing when the dictionary has no data product containers (`enabled` is False).

Licensed under the Apache License, Version 2.0 (the "License"); see http://www.apache.org/licenses/LICENSE-2.0
"""
import collections
import dataclasses
import datetime
import enum
import hashlib
import json
import os
import pathlib
import queue
import threading
from typing import Callable, Optional

from fprime_gds.common.dp.common import ChecksumConfig, get_dp_header_type
from fprime_gds.common.dp.decoder import CRCError, DataProductDecoder
from fprime_gds.common.models.serialize.type_exceptions import DeserializeException

from .logging import logger

CATALOG_LIMIT = 1000
QUEUE_LIMIT = 64


def dp_container_short_name(container) -> str:
    """Last component of a container's fully qualified name, e.g. Ref.dpDemo.DpDemoContainer -> DpDemoContainer"""
    return container.get_name().split(".")[-1]


def dp_json_filename(short_name: str, seconds: int, microseconds: int) -> str:
    """<ContainerShortName>_<sec:08d>_<usec:08d>.json, the %08 padding of DpWriter's DP_FILENAME_FORMAT"""
    return f"{short_name}_{seconds:08d}_{microseconds:08d}.json"


def unknown_container_name(container_id: int) -> str:
    """Stands in for the container name of an ID the dictionary lacks: Dp_<id:08d>, as in DpWriter file names"""
    return f"Dp_{container_id:08d}"


class DecodeQueueFull(Exception):
    """The bounded decode queue is full; the request was not queued"""


class UnknownProduct(KeyError):
    """No product of that name in the catalog"""


class DecodeState(str, enum.Enum):
    """Decode state of a listed product (distinct from the header's Fw.DpState)"""

    DETECTED = "DETECTED"
    QUEUED = "QUEUED"
    DECODING = "DECODING"
    DECODED = "DECODED"
    FAILED = "FAILED"
    DUPLICATE = "DUPLICATE"  # same product as another listed object; its JSON serves both


ACTIVE_STATES = (DecodeState.QUEUED, DecodeState.DECODING)


@dataclasses.dataclass
class DpEntry:
    """One detected data product"""

    name: str
    path: pathlib.Path
    container_id: int
    container: Optional[str]
    short_name: Optional[str]
    priority: int
    proc_types: int
    dp_state: str
    time_seconds: int
    time_microseconds: int
    time_base: int
    time_context: int
    data_size: int
    file_size: int
    received: str
    json_name: str
    state: DecodeState = DecodeState.DETECTED
    error: Optional[str] = None
    generation: int = 0
    incomplete: bool = False  # shorter than the header's DataSize: never decodable

    def to_dict(self) -> dict:
        """Representation published in catalog.json"""
        return {
            "name": self.name,
            "container_id": self.container_id,
            "container": self.container,
            "short_name": self.short_name,
            "priority": self.priority,
            "proc_types": self.proc_types,
            "dp_state": self.dp_state,
            "time": {
                "base": self.time_base,
                "context": self.time_context,
                "seconds": self.time_seconds,
                "microseconds": self.time_microseconds,
            },
            "data_size": self.data_size,
            "file_size": self.file_size,
            "received": self.received,
            "state": self.state.value,
            "json_name": self.json_name,
            "error": self.error,
            "incomplete": self.incomplete,
        }


def utc_iso(value=None) -> str:
    """ISO-8601 UTC string for a datetime or POSIX timestamp (now when None)"""
    if value is None:
        value = datetime.datetime.now(datetime.timezone.utc)
    elif not isinstance(value, datetime.datetime):
        value = datetime.datetime.fromtimestamp(float(value), datetime.timezone.utc)
    elif value.tzinfo is None:
        value = value.replace(tzinfo=datetime.timezone.utc)
    return value.astimezone(datetime.timezone.utc).isoformat()


class DataProductCatalog:
    """Bounded catalog of data products plus a single decode worker. Thread-safe.

    `directory` is a private working directory: product bytes are staged under <directory>/objects/<sha256 of the
    object name> for the decoder and the decoded JSON is written to <directory>/decoded/<json_name>; both names are
    built here, never taken from the downlinked object. `publisher(json_name, path)` is called (on
    the worker thread) with every freshly written JSON; an exception from it marks the product FAILED.
    `unpublisher(json_name)` is called when a decoded product leaves the catalog. The objects/ and decoded/
    sub-directories belong to the catalog: remove_unowned_files() empties them of what no listed product owns.
    """

    def __init__(self, dictionaries, directory: pathlib.Path, publisher: Optional[Callable] = None,
                 catalog_limit: int = CATALOG_LIMIT, queue_limit: int = QUEUE_LIMIT,
                 unpublisher: Optional[Callable] = None):
        self._dictionaries = dictionaries
        self.directory = pathlib.Path(directory)
        self.objects_dir = self.directory / "objects"
        self.json_dir = self.directory / "decoded"
        self._publisher = publisher
        self._unpublisher = unpublisher
        self._generation = 0  # catalog-wide, so a stale queue item never matches a re-created entry
        self._failed_path = self.directory / "failed.json"  # decode failures survive a processor restart
        self._failed = self._load_failed()
        self._catalog_limit = catalog_limit
        self._entries: "collections.OrderedDict[str, DpEntry]" = collections.OrderedDict()
        self._json_owner: dict = {}  # JSON basename -> entry name, live entries only
        self._lock = threading.Lock()
        self._queue: queue.Queue = queue.Queue(maxsize=queue_limit)
        self._auto_decode = False
        self._worker = None
        self._enabled = False
        self._header_size = 0
        self._revision = 0
        self._ambiguous_short_names = set()
        try:
            if dictionaries is not None and bool(dictionaries.dp_container_id):
                self._header_size = get_dp_header_type()().getMaxSize()
                short_names = collections.Counter(
                    dp_container_short_name(container) for container in dictionaries.dp_container_id.values())
                self._ambiguous_short_names = {name for name, count in short_names.items() if count > 1}
                self._enabled = True
        except Exception as exc:
            logger.warning("Data products disabled, header type not available: %s", exc)
            self._enabled = False

    @property
    def enabled(self) -> bool:
        return self._enabled

    @property
    def header_size(self) -> int:
        """Size of a data product header: no smaller object can be a data product"""
        return self._header_size

    @property
    def auto_decode(self) -> bool:
        return self._auto_decode

    @property
    def revision(self) -> int:
        """Incremented on every visible change; lets the publisher skip unchanged snapshots"""
        with self._lock:
            return self._revision

    def _changed_locked(self):
        self._revision += 1
        self._sync_failed_locked()

    def _load_failed(self) -> dict:
        try:
            with open(self._failed_path, "r", encoding="utf-8") as handle:
                loaded = json.load(handle)
        except (OSError, ValueError):
            return {}
        if not isinstance(loaded, dict):
            return {}
        # The file is only ever written here, but a damaged or foreign one must not stop the service
        return {name: {"error": value["error"], "file_size": value["file_size"]}
                for name, value in loaded.items()
                if isinstance(value, dict) and isinstance(value.get("error"), str)
                and isinstance(value.get("file_size"), int)}

    def _sync_failed_locked(self):
        """Keep failed.json equal to the FAILED entries (an entry that left FAILED, or the catalog, is dropped)"""
        failed = dict(self._failed)
        for name, entry in self._entries.items():
            if entry.state == DecodeState.FAILED:
                failed[name] = {"error": entry.error, "file_size": entry.file_size}
            else:
                failed.pop(name, None)
        if failed != self._failed:
            self._failed = failed
            try:
                self.directory.mkdir(parents=True, exist_ok=True)
                tmp = self._failed_path.with_suffix(".tmp")
                with open(tmp, "w", encoding="utf-8") as handle:
                    json.dump(failed, handle)
                os.replace(tmp, self._failed_path)
            except OSError as exc:
                logger.warning("Writing %s failed: %s", self._failed_path, exc)

    # ------------------------------------------------------------------ detection

    def local_path(self, name: str) -> pathlib.Path:
        """Staged copy of a downlinked object: a hash of its full name, so distinct objects never share a file and
        no part of the (spacecraft-chosen) name reaches the file system"""
        parts = [part for part in pathlib.PurePosixPath(name).parts if part not in ("", "/", ".")]
        if not parts or ".." in parts:
            raise ValueError(f"unsafe object name {name!r}")
        return self.objects_dir / hashlib.sha256(name.encode("utf-8", "surrogatepass")).hexdigest()

    def consider(self, name: str, data: bytes, received: Optional[str] = None, from_scan: bool = False,
                 existing_json: Optional[Callable[[str], Optional[bytes]]] = None) -> bool:
        """Sniff a complete downlinked object and list it when it is a data product. Returns True when listed.

        Args:
            name: object name in the downlink bucket
            data: complete object content
            received: ISO time the object was received (now when None)
            from_scan: True for the startup scan, which may reuse an existing decoded JSON
            existing_json: callable returning the bytes of an already published JSON of that name, or None
        """
        if not self._enabled:
            return False
        if len(data) < self._header_size:
            self._forget_not_product(name)
            return False
        try:
            path = self.local_path(name)
        except ValueError as exc:
            logger.warning("Ignoring object: %s", exc)
            return False
        try:
            self.objects_dir.mkdir(parents=True, exist_ok=True)
            tmp_path = path.with_name(path.name + ".tmp")
            with open(tmp_path, "wb") as file_handle:
                file_handle.write(data)
            os.replace(tmp_path, path)
        except OSError as exc:
            logger.warning("Cannot stage %s in %s: %s", name, self.directory, exc)
            return False
        header = self._sniff(path)
        if header is None:
            self._remove(path)
            self._forget_not_product(name)
            return False
        container_id = header["Id"]["value"]
        container = self._dictionaries.dp_container_id.get(container_id)
        short_name = dp_container_short_name(container) if container is not None else None
        time = header["Time"]
        seconds, microseconds = time["seconds"], time["microseconds"]
        data_size = header["DataSize"]["value"]
        # The JSON name is built from validated header fields only and is unique per container and time: a short
        # name shared by several containers is replaced by the full name, an unknown container by Dp_<id>
        if short_name is None:
            json_stem = unknown_container_name(container_id)
        elif short_name in self._ambiguous_short_names:
            json_stem = container.get_name()
        else:
            json_stem = short_name
        json_name = dp_json_filename(json_stem, seconds, microseconds)
        entry = DpEntry(
            name=name,
            path=path,
            container_id=container_id,
            container=container.get_name() if container is not None else None,
            short_name=short_name,
            priority=header["Priority"]["value"],
            proc_types=header["ProcTypes"]["value"],
            dp_state=str(header["DpState"]["value"]),
            time_seconds=seconds,
            time_microseconds=microseconds,
            time_base=time["base"],
            time_context=time["context"],
            data_size=data_size,
            file_size=len(data),
            received=received or utc_iso(),
            json_name=json_name,
        )
        incomplete = self._header_size + data_size + ChecksumConfig.CHECKSUM_LEN > len(data)
        if incomplete:
            entry.incomplete = True
            entry.error = "file shorter than header DataSize, not decodable"
        previous_json = None
        if from_scan and not incomplete and existing_json is not None:
            try:
                previous_json = existing_json(json_name)
            except Exception as exc:  # the lookup must never block detection
                logger.debug("Lookup of existing %s failed: %s", json_name, exc)
        with self._lock:
            if name in self._entries:
                # re-created object: what was produced for the previous content goes, its staged file was replaced
                self._release_json_locked(self._entries.pop(name))
            self._generation += 1
            entry.generation = self._generation
            self._entries[name] = entry
            self._entries.move_to_end(name)
            owner = self._json_owner.get(json_name)
            if owner is not None and owner != name:
                entry.state = DecodeState.DUPLICATE
                entry.error = f"same product as {owner}"
            elif from_scan and not incomplete and self._failed.get(name, {}).get("file_size") == entry.file_size:
                entry.state, entry.error = DecodeState.FAILED, self._failed[name]["error"]
            elif previous_json is not None:
                if self._json_matches(previous_json, entry):
                    entry.state = DecodeState.DECODED
                    self._json_owner[json_name] = name
                else:
                    entry.error = f"existing {json_name} does not match this product, decode again"
            elif self._auto_decode and not incomplete:
                try:
                    self._request_decode_locked(entry)
                except DecodeQueueFull:
                    logger.warning("Decode queue full, %s left for manual decode", name)
            self._evict_locked()
            self._changed_locked()
        logger.info("Data product %s (%s) %s", name, short_name or container_id, entry.state.value)
        return True

    def _sniff(self, path: pathlib.Path) -> Optional[dict]:
        """Header as a jsonable dict when the file starts with a valid, CRC-checked DP header, else None"""
        try:
            with open(path, "rb") as file_handle:
                return DataProductDecoder(self._dictionaries, str(path)).decode_header(file_handle).to_jsonable()
        except (CRCError, DeserializeException, OSError, ValueError, IndexError) as exc:
            logger.debug("%s is not a data product: %s", path.name, exc)
            return None

    @staticmethod
    def _json_matches(json_bytes: bytes, entry: DpEntry) -> bool:
        """True when previously published JSON is a decode of this product (same container id and time)"""
        try:
            header = json.loads(json_bytes)["Header"]
            return (
                header["Id"]["value"] == entry.container_id
                and header["Time"]["seconds"] == entry.time_seconds
                and header["Time"]["microseconds"] == entry.time_microseconds
            )
        except (ValueError, KeyError, TypeError):
            return False

    def _evict_locked(self):
        """Drop the oldest non-active entries while over the catalog limit"""
        while len(self._entries) > self._catalog_limit:
            victim = next((key for key, entry in self._entries.items() if entry.state not in ACTIVE_STATES), None)
            if victim is None:
                logger.warning("Data product catalog over %d entries, all active", self._catalog_limit)
                return
            logger.info("Data product catalog full (%d), evicting oldest %s", self._catalog_limit, victim)
            self._drop_locked(victim)

    def _drop_locked(self, name: str):
        """Remove an entry with everything the catalog produced for it (caller holds the lock)"""
        dropped = self._entries.pop(name)
        self._failed.pop(name, None)
        self._remove(dropped.path)
        self._release_json_locked(dropped)
        self._changed_locked()

    def _release_json_locked(self, dropped: DpEntry):
        """Remove the decoded JSON an entry that left the catalog owned, and let a waiting duplicate take over"""
        if self._json_owner.get(dropped.json_name) != dropped.name:
            return
        self._json_owner.pop(dropped.json_name, None)
        self._discard_json(dropped.json_name)
        # the first copy that was waiting behind the owner becomes decodable again
        successor = next((e for e in self._entries.values()
                          if e.json_name == dropped.json_name and e.state is DecodeState.DUPLICATE), None)
        if successor is not None:
            successor.state, successor.error = DecodeState.DETECTED, None
            if self._auto_decode and not successor.incomplete:
                try:
                    self._request_decode_locked(successor)
                except DecodeQueueFull:
                    pass  # caught up later

    def _discard_json(self, json_name: str):
        """Remove a decoded JSON locally and from where it was published"""
        self._remove(self.json_dir / json_name)
        if self._unpublisher is not None:
            try:
                self._unpublisher(json_name)
            except Exception as exc:
                logger.warning("Unpublishing %s failed: %s", json_name, exc)

    def json_names(self) -> set:
        """JSON names of the listed products"""
        with self._lock:
            return {entry.json_name for entry in self._entries.values()}

    def remove_unowned_files(self):
        """Remove staged copies and decoded JSON left by a previous run for products that are no longer listed"""
        with self._lock:
            staged = {entry.path for entry in self._entries.values()}
            decoded = {self.json_dir / entry.json_name for entry in self._entries.values()}
            for directory, kept in ((self.objects_dir, staged), (self.json_dir, decoded)):
                if directory.is_dir():
                    for path in directory.iterdir():
                        if path not in kept and path.is_file():
                            self._remove(path)

    def _forget_not_product(self, name: str):
        """An object listed earlier was re-created with content that is not a data product"""
        with self._lock:
            if name in self._entries:
                self._drop_locked(name)
                logger.info("Data product %s replaced by a non-product object, dropped", name)

    def forget(self, name: str) -> bool:
        """Drop a product whose object disappeared from the bucket. Returns True when it was listed.

        A product being decoded is dropped too: the worker discards its result when it finds the entry gone.
        """
        with self._lock:
            if not self._enabled or name not in self._entries:
                return False
            self._drop_locked(name)
        logger.info("Data product %s removed from the bucket, dropped", name)
        return True

    # ------------------------------------------------------------------ decode requests

    def _request_decode_locked(self, entry: DpEntry) -> str:
        """Queue a decode of entry (caller holds the lock). Returns the resulting state name."""
        if entry.state in ACTIVE_STATES or entry.state is DecodeState.DUPLICATE or entry.incomplete:
            return entry.state.value
        previous_state = entry.state
        entry.state = DecodeState.QUEUED
        entry.error = None
        try:
            self._queue.put_nowait((entry.name, entry.generation))
        except queue.Full:
            entry.state = previous_state
            entry.error = "decode queue full"
            self._changed_locked()
            raise DecodeQueueFull(entry.name)
        self._changed_locked()
        return entry.state.value

    def request_decode(self, name: str) -> str:
        """Queue a decode of the named product. Raises UnknownProduct or DecodeQueueFull."""
        with self._lock:
            entry = self._entries.get(name) if self._enabled else None
            if entry is None:
                raise UnknownProduct(name)
            return self._request_decode_locked(entry)

    def set_auto_decode(self, value: bool):
        """Set the auto-decode flag (ignored when disabled). Enabling it queues the DETECTED backlog, oldest first."""
        if not self._enabled:
            return
        with self._lock:
            if self._auto_decode != bool(value):
                self._auto_decode = bool(value)
                self._catch_up_locked()
                self._changed_locked()

    def _catch_up_locked(self):
        """With auto-decode on, queue DETECTED products (never-tried or left over from a full queue) while there is room"""
        if not self._auto_decode:
            return
        for entry in self._entries.values():
            if self._queue.full():
                return
            if entry.state is DecodeState.DETECTED and not entry.incomplete:
                try:
                    self._request_decode_locked(entry)
                except DecodeQueueFull:
                    return

    def list(self) -> list:
        """Products as plain dicts, oldest first"""
        with self._lock:
            return [entry.to_dict() for entry in self._entries.values()]

    def snapshot(self) -> dict:
        """Content of catalog.json"""
        with self._lock:
            return {
                "enabled": self._enabled,
                "auto_decode": self._auto_decode,
                "queue": {"size": self._queue.qsize(), "limit": self._queue.maxsize},
                "revision": self._revision,
                "updated": utc_iso(),
                "products": [entry.to_dict() for entry in self._entries.values()],
            }

    # ------------------------------------------------------------------ decode worker

    def start(self):
        """Start the single daemon decode worker"""
        if not self._enabled or self._worker is not None:
            return
        self._worker = threading.Thread(target=self._run, name="dp-decode", daemon=True)
        self._worker.start()

    def _run(self):
        while True:
            try:
                self.decode_next()
            except Exception:
                logger.exception("Data product decode worker error")

    def decode_next(self, block: bool = True, timeout: Optional[float] = None) -> bool:
        """Decode one queued product. Returns False when the queue was empty."""
        try:
            name, generation = self._queue.get(block, timeout)
        except queue.Empty:
            return False
        try:
            self._decode_one(name, generation)
        finally:
            self._queue.task_done()
        with self._lock:
            self._catch_up_locked()
        return True

    def _decode_one(self, name: str, generation: int):
        with self._lock:
            entry = self._entries.get(name)
            if entry is None or entry.generation != generation:
                return
            entry.state = DecodeState.DECODING
            self._changed_locked()
            path, json_name = entry.path, entry.json_name
        tmp_path = self.json_dir / f"{json_name}.tmp"
        try:
            self.json_dir.mkdir(parents=True, exist_ok=True)
            result = DataProductDecoder(self._dictionaries, str(path)).decode()
            with open(tmp_path, "w") as file_handle:
                json.dump(result, file_handle, indent=2, default=str)
        except Exception as exc:
            self._remove(tmp_path)
            logger.warning("Decoding %s failed: %s: %s", name, type(exc).__name__, exc)
            self._fail(name, generation, self._public_error(exc))
            return
        with self._lock:
            entry = self._entries.get(name)
            if entry is None or entry.generation != generation:
                self._remove(tmp_path)
                return
            if self._json_owner.get(json_name) not in (None, name):
                self._remove(tmp_path)
                entry.state = DecodeState.DUPLICATE
                entry.error = f"same product as {self._json_owner[json_name]}"
                self._changed_locked()
                return
            json_path = self.json_dir / json_name
            try:
                os.replace(tmp_path, json_path)
            except OSError as exc:
                self._remove(tmp_path)
                entry.state, entry.error = DecodeState.FAILED, self._public_error(exc)
                self._changed_locked()
                return
        try:
            if self._publisher is not None:
                self._publisher(json_name, json_path)
        except Exception as exc:
            logger.warning("Publishing %s failed: %s: %s", json_name, type(exc).__name__, exc)
            self._fail(name, generation, f"publish failed: {self._public_error(exc)}")
            return
        with self._lock:
            entry = self._entries.get(name)
            if entry is None or entry.generation != generation:
                # the object vanished or was re-created during the decode: nothing may be left behind for it
                if self._json_owner.get(json_name) is None:
                    self._discard_json(json_name)
                return
            entry.state, entry.error = DecodeState.DECODED, None
            self._json_owner[json_name] = name
            self._changed_locked()

    def _fail(self, name: str, generation: int, error: str):
        with self._lock:
            entry = self._entries.get(name)
            if entry is None or entry.generation != generation:
                return
            entry.state, entry.error = DecodeState.FAILED, error
            self._changed_locked()

    def _public_error(self, exc: Exception) -> str:
        """Error text for catalog.json: the exception without the server's working directory"""
        return f"{type(exc).__name__}: {exc}".replace(str(self.directory), "<work-dir>")

    @staticmethod
    def _remove(path: pathlib.Path):
        try:
            os.remove(path)
        except OSError:
            pass  # already gone or never written
