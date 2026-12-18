"""
processor.py:

Connects the DataProductCatalog to YAMCS. Downlinked files arrive in the `fprimeFilesIn` bucket (written by
FprimeFilePacketService); every new object is sniffed for a data product header. The catalog is published to the
`fprimeDataProducts` bucket for the F´ Data Products web page:

    catalog.json            product list, auto-decode flag, queue state (rewritten on change, at least every 10 s)
    decoded/<ContainerShortName>_<sec>_<usec>.json   decoded products
    requests/<object name>  zero-byte object written by the page = "decode this product" (consumed here)
    settings/auto_decode    "true"/"false" written by the page (consumed here; off again after a restart)

Licensed under the Apache License, Version 2.0 (the "License"); see http://www.apache.org/licenses/LICENSE-2.0
"""
import io
import json
import os
import pathlib
import stat
import tempfile
import time
from typing import Optional

from yamcs.client import YamcsClient

from fprime_gds.common.models.dictionaries import Dictionaries

from .catalog import CATALOG_LIMIT, DataProductCatalog, DecodeQueueFull, UnknownProduct, utc_iso
from .logging import logger

DEFAULT_IN_BUCKET = "fprimeFilesIn"
DEFAULT_OUT_BUCKET = "fprimeDataProducts"
CATALOG_OBJECT = "catalog.json"
JSON_PREFIX = "decoded/"
REQUEST_PREFIX = "requests/"
SETTING_PREFIX = "settings/"
AUTO_DECODE_SETTING = SETTING_PREFIX + "auto_decode"
POLL_PERIOD = 2.0
LIVENESS_PERIOD = 10.0
DOWNLOAD_ATTEMPTS = 3
BUCKET_HEADROOM = 20  # objects kept free in the output bucket for catalog.json and control objects
# Larger downlinked objects are not looked at: every candidate is read into memory. Decoding a product with compressed
# records can still need far more memory than its size (fprime-gds does not bound the decompressed output).
MAX_OBJECT_SIZE = 64 * 1024 * 1024


def default_work_dir(instance: str = "fprime-project") -> pathlib.Path:
    """Private working directory, per user and YAMCS instance; kept across restarts, outside any downlink directory"""
    user = os.getuid() if hasattr(os, "getuid") else "user"
    return pathlib.Path(tempfile.gettempdir()) / f"fprime-dataproducts-{user}-{instance}"


def prepare_work_dir(path: pathlib.Path, explicit: bool = False):
    """Create the working directory for this user only (mode 0700).

    The default one has a guessable name in a shared directory, so an existing one is refused when somebody else
    could have prepared it (a symbolic link, another owner) and is made private again. A directory the operator
    names with --work-dir is used as it is: links are followed and its mode is left alone.
    """
    if explicit:
        path.mkdir(mode=0o700, parents=True, exist_ok=True)
        return
    path.mkdir(mode=0o700, parents=True, exist_ok=True)
    info = os.lstat(path)
    if not stat.S_ISDIR(info.st_mode):
        raise PermissionError(f"Working directory {path} is not a directory (symbolic link?)")
    if hasattr(os, "getuid") and info.st_uid != os.getuid():
        raise PermissionError(f"Working directory {path} belongs to another user")
    os.chmod(path, 0o700)


class FPrimeDataProductProcessor:
    """Detects, lists and decodes F Prime data products downlinked into a YAMCS bucket"""

    def __init__(self, yamcs_url: str, yamcs_instance: str, dictionary_path: str,
                 in_bucket: str = DEFAULT_IN_BUCKET, out_bucket: str = DEFAULT_OUT_BUCKET,
                 work_dir: Optional[pathlib.Path] = None):
        self.yamcs_url = yamcs_url
        self.yamcs_instance = yamcs_instance
        self.dictionary_path = pathlib.Path(dictionary_path)
        self.in_bucket_name = in_bucket
        self.out_bucket_name = out_bucket
        self.work_dir = pathlib.Path(work_dir) if work_dir else default_work_dir(yamcs_instance)
        self._seen = {}  # object name -> (created, size) of the last version considered
        self._download_failures = {}  # object name -> failed attempts on the current version
        self._published_revision = -1
        self._published_at = 0.0
        self.scan_complete = False
        self._errors = {}  # error source -> text, cleared when that source next succeeds

        logger.info("Connecting to YAMCS at %s, instance: %s", yamcs_url, yamcs_instance)
        self.client = YamcsClient(yamcs_url)
        self.storage = self.client.get_storage_client()

        logger.info("Loading F Prime dictionary from %s", self.dictionary_path)
        if not self.dictionary_path.exists():
            raise FileNotFoundError(f"Dictionary not found: {self.dictionary_path}")
        Dictionaries.load_dictionaries_into_config(str(self.dictionary_path))
        self.dictionaries = Dictionaries()
        self.dictionaries.load_dictionaries(str(self.dictionary_path), None, None)
        prepare_work_dir(self.work_dir, explicit=bool(work_dir))
        self._ensure_buckets()
        # Decoded JSON lives in the output bucket, whose object cap (YAMCS default 1000) bounds the catalog
        max_objects = self.out_bucket.max_object_count or CATALOG_LIMIT
        catalog_limit = max(1, min(CATALOG_LIMIT, max_objects - BUCKET_HEADROOM))
        self.catalog = DataProductCatalog(self.dictionaries, self.work_dir, publisher=self._publish_json,
                                          catalog_limit=catalog_limit, unpublisher=self._unpublish_json)
        if self.catalog.enabled:
            logger.info("%d data product containers in the dictionary", len(self.dictionaries.dp_container_id))
        else:
            logger.warning("Dictionary has no data product containers: the catalog stays empty")

    @property
    def last_error(self) -> Optional[str]:
        """The most recent problem that still stands, for the page's banner"""
        return next(reversed(self._errors.values()), None)

    # ------------------------------------------------------------------ bucket helpers

    def _ensure_buckets(self):
        self.in_bucket = self.storage.get_bucket(self.in_bucket_name, create=True)
        self.out_bucket = self.storage.get_bucket(self.out_bucket_name, create=True)

    def _publish_json(self, json_name: str, path: pathlib.Path):
        """Catalog publisher callback (worker thread): upload a decoded product"""
        try:
            with open(path, "rb") as file_handle:
                self.out_bucket.upload_object(JSON_PREFIX + json_name, file_handle, content_type="application/json")
        except Exception as exc:
            self._errors["json"] = f"publishing {json_name} failed: {exc}"
            raise
        self._errors.pop("json", None)
        logger.info("Published %s to bucket %s", json_name, self.out_bucket_name)

    def _existing_json(self, json_name: str) -> Optional[bytes]:
        """Previously published JSON of that name, if any (startup scan)"""
        if JSON_PREFIX + json_name in self._published_json_names:
            return self.out_bucket.download_object(JSON_PREFIX + json_name)
        return None

    def _unpublish_json(self, json_name: str):
        """Catalog unpublisher callback: delete a decoded product"""
        self._delete_quietly(JSON_PREFIX + json_name)

    def _delete_quietly(self, object_name: str):
        try:
            self.out_bucket.delete_object(object_name)
        except Exception as exc:
            logger.debug("Could not delete %s: %s", object_name, exc)

    # ------------------------------------------------------------------ detection

    def _consider_object(self, info, from_scan: bool) -> bool:
        key = (info.created.isoformat() if info.created else None, info.size)
        if self._seen.get(info.name) == key:
            return False
        self._seen[info.name] = key
        size = info.size or 0
        if size < self.catalog.header_size or size > MAX_OBJECT_SIZE:
            if size > MAX_OBJECT_SIZE:
                logger.warning("Object %s (%d bytes) is over %d bytes, not looked at", info.name, size, MAX_OBJECT_SIZE)
            self.catalog.forget(info.name)  # a listed product re-created as something that is not one
            self._download_failures.pop(info.name, None)
            self._errors.pop(("download", info.name), None)
            return False
        try:  # downloading the object and staging it in the working directory can both fail for a while
            data = self.in_bucket.download_object(info.name)
            received = utc_iso(info.created) if info.created else utc_iso()
            listed = self.catalog.consider(info.name, data, received=received, from_scan=from_scan,
                                           existing_json=self._existing_json if from_scan else None)
        except Exception as exc:
            attempts = self._download_failures.get(info.name, 0) + 1
            self._download_failures[info.name] = attempts
            if attempts < DOWNLOAD_ATTEMPTS:
                self._seen.pop(info.name, None)  # retried on the next poll
            else:
                self._errors[("download", info.name)] = (
                    f"reading {info.name} failed {attempts} times, object ignored: {exc}")
            logger.warning("Reading %s failed (attempt %d/%d): %s", info.name, attempts, DOWNLOAD_ATTEMPTS, exc)
            self.scan_complete = False
            return False
        self._download_failures.pop(info.name, None)
        self._errors.pop(("download", info.name), None)
        if not listed and info.name.lower().endswith(".fdp"):
            logger.info("Object %s is not a valid data product, ignored", info.name)
        return listed

    def scan(self, from_scan: bool) -> int:
        """List the downlink bucket, consider every new or re-created object (oldest first), drop vanished ones"""
        self.scan_complete = False  # True once every listed object was looked at
        if not self.catalog.enabled:
            return 0
        try:
            objects = list(self.in_bucket.list_objects().objects)
        except Exception as exc:
            logger.warning("Listing bucket %s failed: %s", self.in_bucket_name, exc)
            return 0
        self.scan_complete = True
        objects.sort(key=lambda info: info.created.timestamp() if info.created else 0.0)
        count = 0
        for info in objects:
            try:
                if self._consider_object(info, from_scan):
                    count += 1
            except Exception:  # one object must never stop the scan, at startup included
                logger.exception("Considering object %s failed", info.name)
                self.scan_complete = False
        present = {info.name for info in objects}
        for name in [name for name in self._seen if name not in present]:
            self._seen.pop(name, None)
            self._download_failures.pop(name, None)
            self._errors.pop(("download", name), None)
            self.catalog.forget(name)
        return count

    # ------------------------------------------------------------------ control objects written by the page

    def _handle_control(self):
        """Apply and delete the control objects written by the page (one bucket listing per poll)"""
        try:
            objects = list(self.out_bucket.list_objects().objects)
        except Exception as exc:
            logger.warning("Listing bucket %s failed: %s", self.out_bucket_name, exc)
            return
        for info in objects:
            if info.name.startswith(REQUEST_PREFIX):
                name = info.name[len(REQUEST_PREFIX):]
                try:  # the name is only looked up in the catalog, never used as a path
                    logger.info("Decode requested for %s: %s", name, self.catalog.request_decode(name))
                except UnknownProduct:
                    logger.warning("Decode requested for unknown product %s", name)
                except DecodeQueueFull:
                    logger.warning("Decode queue full, request for %s dropped", name)
                self._delete_quietly(info.name)
            elif info.name.startswith(SETTING_PREFIX):
                if info.name == AUTO_DECODE_SETTING:
                    self._apply_auto_decode(info.name)
                self._delete_quietly(info.name)

    def _apply_auto_decode(self, object_name: str):
        try:
            value = self.out_bucket.download_object(object_name).decode("utf-8", "replace").strip().lower()
        except Exception as exc:
            logger.warning("Reading %s failed: %s", object_name, exc)
            return
        if value in ("true", "false"):
            self.catalog.set_auto_decode(value == "true")
            logger.info("Auto-decode %s", "enabled" if value == "true" else "disabled")
        else:
            logger.warning("Ignoring auto_decode setting %r", value)

    def _publish_catalog(self, force: bool = False):
        revision = self.catalog.revision
        now = time.monotonic()
        if not force and revision == self._published_revision and now - self._published_at < LIVENESS_PERIOD:
            return
        snapshot = self.catalog.snapshot()
        snapshot["processor"] = {"last_error": self.last_error, "poll_period": POLL_PERIOD,
                                 "liveness_period": LIVENESS_PERIOD}
        body = json.dumps(snapshot, indent=1).encode("utf-8")
        try:
            self.out_bucket.upload_object(CATALOG_OBJECT, io.BytesIO(body), content_type="application/json")
            self._published_revision = snapshot["revision"]
            self._published_at = now
            self._errors.pop("catalog", None)
        except Exception as exc:
            self._errors["catalog"] = f"publishing {CATALOG_OBJECT} failed: {exc}"
            logger.warning("Publishing %s failed: %s", CATALOG_OBJECT, exc)

    # ------------------------------------------------------------------ main loop

    def start(self):
        """Startup scan, then poll the buckets forever"""
        self._published_json_names = set()
        try:
            self._published_json_names = {info.name for info in self.out_bucket.list_objects(prefix=JSON_PREFIX).objects}
        except Exception as exc:
            logger.warning("Listing bucket %s failed: %s", self.out_bucket_name, exc)
        for stale in (REQUEST_PREFIX, SETTING_PREFIX):  # control objects from a previous run are void
            try:
                for info in self.out_bucket.list_objects(prefix=stale).objects:
                    self._delete_quietly(info.name)
            except Exception:
                pass
        listed = self.scan(from_scan=True)
        if self.scan_complete:
            # What a previous run decoded for objects that are gone would never be removed otherwise. Not after a
            # scan that missed objects: their JSON would be taken for leftovers.
            owned = {JSON_PREFIX + name for name in self.catalog.json_names()}
            for name in sorted(self._published_json_names - owned):
                logger.info("Removing %s: its data product is no longer in bucket %s", name, self.in_bucket_name)
                self._delete_quietly(name)
            self.catalog.remove_unowned_files()
        logger.info("Startup scan: %d data products among the objects of bucket %s", listed, self.in_bucket_name)
        self.catalog.start()
        self._publish_catalog(force=True)
        logger.info("Watching bucket %s; catalog published to %s/%s", self.in_bucket_name,
                    self.out_bucket_name, CATALOG_OBJECT)
        while True:
            try:
                self.scan(from_scan=False)
                self._handle_control()
                self._publish_catalog()
            except Exception:
                logger.exception("Data product processor loop error")
            time.sleep(POLL_PERIOD)
