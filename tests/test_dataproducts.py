"""Tests for the F Prime data product catalog behind the F´ Data Products yamcs-web page

The header type comes from fprime-gds and needs the dictionary-configured types, which
the tests register on the ConfigManager; a fake dictionary provides one container.
"""

import datetime
import json
import struct
from types import SimpleNamespace

import pytest

from fprime_gds.common.models.serialize.enum_type import EnumType
from fprime_gds.common.models.serialize.numerical_types import U8Type, U32Type
from fprime_gds.common.models.serialize.time_type import TimeType
from fprime_gds.common.utils.config_manager import ConfigManager

from fprime_yamcs.dataproducts import processor as processor_module
from fprime_yamcs.dataproducts.catalog import (
    DataProductCatalog,
    DecodeQueueFull,
    DecodeState,
    UnknownProduct,
    dp_json_filename,
)

CONTAINER_ID = 0xA10
SECONDS, USECONDS = 1793931682, 905638


def register_header_types():
    """Register the dictionary-provided types the DP header needs (at import: make_dp runs at collection)"""
    manager = ConfigManager()
    for name in ("FwPacketDescriptorType", "FwDpIdType", "FwDpPriorityType", "FwSizeStoreType"):
        manager.set_type(name, U32Type)
    manager.set_type("Fw.DpCfg.ProcType",
                     EnumType.construct_type("Fw.DpCfg.ProcType", {"PROC_TYPE_NONE": 0}, U8Type))
    manager.set_type("Fw.DpState",
                     EnumType.construct_type("Fw.DpState", {"UNTRANSMITTED": 0, "TRANSMITTED": 2}, U8Type))
    manager.set_constant("Fw.DpCfg.CONTAINER_USER_DATA_SIZE", 32)


register_header_types()


def make_dp(container_id=CONTAINER_ID, priority=3, seconds=SECONDS, useconds=USECONDS, corrupt=None):
    """A complete data product with an empty record section; corrupt selects a bad header or data CRC

    Header layout per Fw/Dp/docs/sdd: descriptor, id, priority (U32 here), Fw.Time, proc types (U8),
    user data (32 x U8), state (U8), data size (U32), header CRC (U32); then data and data CRC.
    """
    from fprime_gds.common.dp.common import calculate_crc32

    time_bytes = TimeType(2, 0, seconds, useconds).serialize()
    header = struct.pack(">III", 5, container_id, priority) + time_bytes + b"\x00" * 34 + struct.pack(">I", 0)
    header_crc = calculate_crc32(header) ^ (1 if corrupt == "header" else 0)
    data_crc = calculate_crc32(b"") ^ (1 if corrupt == "data" else 0)
    return header + struct.pack(">II", header_crc, data_crc)


def fake_dictionaries(containers=None):
    containers = {CONTAINER_ID: "Ref.dpDemo.DpDemoContainer"} if containers is None else containers
    return SimpleNamespace(
        dp_container_id={cid: SimpleNamespace(get_name=lambda n=name: n) for cid, name in containers.items()},
        dp_record_id={},
    )


@pytest.fixture
def catalog(tmp_path):
    published = []
    cat = DataProductCatalog(fake_dictionaries(), tmp_path / "dp",
                             publisher=lambda name, path: published.append(name), queue_limit=2)
    cat.published = published
    return cat


def test_valid_header_is_listed_and_translated(catalog):
    assert catalog.enabled and not catalog.auto_decode
    assert catalog.consider("DpCat/Dp_00002576_x.fdp", make_dp())
    (entry,) = catalog.list()
    assert entry["container"] == "Ref.dpDemo.DpDemoContainer"
    assert entry["short_name"] == "DpDemoContainer"
    assert entry["container_id"] == CONTAINER_ID
    assert entry["priority"] == 3
    assert (entry["time"]["seconds"], entry["time"]["microseconds"]) == (SECONDS, USECONDS)
    assert entry["state"] == DecodeState.DETECTED.value
    assert entry["json_name"] == dp_json_filename("DpDemoContainer", SECONDS, USECONDS)


@pytest.mark.parametrize("data", [b"", b"not a data product" * 10, make_dp(corrupt="header")])
def test_junk_and_bad_header_crc_are_rejected(catalog, data):
    assert not catalog.consider("junk.bin", data)
    assert catalog.list() == []


def test_unknown_container_is_listed_without_name(catalog):
    assert catalog.consider("unknown.fdp", make_dp(container_id=0x999))
    (entry,) = catalog.list()
    assert entry["container"] is None and entry["json_name"] == "unknown.fdp.json"


def test_manual_decode_writes_json_and_publishes(catalog):
    catalog.consider("a.fdp", make_dp())
    assert catalog.request_decode("a.fdp") == DecodeState.QUEUED.value
    assert catalog.decode_next(block=False)
    (entry,) = catalog.list()
    assert entry["state"] == DecodeState.DECODED.value and entry["error"] is None
    json_name = dp_json_filename("DpDemoContainer", SECONDS, USECONDS)
    assert catalog.published == [json_name]
    assert json.loads((catalog.directory / json_name).read_text())["Header"]["Id"]["value"] == CONTAINER_ID
    assert not catalog.decode_next(block=False)


def test_auto_decode_queues_new_products_and_the_detected_backlog(catalog):
    catalog.consider("off.fdp", make_dp())
    assert catalog.list()[0]["state"] == DecodeState.DETECTED.value
    catalog.set_auto_decode(True)
    assert catalog.auto_decode
    catalog.consider("on.fdp", make_dp(seconds=SECONDS + 1))
    states = {e["name"]: e["state"] for e in catalog.list()}
    assert states == {"off.fdp": DecodeState.QUEUED.value, "on.fdp": DecodeState.QUEUED.value}


def test_auto_decode_catches_up_products_left_behind_by_a_full_queue(tmp_path):
    catalog = DataProductCatalog(fake_dictionaries(), tmp_path, queue_limit=1)
    catalog.set_auto_decode(True)
    for i in range(3):
        catalog.consider(f"p{i}.fdp", make_dp(seconds=SECONDS + i))
    states = [e["state"] for e in catalog.list()]
    assert states == [DecodeState.QUEUED.value, DecodeState.DETECTED.value, DecodeState.DETECTED.value]
    while catalog.decode_next(block=False):
        pass
    assert all(e["state"] == DecodeState.DECODED.value for e in catalog.list())


def test_duplicate_becomes_decodable_when_its_owner_is_removed(catalog):
    catalog.consider("a/Dp.fdp", make_dp())
    catalog.request_decode("a/Dp.fdp")
    catalog.decode_next(block=False)
    catalog.consider("b/Dp.fdp", make_dp())
    states = {e["name"]: e["state"] for e in catalog.list()}
    assert states == {"a/Dp.fdp": DecodeState.DECODED.value, "b/Dp.fdp": DecodeState.DUPLICATE.value}
    assert catalog.forget("a/Dp.fdp")
    (entry,) = catalog.list()
    assert entry["state"] == DecodeState.DETECTED.value and entry["error"] is None
    assert catalog.request_decode("b/Dp.fdp") == DecodeState.QUEUED.value
    catalog.decode_next(block=False)
    assert catalog.list()[0]["state"] == DecodeState.DECODED.value


def test_decode_failure_is_reported_and_retryable(catalog):
    catalog.consider("bad.fdp", make_dp(corrupt="data"))
    catalog.request_decode("bad.fdp")
    catalog.decode_next(block=False)
    (entry,) = catalog.list()
    assert entry["state"] == DecodeState.FAILED.value and "CRC" in entry["error"]
    assert catalog.request_decode("bad.fdp") == DecodeState.QUEUED.value


def test_unknown_product_and_full_queue(catalog):
    with pytest.raises(UnknownProduct):
        catalog.request_decode("nope.fdp")
    for i in range(3):
        catalog.consider(f"{i}.fdp", make_dp(seconds=SECONDS + i))
    catalog.request_decode("0.fdp")
    catalog.request_decode("1.fdp")
    with pytest.raises(DecodeQueueFull):
        catalog.request_decode("2.fdp")
    assert [e["state"] for e in catalog.list()] == ["QUEUED", "QUEUED", "DETECTED"]
    assert catalog.snapshot()["queue"] == {"size": 2, "limit": 2}


def test_catalog_is_bounded_oldest_first(tmp_path):
    cat = DataProductCatalog(fake_dictionaries(), tmp_path, catalog_limit=2)
    for i in range(3):
        cat.consider(f"{i}.fdp", make_dp(seconds=SECONDS + i))
    assert [e["name"] for e in cat.list()] == ["1.fdp", "2.fdp"]


def test_startup_scan_reuses_matching_json(tmp_path):
    cat = DataProductCatalog(fake_dictionaries(), tmp_path)
    json_name = dp_json_filename("DpDemoContainer", SECONDS, USECONDS)
    cat.consider("a.fdp", make_dp())
    cat.request_decode("a.fdp")
    cat.decode_next(block=False)
    existing = (tmp_path / json_name).read_bytes()

    again = DataProductCatalog(fake_dictionaries(), tmp_path)
    assert again.consider("a.fdp", make_dp(), from_scan=True, existing_json=lambda n: existing)
    assert again.list()[0]["state"] == DecodeState.DECODED.value
    fresh = DataProductCatalog(fake_dictionaries(), tmp_path / "other")
    assert fresh.consider("a.fdp", make_dp(), from_scan=True, existing_json=lambda n: None)
    assert fresh.list()[0]["state"] == DecodeState.DETECTED.value


def test_disabled_without_containers(tmp_path):
    cat = DataProductCatalog(fake_dictionaries(containers={}), tmp_path)
    assert not cat.enabled
    assert not cat.consider("a.fdp", make_dp())
    cat.set_auto_decode(True)
    assert cat.snapshot()["enabled"] is False and cat.snapshot()["auto_decode"] is False


def test_same_basename_in_two_directories_are_separate_products(catalog):
    assert catalog.consider("a/Dp.fdp", make_dp(seconds=SECONDS))
    assert catalog.consider("b/Dp.fdp", make_dp(seconds=SECONDS + 1, priority=9))
    catalog.request_decode("a/Dp.fdp")
    catalog.decode_next(block=False)
    a_json = json.loads((catalog.directory / dp_json_filename("DpDemoContainer", SECONDS, USECONDS)).read_text())
    assert a_json["Header"]["Time"]["seconds"] == SECONDS and a_json["Header"]["Priority"]["value"] == 3
    assert (catalog.objects_dir / "a" / "Dp.fdp").exists() and (catalog.objects_dir / "b" / "Dp.fdp").exists()


def test_unsafe_object_names_are_ignored(catalog):
    assert not catalog.consider("../escape.fdp", make_dp())
    assert not catalog.consider("a/../../escape.fdp", make_dp())
    assert catalog.list() == []


def test_duplicate_product_shares_json_without_retry(catalog):
    catalog.consider("one.fdp", make_dp())
    catalog.request_decode("one.fdp")
    catalog.decode_next(block=False)
    catalog.consider("copy.fdp", make_dp())
    states = {e["name"]: e["state"] for e in catalog.list()}
    assert states == {"one.fdp": "DECODED", "copy.fdp": "DUPLICATE"}
    assert catalog.request_decode("copy.fdp") == "DUPLICATE"
    assert not catalog.decode_next(block=False)


def test_complete_product_is_not_flagged_incomplete(catalog):
    assert catalog.consider("ok.fdp", make_dp())
    (entry,) = catalog.list()
    assert entry["incomplete"] is False
    assert catalog.request_decode("ok.fdp") == "QUEUED"


def test_forget_and_non_product_replacement_drop_entries_and_json(catalog):
    catalog.consider("x.fdp", make_dp())
    catalog.request_decode("x.fdp")
    catalog.decode_next(block=False)
    json_name = dp_json_filename("DpDemoContainer", SECONDS, USECONDS)
    assert (catalog.directory / json_name).exists()
    assert catalog.forget("x.fdp")
    assert catalog.list() == [] and not (catalog.directory / json_name).exists()
    assert not catalog.forget("x.fdp")
    catalog.consider("y.fdp", make_dp())
    assert not catalog.consider("y.fdp", b"not a product any more" * 8)
    assert catalog.list() == []


def test_eviction_unpublishes_decoded_json(tmp_path):
    removed = []
    cat = DataProductCatalog(fake_dictionaries(), tmp_path, catalog_limit=1, unpublisher=removed.append)
    cat.consider("0.fdp", make_dp(seconds=SECONDS))
    cat.request_decode("0.fdp")
    cat.decode_next(block=False)
    cat.consider("1.fdp", make_dp(seconds=SECONDS + 1))
    assert [e["name"] for e in cat.list()] == ["1.fdp"]
    assert removed == [dp_json_filename("DpDemoContainer", SECONDS, USECONDS)]


def test_queue_full_rollback_is_published(catalog):
    for i in range(3):
        catalog.consider(f"{i}.fdp", make_dp(seconds=SECONDS + i))
    catalog.request_decode("0.fdp")
    catalog.request_decode("1.fdp")
    before = catalog.revision
    with pytest.raises(DecodeQueueFull):
        catalog.request_decode("2.fdp")
    assert catalog.revision > before
    assert catalog.list()[2]["error"] == "decode queue full"


def test_failed_state_survives_restart(tmp_path):
    first = DataProductCatalog(fake_dictionaries(), tmp_path)
    bad = bytearray(make_dp())
    bad[-1] ^= 0xFF  # corrupt the data checksum so the decode fails
    first.consider("bad.fdp", bytes(bad))
    first.request_decode("bad.fdp")
    first.decode_next(block=False)
    (entry,) = first.list()
    assert entry["state"] == "FAILED" and entry["error"]
    second = DataProductCatalog(fake_dictionaries(), tmp_path)
    second.consider("bad.fdp", bytes(bad), from_scan=True, existing_json=lambda name: None)
    (restored,) = second.list()
    assert restored["state"] == "FAILED" and restored["error"] == entry["error"]
    assert second.request_decode("bad.fdp") == "QUEUED"
    second.consider("bad.fdp", make_dp())  # re-created as a good file: no longer failed
    assert second.list()[0]["state"] == "DETECTED" and not (tmp_path / "failed.json").read_text().strip("{} \n")


# ---------------------------------------------------------------------- processor (YAMCS side, on fake buckets)


class FakeBucket:
    """In-memory stand-in for a yamcs-client Bucket"""

    max_object_count = 1000

    def __init__(self):
        self.objects = {}
        self.clock = 0
        self.failing_downloads = set()
        self.uploads = []

    def put(self, name, data=b""):
        self.clock += 1
        created = datetime.datetime.fromtimestamp(self.clock, datetime.timezone.utc)
        self.objects[name] = SimpleNamespace(name=name, size=len(data), created=created, data=data)

    def list_objects(self, prefix=None):
        return SimpleNamespace(objects=[info for name, info in self.objects.items()
                                        if prefix is None or name.startswith(prefix)])

    def download_object(self, name):
        if name in self.failing_downloads:
            raise ConnectionError("download refused")
        return self.objects[name].data

    def upload_object(self, name, file_handle, content_type=None):
        self.uploads.append(name)
        self.put(name, file_handle.read())

    def delete_object(self, name):
        del self.objects[name]


@pytest.fixture
def processor(tmp_path, monkeypatch):
    buckets = {"fprimeFilesIn": FakeBucket(), "fprimeDataProducts": FakeBucket()}
    storage = SimpleNamespace(get_bucket=lambda name, create=False: buckets[name])
    monkeypatch.setattr(processor_module, "YamcsClient", lambda url: SimpleNamespace(get_storage_client=lambda: storage))
    dictionaries = fake_dictionaries()
    dictionaries.load_dictionaries = lambda *args: None

    def dictionaries_factory():
        return dictionaries

    dictionaries_factory.load_dictionaries_into_config = lambda path: None
    monkeypatch.setattr(processor_module, "Dictionaries", dictionaries_factory)
    dictionary = tmp_path / "dictionary.json"
    dictionary.write_text("{}")
    proc = processor_module.FPrimeDataProductProcessor("http://yamcs", "instance", str(dictionary),
                                                       work_dir=tmp_path / "work")
    proc._published_json_names = set()
    proc.downlink, proc.output = buckets["fprimeFilesIn"], buckets["fprimeDataProducts"]
    return proc


def published_catalog(proc):
    return json.loads(proc.output.objects["catalog.json"].data)


def test_processor_lists_new_objects_and_drops_vanished_ones(processor):
    processor.downlink.put("DpCat/a.fdp", make_dp())
    processor.downlink.put("notes.txt", b"not a data product")
    assert processor.scan(from_scan=False) == 1
    assert processor.scan(from_scan=False) == 0  # unchanged objects are not considered twice
    assert [product["name"] for product in processor.catalog.list()] == ["DpCat/a.fdp"]
    processor.downlink.put("DpCat/a.fdp", make_dp(seconds=SECONDS + 1))  # re-created: considered again
    assert processor.scan(from_scan=False) == 1
    assert processor.catalog.list()[0]["time"]["seconds"] == SECONDS + 1
    del processor.downlink.objects["DpCat/a.fdp"]
    processor.scan(from_scan=False)
    assert processor.catalog.list() == []


def test_processor_retries_a_failed_download_a_bounded_number_of_times(processor):
    processor.downlink.put("a.fdp", make_dp())
    processor.downlink.failing_downloads.add("a.fdp")
    for _ in range(processor_module.DOWNLOAD_ATTEMPTS + 2):
        assert processor.scan(from_scan=False) == 0
    assert processor._download_failures["a.fdp"] == processor_module.DOWNLOAD_ATTEMPTS
    processor.downlink.failing_downloads.clear()
    assert processor.scan(from_scan=False) == 0  # given up on that version of the object
    processor.downlink.put("b.fdp", make_dp(seconds=SECONDS + 1))
    processor.downlink.failing_downloads.add("b.fdp")
    assert processor.scan(from_scan=False) == 0
    processor.downlink.failing_downloads.clear()
    assert processor.scan(from_scan=False) == 1  # a transient failure is retried on the next poll


def test_processor_applies_and_consumes_control_objects(processor):
    processor.downlink.put("DpCat/a.fdp", make_dp())
    processor.scan(from_scan=False)
    for name in ("requests/DpCat/a.fdp", "requests/unknown.fdp", "requests/../../etc/passwd", "settings/other"):
        processor.output.put(name)
    processor.output.put("settings/auto_decode", b"maybe")
    processor._handle_control()
    assert not [name for name in processor.output.objects if name.startswith(("requests/", "settings/"))]
    assert processor.catalog.list()[0]["state"] == "QUEUED"
    assert processor.catalog.auto_decode is False  # an invalid value changes nothing
    processor.output.put("settings/auto_decode", b" TRUE\n")
    processor._handle_control()
    assert processor.catalog.auto_decode is True
    processor.output.put("settings/auto_decode", b"false")
    processor._handle_control()
    assert processor.catalog.auto_decode is False


def test_processor_publishes_decoded_json_and_the_catalog_on_change(processor):
    processor.downlink.put("DpCat/a.fdp", make_dp())
    processor.scan(from_scan=False)
    processor._publish_catalog()
    catalog = published_catalog(processor)
    assert catalog["products"][0]["state"] == "DETECTED"
    assert catalog["processor"] == {"last_error": None, "poll_period": processor_module.POLL_PERIOD,
                                    "liveness_period": processor_module.LIVENESS_PERIOD}
    processor._publish_catalog()
    assert processor.output.uploads == ["catalog.json"]  # an unchanged catalog is not rewritten within the period
    processor.catalog.request_decode("DpCat/a.fdp")
    assert processor.catalog.decode_next(block=False)
    processor._publish_catalog()
    json_name = dp_json_filename("DpDemoContainer", SECONDS, USECONDS)
    assert processor.output.uploads == ["catalog.json", json_name, "catalog.json"]
    assert json.loads(processor.output.objects[json_name].data)["Header"]["Id"]["value"] == CONTAINER_ID
    assert published_catalog(processor)["products"][0]["state"] == "DECODED"


def test_processor_sizes_the_catalog_to_the_output_bucket(processor, tmp_path):
    assert processor.catalog._catalog_limit == 1000 - processor_module.BUCKET_HEADROOM
    with pytest.raises(FileNotFoundError):
        processor_module.FPrimeDataProductProcessor("http://yamcs", "instance", str(tmp_path / "missing.json"))
