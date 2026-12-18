"""Tests for the F Prime data product catalog behind the F´ Data Products yamcs-web page

The header type comes from fprime-gds and needs the dictionary-configured types, which
the tests register on the ConfigManager; a fake dictionary provides one container.
"""

import datetime
import json
import os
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
JSON_NAME = "DpDemoContainer_1793931682_00905638.json"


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


def make_dp(container_id=CONTAINER_ID, priority=3, seconds=SECONDS, useconds=USECONDS, corrupt=None, data_size=0):
    """A data product with an empty record section; corrupt selects a bad header or data CRC and a non-zero
    data_size announces data the file does not hold (a truncated downlink)

    Header layout per Fw/Dp/docs/sdd: descriptor, id, priority (U32 here), Fw.Time, proc types (U8),
    user data (32 x U8), state (U8), data size (U32), header CRC (U32); then data and data CRC.
    """
    from fprime_gds.common.dp.common import calculate_crc32

    time_bytes = TimeType(2, 0, seconds, useconds).serialize()
    header = struct.pack(">III", 5, container_id, priority) + time_bytes + b"\x00" * 34 + struct.pack(">I", data_size)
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
    assert entry["json_name"] == JSON_NAME


def test_json_name_format_is_pinned():
    assert JSON_NAME == "DpDemoContainer_1793931682_00905638.json"
    assert dp_json_filename("C", 5, 7) == "C_00000005_00000007.json"


@pytest.mark.parametrize("data", [b"", b"not a data product" * 10, make_dp(corrupt="header")])
def test_junk_and_bad_header_crc_are_rejected(catalog, data):
    assert not catalog.consider("junk.bin", data)
    assert catalog.list() == []


def test_unknown_container_is_listed_without_name(catalog):
    assert catalog.consider("unknown.fdp", make_dp(container_id=0x999))
    (entry,) = catalog.list()
    assert entry["container"] is None and entry["json_name"] == f"Dp_00002457_{SECONDS}_{USECONDS:08d}.json"


@pytest.mark.parametrize("name", ["x/catalog", "failed", f"y/DpDemoContainer_{SECONDS}_{USECONDS:08d}"])
def test_object_names_never_choose_the_json_name(catalog, name):
    """A spacecraft-chosen file name cannot aim the decoded JSON at catalog.json, failed.json or another product"""
    catalog.consider("real.fdp", make_dp())
    catalog.consider(name, make_dp(container_id=0x999))
    for product in ("real.fdp", name):
        catalog.request_decode(product)
        assert catalog.decode_next(block=False)
    assert [e["state"] for e in catalog.list()] == ["DECODED", "DECODED"]
    assert sorted(catalog.published) == sorted([JSON_NAME, f"Dp_00002457_{SECONDS}_{USECONDS:08d}.json"])
    assert sorted(path.name for path in catalog.json_dir.iterdir()) == sorted(catalog.published)
    assert not (catalog.directory / "failed.json").exists()


def test_unknown_products_sharing_a_base_name_are_not_duplicates(catalog):
    catalog.consider("a/x.fdp", make_dp(container_id=0x999))
    catalog.consider("b/x.fdp", make_dp(container_id=0x998, seconds=SECONDS + 1))
    for product in ("a/x.fdp", "b/x.fdp"):
        catalog.request_decode(product)
        catalog.decode_next(block=False)
    assert [e["state"] for e in catalog.list()] == ["DECODED", "DECODED"]
    assert len({e["json_name"] for e in catalog.list()}) == 2


def test_containers_sharing_a_short_name_get_distinct_json(tmp_path):
    cat = DataProductCatalog(fake_dictionaries({1: "Ref.a.Img", 2: "Ref.b.Img"}), tmp_path)
    cat.consider("a.fdp", make_dp(container_id=1))
    cat.consider("b.fdp", make_dp(container_id=2))
    assert [e["json_name"] for e in cat.list()] == [f"Ref.a.Img_{SECONDS}_{USECONDS:08d}.json",
                                                    f"Ref.b.Img_{SECONDS}_{USECONDS:08d}.json"]
    assert [e["state"] for e in cat.list()] == ["DETECTED", "DETECTED"]


def test_truncated_product_is_listed_but_never_decoded(catalog):
    catalog.set_auto_decode(True)
    assert catalog.consider("cut.fdp", make_dp(data_size=100) + b"\x00" * 10)
    (entry,) = catalog.list()
    assert entry["incomplete"] is True and entry["state"] == "DETECTED"
    assert entry["error"] == "file shorter than header DataSize, not decodable"
    assert catalog.request_decode("cut.fdp") == "DETECTED"
    assert not catalog.decode_next(block=False)


def test_manual_decode_writes_json_and_publishes(catalog):
    catalog.consider("a.fdp", make_dp())
    assert catalog.request_decode("a.fdp") == DecodeState.QUEUED.value
    assert catalog.decode_next(block=False)
    (entry,) = catalog.list()
    assert entry["state"] == DecodeState.DECODED.value and entry["error"] is None
    assert catalog.published == [JSON_NAME]
    assert json.loads((catalog.json_dir / JSON_NAME).read_text())["Header"]["Id"]["value"] == CONTAINER_ID
    assert not catalog.decode_next(block=False)


def test_publish_failure_is_reported_and_retryable(tmp_path):
    def refuse(name, path):
        raise ConnectionError(f"bucket refused {path}")

    cat = DataProductCatalog(fake_dictionaries(), tmp_path, publisher=refuse)
    cat.consider("a.fdp", make_dp())
    cat.request_decode("a.fdp")
    cat.decode_next(block=False)
    (entry,) = cat.list()
    assert entry["state"] == "FAILED"
    assert entry["error"].startswith("publish failed: ConnectionError: bucket refused <work-dir>")
    assert str(tmp_path) not in entry["error"]
    assert cat.request_decode("a.fdp") == "QUEUED"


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
    cat.consider("a.fdp", make_dp())
    cat.request_decode("a.fdp")
    cat.decode_next(block=False)
    existing = (cat.json_dir / JSON_NAME).read_bytes()

    again = DataProductCatalog(fake_dictionaries(), tmp_path)
    assert again.consider("a.fdp", make_dp(), from_scan=True, existing_json=lambda n: existing)
    assert again.list()[0]["state"] == DecodeState.DECODED.value
    fresh = DataProductCatalog(fake_dictionaries(), tmp_path / "other")
    assert fresh.consider("a.fdp", make_dp(), from_scan=True, existing_json=lambda n: None)
    assert fresh.list()[0]["state"] == DecodeState.DETECTED.value


@pytest.mark.parametrize("existing", [b"not json", b'{"Header": {}}', None])
def test_startup_scan_rejects_json_of_another_product(tmp_path, existing):
    cat = DataProductCatalog(fake_dictionaries(), tmp_path)
    if existing is None:  # a well-formed decode, of a product with another time
        cat.consider("other.fdp", make_dp(seconds=SECONDS + 1))
        cat.request_decode("other.fdp")
        cat.decode_next(block=False)
        existing = next(cat.json_dir.iterdir()).read_bytes()
        cat.forget("other.fdp")
    assert cat.consider("a.fdp", make_dp(), from_scan=True, existing_json=lambda n: existing)
    (entry,) = cat.list()
    assert entry["state"] == "DETECTED" and "does not match this product" in entry["error"]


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
    a_json = json.loads((catalog.json_dir / JSON_NAME).read_text())
    assert a_json["Header"]["Time"]["seconds"] == SECONDS and a_json["Header"]["Priority"]["value"] == 3
    assert len(list(catalog.objects_dir.iterdir())) == 2


@pytest.mark.parametrize("names", [("x.tmp", "x"), ("x", "x.tmp"), ("a", "a/b"), ("q/b", "q")])
def test_object_names_never_collide_in_the_staging_area(catalog, names):
    for i, name in enumerate(names):
        assert catalog.consider(name, make_dp(seconds=SECONDS + i))
    for name in names:
        catalog.request_decode(name)
        catalog.decode_next(block=False)
    assert [e["state"] for e in catalog.list()] == ["DECODED", "DECODED"]
    assert all(path.is_file() and "." not in path.name for path in catalog.objects_dir.iterdir())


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
    assert (catalog.json_dir / JSON_NAME).exists()
    assert catalog.forget("x.fdp")
    assert catalog.list() == [] and not (catalog.json_dir / JSON_NAME).exists()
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
    assert removed == [JSON_NAME]


def test_recreated_object_releases_the_json_of_its_previous_content(tmp_path):
    removed = []
    cat = DataProductCatalog(fake_dictionaries(), tmp_path, unpublisher=removed.append)
    cat.consider("a.fdp", make_dp())
    cat.request_decode("a.fdp")
    cat.decode_next(block=False)
    cat.consider("copy.fdp", make_dp())
    assert cat.list()[1]["state"] == "DUPLICATE"
    cat.consider("a.fdp", make_dp(seconds=SECONDS + 1))
    assert removed == [JSON_NAME] and not (cat.json_dir / JSON_NAME).exists()
    states = {e["name"]: e["state"] for e in cat.list()}
    assert states == {"copy.fdp": "DETECTED", "a.fdp": "DETECTED"}  # the waiting copy can be decoded now


def test_object_recreated_while_queued_is_not_decoded(catalog):
    catalog.consider("a.fdp", make_dp())
    catalog.request_decode("a.fdp")
    catalog.consider("a.fdp", make_dp(seconds=SECONDS + 1))
    assert catalog.decode_next(block=False)  # the stale queue item is consumed without effect
    assert catalog.list()[0]["state"] == "DETECTED" and catalog.published == []


@pytest.mark.parametrize("replacement", [None, b"not a product any more" * 8])
def test_object_removed_or_replaced_while_queued_leaves_nothing_behind(catalog, replacement):
    catalog.consider("a.fdp", make_dp())
    catalog.request_decode("a.fdp")
    if replacement is None:
        assert catalog.forget("a.fdp")
    else:
        assert not catalog.consider("a.fdp", replacement)
    assert catalog.list() == []
    assert catalog.decode_next(block=False)
    assert catalog.list() == [] and catalog.published == []
    assert not catalog.json_dir.exists() or list(catalog.json_dir.iterdir()) == []


def test_object_removed_while_its_json_is_published_is_unpublished(tmp_path):
    removed = []
    cat = DataProductCatalog(fake_dictionaries(), tmp_path, unpublisher=removed.append,
                             publisher=lambda name, path: cat.forget("a.fdp"))
    cat.consider("a.fdp", make_dp())
    cat.request_decode("a.fdp")
    cat.decode_next(block=False)
    assert cat.list() == [] and removed == [JSON_NAME] and list(cat.json_dir.iterdir()) == []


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


def test_failed_state_is_not_restored_for_a_file_of_another_size(tmp_path):
    first = DataProductCatalog(fake_dictionaries(), tmp_path)
    first.consider("bad.fdp", make_dp(corrupt="data"))
    first.request_decode("bad.fdp")
    first.decode_next(block=False)
    second = DataProductCatalog(fake_dictionaries(), tmp_path)
    second.consider("bad.fdp", make_dp() + b"\x00", from_scan=True)
    assert second.list()[0]["state"] == "DETECTED"


@pytest.mark.parametrize("content", ['{"a.fdp": 5}', '{"a.fdp": {"error": 1, "file_size": "x"}}', "[1]", "{"])
def test_damaged_failed_json_is_ignored(tmp_path, content):
    (tmp_path / "failed.json").write_text(content)
    cat = DataProductCatalog(fake_dictionaries(), tmp_path)
    assert cat.consider("a.fdp", make_dp(), from_scan=True)
    assert cat.list()[0]["state"] == "DETECTED"


# ---------------------------------------------------------------------- processor (YAMCS side, on fake buckets)


class FakeBucket:
    """In-memory stand-in for a yamcs-client Bucket"""

    max_object_count = 1000

    def __init__(self):
        self.objects = {}
        self.clock = 0
        self.failing_downloads = set()
        self.failing_uploads = set()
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
        if name in self.failing_uploads:
            raise ConnectionError("upload refused")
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
    assert "reading a.fdp failed 3 times" in processor.last_error
    processor.downlink.put("b.fdp", make_dp(seconds=SECONDS + 1))  # another product's success does not hide it
    processor.scan(from_scan=False)
    processor.catalog.request_decode("b.fdp")
    processor.catalog.decode_next(block=False)
    assert "reading a.fdp failed 3 times" in processor.last_error
    processor.downlink.put("a.fdp", b"x")  # re-created as an object that is not looked at
    processor.scan(from_scan=False)
    assert processor.last_error is None


def test_processor_clears_a_download_error_when_the_download_succeeds(processor):
    processor.downlink.put("a.fdp", make_dp())
    processor.downlink.failing_downloads.add("a.fdp")
    for _ in range(processor_module.DOWNLOAD_ATTEMPTS):
        processor.scan(from_scan=False)
    assert processor.last_error
    processor.downlink.failing_downloads.clear()
    processor.downlink.put("a.fdp", make_dp(seconds=SECONDS + 1))
    assert processor.scan(from_scan=False) == 1 and processor.last_error is None
    processor.downlink.put("b.fdp", make_dp(seconds=SECONDS + 1))
    processor.downlink.failing_downloads.add("b.fdp")
    assert processor.scan(from_scan=False) == 0
    processor.downlink.failing_downloads.clear()
    assert processor.scan(from_scan=False) == 1  # a transient failure is retried on the next poll


def test_processor_applies_and_consumes_control_objects(processor):
    processor.downlink.put("DpCat/a.fdp", make_dp())
    processor.scan(from_scan=False)
    for name in ("requests/DpCat/a.fdp", "requests/unknown.fdp", "settings/other"):
        processor.output.put(name)
    processor._handle_control()
    assert not [name for name in processor.output.objects if name.startswith(("requests/", "settings/"))]
    assert processor.catalog.list()[0]["state"] == "QUEUED"
    processor.output.put("settings/auto_decode", b" TRUE\n")
    processor._handle_control()
    assert processor.catalog.auto_decode is True
    processor.output.put("settings/auto_decode", b"maybe")
    processor._handle_control()
    assert processor.catalog.auto_decode is True  # an invalid value changes nothing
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
    assert processor.output.uploads == ["catalog.json", "decoded/" + JSON_NAME, "catalog.json"]
    assert json.loads(processor.output.objects["decoded/" + JSON_NAME].data)["Header"]["Id"]["value"] == CONTAINER_ID
    assert published_catalog(processor)["products"][0]["state"] == "DECODED"
    del processor.downlink.objects["DpCat/a.fdp"]
    processor.scan(from_scan=False)
    assert "decoded/" + JSON_NAME not in processor.output.objects


def test_processor_republishes_an_unchanged_catalog_as_a_liveness_signal(processor, monkeypatch):
    now = [1000.0]
    monkeypatch.setattr(processor_module.time, "monotonic", lambda: now[0])
    processor._publish_catalog()
    now[0] += processor_module.LIVENESS_PERIOD - 0.1
    processor._publish_catalog()
    assert processor.output.uploads == ["catalog.json"]
    now[0] += 0.2
    processor._publish_catalog()
    assert processor.output.uploads == ["catalog.json", "catalog.json"]


def test_processor_reports_a_failed_publish_until_one_succeeds(processor):
    processor.downlink.put("a.fdp", make_dp())
    processor.scan(from_scan=False)
    processor.output.failing_uploads.add("decoded/" + JSON_NAME)
    processor.catalog.request_decode("a.fdp")
    processor.catalog.decode_next(block=False)
    processor._publish_catalog()
    catalog = published_catalog(processor)
    assert catalog["products"][0]["state"] == "FAILED"
    assert catalog["processor"]["last_error"].startswith(f"publishing {JSON_NAME} failed")
    processor.output.failing_uploads.clear()
    processor.catalog.request_decode("a.fdp")
    processor.catalog.decode_next(block=False)
    processor._publish_catalog()
    catalog = published_catalog(processor)
    assert catalog["products"][0]["state"] == "DECODED" and catalog["processor"]["last_error"] is None


def test_processor_considers_objects_oldest_first_and_skips_by_size(processor, monkeypatch):
    processor.downlink.put("z.fdp", make_dp())
    processor.downlink.put("a.fdp", make_dp(seconds=SECONDS + 1))
    listing = processor.downlink.list_objects  # the bucket lists by name, not by age
    processor.downlink.list_objects = lambda prefix=None: SimpleNamespace(
        objects=sorted(listing(prefix).objects, key=lambda info: info.name))
    processor.downlink.put("tiny", b"x")
    monkeypatch.setattr(processor_module, "MAX_OBJECT_SIZE", len(make_dp()))
    processor.downlink.put("huge.fdp", make_dp() + b"\x00")
    downloads = []
    download = processor.downlink.download_object
    processor.downlink.download_object = lambda name: downloads.append(name) or download(name)
    assert processor.scan(from_scan=False) == 2
    assert downloads == ["z.fdp", "a.fdp"]
    assert [product["name"] for product in processor.catalog.list()] == ["z.fdp", "a.fdp"]


def test_processor_scan_survives_an_object_that_cannot_be_considered(processor, monkeypatch):
    processor.downlink.put("a.fdp", make_dp())
    processor.downlink.put("b.fdp", make_dp(seconds=SECONDS + 1))
    consider = processor.catalog.consider

    def failing(name, *args, **kwargs):
        if name == "a.fdp":
            raise ValueError("embedded null byte")
        return consider(name, *args, **kwargs)

    monkeypatch.setattr(processor.catalog, "consider", failing)
    assert processor.scan(from_scan=True) == 1


def test_processor_start_restores_state_and_voids_stale_control_objects(processor, monkeypatch):
    processor.downlink.put("a.fdp", make_dp())
    processor.downlink.put("b.fdp", make_dp(seconds=SECONDS + 1))
    processor.scan(from_scan=False)
    processor.catalog.request_decode("a.fdp")
    processor.catalog.decode_next(block=False)
    processor.output.put("requests/b.fdp")
    processor.output.put("settings/auto_decode", b"true")

    restarted = processor_module.FPrimeDataProductProcessor("http://yamcs", "instance", str(processor.dictionary_path),
                                                            work_dir=processor.work_dir)

    def stop(period):
        raise KeyboardInterrupt

    monkeypatch.setattr(processor_module.time, "sleep", stop)
    with pytest.raises(KeyboardInterrupt):
        restarted.start()
    catalog = published_catalog(processor)
    assert {product["name"]: product["state"] for product in catalog["products"]} == {"a.fdp": "DECODED",
                                                                                      "b.fdp": "DETECTED"}
    assert catalog["auto_decode"] is False
    assert sorted(processor.output.objects) == ["catalog.json", "decoded/" + JSON_NAME]


def restart(processor, monkeypatch, work_dir=None):
    """A second processor on the same buckets, run through start() up to its first sleep"""
    restarted = processor_module.FPrimeDataProductProcessor("http://yamcs", "instance", str(processor.dictionary_path),
                                                            work_dir=work_dir or processor.work_dir)

    def stop(period):
        raise KeyboardInterrupt

    monkeypatch.setattr(processor_module.time, "sleep", stop)
    with pytest.raises(KeyboardInterrupt):
        restarted.start()
    return restarted


@pytest.mark.parametrize("failure", ["listing", "download", "staging", "exception"])
def test_processor_start_keeps_decoded_json_when_the_startup_scan_is_incomplete(processor, monkeypatch, failure):
    for i, name in enumerate(("a.fdp", "b.fdp")):
        processor.downlink.put(name, make_dp(seconds=SECONDS + i))
        processor.scan(from_scan=False)
        processor.catalog.request_decode(name)
        processor.catalog.decode_next(block=False)
    decoded = sorted(name for name in processor.output.objects if name.startswith("decoded/"))
    assert len(decoded) == 2
    if failure == "download":
        processor.downlink.failing_downloads.add("a.fdp")
    elif failure == "staging":
        monkeypatch.setattr(processor_module.DataProductCatalog, "local_path",
                            lambda self, name: self.directory / "failed.json" / "x")  # cannot be written
    elif failure == "exception":
        monkeypatch.setattr(processor_module.FPrimeDataProductProcessor, "_consider_object", lambda *args: 1 / 0)
    else:
        monkeypatch.setattr(processor.downlink, "list_objects", lambda prefix=None: 1 / 0)
    restarted = restart(processor, monkeypatch)
    assert sorted(name for name in processor.output.objects if name.startswith("decoded/")) == decoded
    assert len(list(restarted.catalog.json_dir.iterdir())) == 2
    monkeypatch.undo()
    processor.downlink.failing_downloads.clear()
    restarted.scan(from_scan=False)  # the next poll finds the products; their staged copies are still there
    for name in ("a.fdp", "b.fdp"):
        restarted.catalog.request_decode(name)
        restarted.catalog.decode_next(block=False)
    assert [product["state"] for product in restarted.catalog.list()] == ["DECODED", "DECODED"]


def test_processor_forgets_a_product_recreated_as_an_object_it_does_not_look_at(processor):
    processor.downlink.put("a.fdp", make_dp())
    processor.scan(from_scan=False)
    processor.catalog.request_decode("a.fdp")
    processor.catalog.decode_next(block=False)
    processor.downlink.put("a.fdp", b"x")
    processor.scan(from_scan=False)
    assert processor.catalog.list() == [] and "decoded/" + JSON_NAME not in processor.output.objects


def test_processor_accepts_a_linked_work_dir_named_by_the_operator(processor, monkeypatch, tmp_path):
    (tmp_path / "volume").mkdir()
    (tmp_path / "link").symlink_to(tmp_path / "volume")
    processor.downlink.put("a.fdp", make_dp())
    assert restart(processor, monkeypatch, work_dir=tmp_path / "link").catalog.list()[0]["name"] == "a.fdp"


def test_processor_start_removes_what_was_decoded_for_objects_that_are_gone(processor, monkeypatch):
    processor.downlink.put("a.fdp", make_dp())
    processor.scan(from_scan=False)
    processor.catalog.request_decode("a.fdp")
    processor.catalog.decode_next(block=False)
    processor.downlink.put("b.fdp", make_dp(seconds=SECONDS + 1))
    processor.scan(from_scan=False)
    processor.catalog.request_decode("b.fdp")
    processor.catalog.decode_next(block=False)
    del processor.downlink.objects["a.fdp"]  # removed while the processor is down
    restarted = restart(processor, monkeypatch)
    kept = dp_json_filename("DpDemoContainer", SECONDS + 1, USECONDS)
    assert sorted(processor.output.objects) == ["catalog.json", "decoded/" + kept]
    assert [path.name for path in restarted.catalog.json_dir.iterdir()] == [kept]
    assert list(restarted.catalog.objects_dir.iterdir()) == [restarted.catalog.local_path("b.fdp")]


def test_processor_clears_a_catalog_publish_error_when_publishing_recovers(processor):
    processor.output.failing_uploads.add("catalog.json")
    processor._publish_catalog(force=True)
    assert processor.last_error.startswith("publishing catalog.json failed")
    processor.output.failing_uploads.clear()
    processor._publish_catalog(force=True)
    assert processor.last_error is None


def test_processor_without_containers_does_not_read_the_downlink_bucket(processor, monkeypatch):
    monkeypatch.setattr(processor.catalog, "_enabled", False)
    processor.downlink.put("a.fdp", make_dp())
    listings = []
    processor.downlink.list_objects = lambda prefix=None: listings.append(prefix)
    assert processor.scan(from_scan=False) == 0 and listings == []


def test_work_dir_is_private_and_never_a_prepared_link(tmp_path, monkeypatch):
    work_dir = tmp_path / "work"
    processor_module.prepare_work_dir(work_dir)
    assert work_dir.stat().st_mode & 0o777 == 0o700
    (tmp_path / "elsewhere").mkdir()
    (tmp_path / "link").symlink_to(tmp_path / "elsewhere")
    with pytest.raises(PermissionError):
        processor_module.prepare_work_dir(tmp_path / "link")
    assert processor_module.default_work_dir("a") != processor_module.default_work_dir("b")
    work_dir.chmod(0o755)
    processor_module.prepare_work_dir(work_dir)
    assert work_dir.stat().st_mode & 0o777 == 0o700
    with monkeypatch.context() as patch:
        patch.setattr(processor_module.os, "getuid", lambda uid=os.getuid(): uid + 1)
        with pytest.raises(PermissionError):
            processor_module.prepare_work_dir(work_dir)
    shared = tmp_path / "shared"  # a directory the operator names is used as it is
    shared.mkdir()
    shared.chmod(0o775)
    processor_module.prepare_work_dir(shared, explicit=True)
    processor_module.prepare_work_dir(tmp_path / "link", explicit=True)
    assert shared.stat().st_mode & 0o777 == 0o775
    assert "FPRIME_DOWNLINK_DIR" not in str(processor_module.default_work_dir("a"))


def test_default_work_dir_is_per_instance(processor, monkeypatch, tmp_path):
    monkeypatch.setattr(processor_module.tempfile, "gettempdir", lambda: str(tmp_path))
    proc = processor_module.FPrimeDataProductProcessor("http://yamcs", "mission-a", str(processor.dictionary_path))
    assert proc.work_dir.parent == tmp_path and proc.work_dir.name.endswith("-mission-a")


def test_command_line_exits_1_when_the_processor_cannot_start(monkeypatch, tmp_path):
    from fprime_yamcs.dataproducts import __main__ as cli

    monkeypatch.setattr(cli.sys, "argv", ["fprime-yamcs-dataproducts", "--dictionary", str(tmp_path / "missing.json")])
    monkeypatch.setattr(cli, "FPrimeDataProductProcessor", lambda **kwargs: (_ for _ in ()).throw(OSError("no")))
    with pytest.raises(SystemExit) as exit_info:
        cli.main()
    assert exit_info.value.code == 1


def test_command_line_requires_a_dictionary(monkeypatch, capsys):
    from fprime_yamcs.dataproducts import __main__ as cli

    monkeypatch.delenv("FPRIME_DICTIONARY", raising=False)
    monkeypatch.setattr(cli.sys, "argv", ["fprime-yamcs-dataproducts"])
    with pytest.raises(SystemExit) as exit_info:
        cli.main()
    assert exit_info.value.code != 0
    assert "FPRIME_DICTIONARY" in capsys.readouterr().err


def test_processor_sizes_the_catalog_to_the_output_bucket(processor, tmp_path):
    assert processor.catalog._catalog_limit == 1000 - processor_module.BUCKET_HEADROOM
    with pytest.raises(FileNotFoundError):
        processor_module.FPrimeDataProductProcessor("http://yamcs", "instance", str(tmp_path / "missing.json"))
