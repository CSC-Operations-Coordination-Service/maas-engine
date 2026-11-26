"""The report of a document whose partition index is not the index it is in.

A consolidated quality disclaimer is partitioned on the month of last_modified.
When SAR-MPC revises it in a later month, the update is written to the index of
the first version, while its partition index names the new month. The bulk
result then named an index the report map did not know, and the report was
dropped with a debug line only (prod, 2026-11-25: #422 and #423).
"""

import datetime

from opensearchpy import Date, Keyword

from maas_model import MAASDocument

from maas_engine.engine.data import DataEngine


class MonthlyDocument(MAASDocument):
    """Partitioned like CdsQualityDisclaimer."""

    title = Keyword()
    last_modified = Date()

    _PARTITION_FIELD = "last_modified"
    _PARTITION_FIELD_FORMAT = "%Y-%m"

    class Index:
        name = "monthly-document"


class NoopEngine(DataEngine):
    ENGINE_ID = "TEST_NOOP"

    def action_iterator(self):
        yield from ()


def _document(doc_id, last_modified, index=None):
    document = MonthlyDocument(title="t", last_modified=last_modified)
    document.meta.id = doc_id
    if index:
        document.meta.index = index
    return document


def _reports(engine, *results):
    for result in results:
        engine._handle_es_result_for_report(result)
    return list(engine._generate_reports())


def test_update_in_the_index_of_the_first_version():
    engine = NoopEngine()
    document = _document(
        "422", datetime.datetime(2026, 11, 9, 14, 11, 53), "monthly-document-2026-10"
    )
    assert document.partition_index_name == "monthly-document-2026-11"

    engine.report(document)
    reports = _reports(
        engine,
        {"_index": "monthly-document-2026-10", "_id": "422", "result": "updated"},
    )

    assert len(reports) == 1
    assert reports[0].action == "update.monthly-document"
    assert reports[0].data_ids == ["422"]
    # the next engine reads the document where it is, not in the new month
    assert reports[0].document_indices == ["monthly-document-2026-10"]


def test_update_in_its_partition_index():
    engine = NoopEngine()
    document = _document(
        "421", datetime.datetime(2026, 10, 28, 18, 10, 44), "monthly-document-2026-10"
    )

    engine.report(document)
    reports = _reports(
        engine,
        {"_index": "monthly-document-2026-10", "_id": "421", "result": "updated"},
    )

    assert [r.document_indices for r in reports] == [["monthly-document-2026-10"]]


def test_creation():
    engine = NoopEngine()
    document = _document("424", datetime.datetime(2026, 11, 20))

    engine.report(document)
    reports = _reports(
        engine,
        {"_index": "monthly-document-2026-11", "_id": "424", "result": "created"},
    )

    assert len(reports) == 1
    assert reports[0].action == "new.monthly-document"
    assert reports[0].document_indices == ["monthly-document-2026-11"]


def test_unknown_result_sends_no_report():
    engine = NoopEngine()
    engine.report(_document("1", datetime.datetime(2026, 11, 20)))

    assert not _reports(
        engine, {"_index": "monthly-document-2026-11", "_id": "2", "result": "created"}
    )
