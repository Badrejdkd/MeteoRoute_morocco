"""Tests de l'orchestration des écritures Gold, sans session Spark ni Delta réel."""
import sys
from types import ModuleType, SimpleNamespace
from unittest.mock import MagicMock

import pytest

pytest.importorskip("pyspark")
from analytics import gold_utils


def fake_delta(monkeypatch):
    delta = ModuleType("delta")
    tables = ModuleType("delta.tables")
    tables.DeltaTable = MagicMock()
    delta.tables = tables
    monkeypatch.setitem(sys.modules, "delta", delta)
    monkeypatch.setitem(sys.modules, "delta.tables", tables)
    return tables.DeltaTable


def test_creation_delta_protege_chemin_existant(monkeypatch):
    fake_delta(monkeypatch)
    monkeypatch.setattr(gold_utils, "table_exists", lambda *_: False)
    df = MagicMock()
    gold_utils.merge_delta(df, "chemin", "condition")
    df.write.format.assert_called_once_with("delta")
    df.write.format.return_value.mode.assert_called_once_with("errorifexists")
    df.write.format.return_value.mode.return_value.save.assert_called_once_with("chemin")


def test_merge_ignore_horodatage_gold_seul(monkeypatch):
    delta = fake_delta(monkeypatch)
    monkeypatch.setattr(gold_utils, "table_exists", lambda *_: True)
    df = MagicMock()
    df.columns = ["zone_id", "temperature_c", "gold_ingested_at_utc", "gold_job"]
    gold_utils.merge_delta(df, "chemin", "target.zone_id = source.zone_id")
    target = delta.forPath.return_value.alias.return_value
    merge = target.merge.return_value
    assert merge.whenMatchedUpdateAll.call_args.kwargs["condition"] == (
        "NOT (target.`zone_id` <=> source.`zone_id`) OR "
        "NOT (target.`temperature_c` <=> source.`temperature_c`)"
    )
    target.merge.assert_called_once_with(df.alias.return_value, "target.zone_id = source.zone_id")
    merge.whenMatchedUpdateAll.return_value.whenNotMatchedInsertAll.return_value.execute.assert_called_once_with()


def test_utc_force_pour_session():
    conf = MagicMock()
    gold_utils.set_utc(SimpleNamespace(conf=conf))
    conf.set.assert_called_once_with("spark.sql.session.timeZone", "UTC")
