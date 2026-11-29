
"""Tests R2 du blocage de publication en cas d'échec qualité."""

from unittest.mock import MagicMock, Mock

import pytest

from processing.batch import meteo_archive_to_silver as archive
from processing.streaming import meteo_forecast_to_silver as forecast
from processing.batch import osm_roads_to_silver as osm


BRONZE_TEST = "/tmp/r2_test_bronze"
SILVER_TEST = "/tmp/r2_test_silver"
REPORT_TEST = "/tmp/r2_quality_report.json"


# ============================================================
# 1. Helpers communs
# ============================================================

def make_dataframe(count=1):
    """Construit un DataFrame Spark simulé."""

    df = MagicMock()

    df.count.return_value = count
    df.persist.return_value = df
    df.unpersist.return_value = df

    df.select.return_value = df
    df.distinct.return_value = df

    df.groupBy.return_value.count.return_value.collect.return_value = [
        {
            "temporal_type": "future_forecast",
            "count": count,
        }
    ]

    return df


def make_quality_result(success):
    """Construit un résultat GX synthétique."""

    return {
        "success": success,
        "statistics": {
            "evaluated_expectations": 1,
            "successful_expectations": int(success),
            "unsuccessful_expectations": int(not success),
            "success_percent": 100.0 if success else 0.0,
        },
        "results": [],
    }


def patch_function(monkeypatch, module, name, result):
    """Remplace une fonction et retourne son mock."""

    mocked = Mock(return_value=result)

    monkeypatch.setattr(module, name, mocked)

    return mocked


# ============================================================
# 2. Fixture du pipeline historique
# ============================================================

@pytest.fixture
def archive_pipeline(monkeypatch):

    spark = MagicMock()

    bronze = make_dataframe(1)
    validated = make_dataframe(1)
    checked = make_dataframe(1)
    valid = make_dataframe(1)
    rejected = make_dataframe(0)
    final = make_dataframe(1)

    patch_function(
        monkeypatch, archive, "read_bronze", bronze
    )

    patch_function(
        monkeypatch, archive, "parse_payloads", bronze
    )

    patch_function(
        monkeypatch, archive, "validate_structure", validated
    )

    patch_function(
        monkeypatch, archive, "split_valid_blocks",
        (valid, rejected)
    )

    patch_function(
        monkeypatch, archive, "flatten_hourly", valid
    )

    patch_function(
        monkeypatch, archive, "validate_observations", checked
    )

    patch_function(
        monkeypatch, archive, "split_valid_observations",
        (valid, rejected)
    )

    patch_function(
        monkeypatch, archive, "quarantine_rejections",
        {
            "rejected_blocks": 0,
            "rejected_rows": 0,
        }
    )

    patch_function(
        monkeypatch, archive, "deduplicate_observations", final
    )

    coverage = patch_function(
        monkeypatch, archive, "check_temporal_coverage",
        {
            "success": True,
            "coverage_by_zone": [
                {
                    "first_hour": "2021-01-01 00:00:00",
                    "last_hour": "2025-12-31 23:00:00",
                    "distinct_hours": 43824,
                }
            ],
        }
    )

    quality = patch_function(
        monkeypatch, archive, "run_quality_checks",
        make_quality_result(True)
    )

    writer = patch_function(
        monkeypatch, archive, "write_silver", 1
    )

    reporter = patch_function(
        monkeypatch, archive, "save_quality_report",
        REPORT_TEST
    )

    return {
        "spark": spark,
        "final": final,
        "coverage": coverage,
        "quality": quality,
        "writer": writer,
        "reporter": reporter,
        "cached": [validated, checked, final],
    }


# ============================================================
# 3. Tests du pipeline historique
# ============================================================

def test_archive_gx_failure_blocks_publication(
    archive_pipeline,
):

    p = archive_pipeline

    p["quality"].return_value = make_quality_result(False)

    with pytest.raises(
        RuntimeError,
        match="Publication Silver bloquée",
    ):
        archive.run(
            p["spark"],
            BRONZE_TEST,
            SILVER_TEST,
        )

    p["quality"].assert_called_once_with(p["final"])
    p["writer"].assert_not_called()
    p["reporter"].assert_called_once()

    args = p["reporter"].call_args.args

    assert args[1]["success"] is False
    assert args[2]["publication_status"] == "blocked"

    for df in p["cached"]:
        df.unpersist.assert_called()


def test_archive_gx_success_allows_publication(
    archive_pipeline,
):

    p = archive_pipeline

    result = archive.run(
        p["spark"],
        BRONZE_TEST,
        SILVER_TEST,
    )

    p["quality"].assert_called_once_with(p["final"])

    p["writer"].assert_called_once_with(
        p["final"],
        SILVER_TEST,
    )

    p["reporter"].assert_called_once()

    assert result["publication_status"] == "success"
    assert result["silver_rows_processed"] == 1
    assert result["report_path"] == REPORT_TEST

    for df in p["cached"]:
        df.unpersist.assert_called()


def test_archive_incomplete_coverage_blocks_publication(
    archive_pipeline,
):

    p = archive_pipeline

    p["coverage"].return_value["coverage_by_zone"][0][
        "distinct_hours"
    ] = 43823

    with pytest.raises(
        RuntimeError,
        match="Publication Silver bloquée",
    ):
        archive.run(
            p["spark"],
            BRONZE_TEST,
            SILVER_TEST,
        )

    p["quality"].assert_called_once()
    p["writer"].assert_not_called()
    p["reporter"].assert_called_once()

    args = p["reporter"].call_args.args

    assert args[1]["success"] is True
    assert args[2]["publication_status"] == "blocked"

    coverage = args[2]["temporal_coverage"]

    assert coverage["period_complete"] is False
    assert coverage["success"] is False


# ============================================================
# 4. Fixture du pipeline Forecast
# ============================================================

@pytest.fixture
def forecast_pipeline(monkeypatch):

    bronze = make_dataframe(1)
    validated = make_dataframe(1)
    checked = make_dataframe(1)
    valid = make_dataframe(1)
    rejected = make_dataframe(0)
    final = make_dataframe(1)

    patch_function(
        monkeypatch, forecast, "parse_payloads", bronze
    )

    patch_function(
        monkeypatch, forecast, "validate_structure", validated
    )

    patch_function(
        monkeypatch, forecast, "split_valid_blocks",
        (valid, rejected)
    )

    patch_function(
        monkeypatch, forecast, "flatten_observations", valid
    )

    patch_function(
        monkeypatch, forecast, "validate_observations", checked
    )

    patch_function(
        monkeypatch, forecast, "split_valid_observations",
        (valid, rejected)
    )

    patch_function(
        monkeypatch, forecast, "quarantine_rejections",
        {
            "rejected_blocks": 0,
            "rejected_rows": 0,
        }
    )

    patch_function(
        monkeypatch, forecast, "deduplicate_observations", final
    )

    quality = patch_function(
        monkeypatch, forecast, "run_quality_checks",
        make_quality_result(True)
    )

    writer = patch_function(
        monkeypatch, forecast, "write_silver", 1
    )

    reporter = patch_function(
        monkeypatch, forecast, "save_quality_report",
        REPORT_TEST
    )

    return {
        "bronze": bronze,
        "final": final,
        "quality": quality,
        "writer": writer,
        "reporter": reporter,
        "cached": [bronze, validated, checked, final],
    }


# ============================================================
# 5. Tests du pipeline Forecast
# ============================================================

def test_forecast_gx_failure_blocks_publication(
    forecast_pipeline,
):

    p = forecast_pipeline

    p["quality"].return_value = make_quality_result(False)

    with pytest.raises(
        RuntimeError,
        match="échec Great Expectations",
    ):
        forecast.process_batch(
            p["bronze"],
            7,
            SILVER_TEST,
        )

    p["quality"].assert_called_once_with(p["final"])
    p["writer"].assert_not_called()
    p["reporter"].assert_called_once()

    args = p["reporter"].call_args.args

    assert args[1]["success"] is False
    assert args[2]["publication_status"] == "blocked"
    assert args[3] == 7
    assert args[4] == SILVER_TEST

    for df in p["cached"]:
        df.unpersist.assert_called()


def test_forecast_gx_success_allows_publication(
    forecast_pipeline,
):

    p = forecast_pipeline

    result = forecast.process_batch(
        p["bronze"],
        8,
        SILVER_TEST,
    )

    p["quality"].assert_called_once_with(p["final"])

    p["writer"].assert_called_once_with(
        p["final"],
        SILVER_TEST,
    )

    p["reporter"].assert_called_once()

    assert result["batch_id"] == 8
    assert result["publication_status"] == "success"
    assert result["silver_rows_processed"] == 1
    assert result["report_path"] == REPORT_TEST

    for df in p["cached"]:
        df.unpersist.assert_called()


def test_forecast_empty_batch_does_not_publish(
    forecast_pipeline,
):

    p = forecast_pipeline

    p["bronze"].count.return_value = 0

    result = forecast.process_batch(
        p["bronze"],
        9,
        SILVER_TEST,
    )

    p["quality"].assert_not_called()
    p["writer"].assert_not_called()
    p["reporter"].assert_not_called()

    assert result["batch_id"] == 9
    assert result["bronze_blocks"] == 0
    assert result["publication_status"] == "empty"

    p["bronze"].unpersist.assert_called()


def test_forecast_no_valid_observations_does_not_publish(
    forecast_pipeline,
):

    p = forecast_pipeline

    p["final"].count.return_value = 0

    p["final"].groupBy.return_value.count.return_value.collect.return_value = []

    result = forecast.process_batch(
        p["bronze"],
        10,
        SILVER_TEST,
    )

    p["quality"].assert_not_called()
    p["writer"].assert_not_called()
    p["reporter"].assert_called_once()

    assert result["publication_status"] == "no_valid_observations"
    assert result["silver_rows_processed"] == 0
    assert result["final_observations"] == 0

    args = p["reporter"].call_args.args

    assert args[1]["success"] is None

    for df in p["cached"]:
        df.unpersist.assert_called()


# ============================================================
# 6. Fixture du pipeline OSM
# ============================================================

@pytest.fixture
def osm_pipeline(monkeypatch):

    spark = MagicMock()

    bronze = make_dataframe(1)
    selected = make_dataframe(1)
    excluded = make_dataframe(0)

    metadata = make_dataframe(1)
    geometries = make_dataframe(1)

    valid = make_dataframe(1)
    rejected = make_dataframe(0)

    prepared = make_dataframe(1)
    prepared.columns = list(osm.SILVER_COLUMNS)

    final = make_dataframe(1)

    patch_function(
        monkeypatch, osm, "read_bronze", bronze
    )

    patch_function(
        monkeypatch, osm, "filter_road_classes",
        (selected, excluded)
    )

    patch_function(
        monkeypatch, osm, "add_road_class_group", selected
    )

    patch_function(
        monkeypatch, osm, "validate_metadata", metadata
    )

    patch_function(
        monkeypatch, osm, "split_valid_metadata",
        (valid, rejected)
    )

    patch_function(
        monkeypatch, osm, "add_road_identifiers", valid
    )

    patch_function(
        monkeypatch, osm, "validate_geometries", geometries
    )

    patch_function(
        monkeypatch, osm, "split_valid_geometries",
        (valid, rejected)
    )

    patch_function(
        monkeypatch, osm, "quarantine_rejections",
        {
            "rejected_metadata": 0,
            "rejected_geometries": 0,
        }
    )

    patch_function(
        monkeypatch, osm, "prepare_silver", prepared
    )

    patch_function(
        monkeypatch, osm, "deduplicate_roads", final
    )

    patch_function(
        monkeypatch, osm, "compute_geometry_statistics",
        {
            "total_length_m": 1450.0,
        }
    )

    quality = patch_function(
        monkeypatch, osm, "validate_osm_dataframe",
        make_quality_result(True)
    )

    writer = patch_function(
        monkeypatch, osm, "write_silver", 1
    )

    reporter = patch_function(
        monkeypatch, osm, "save_quality_report",
        REPORT_TEST
    )

    return {
        "spark": spark,
        "final": final,
        "quality": quality,
        "writer": writer,
        "reporter": reporter,
        "cached": [
            bronze,
            selected,
            metadata,
            geometries,
            final,
        ],
    }


# ============================================================
# 7. Tests du pipeline OSM
# ============================================================

def test_osm_gx_failure_blocks_publication(
    osm_pipeline,
):

    p = osm_pipeline

    p["quality"].return_value = make_quality_result(False)

    with pytest.raises(
        RuntimeError,
        match="Publication Silver bloquée",
    ):
        osm.run(
            p["spark"],
            BRONZE_TEST,
            SILVER_TEST,
        )

    p["quality"].assert_called_once_with(p["final"])
    p["writer"].assert_not_called()
    p["reporter"].assert_called_once()

    kwargs = p["reporter"].call_args.kwargs

    assert kwargs["status"] == "blocked"
    assert kwargs["quality_result"]["success"] is False
    assert kwargs["counters"]["silver_processed_rows"] == 0
    assert kwargs["silver_table"] == SILVER_TEST

    for df in p["cached"]:
        df.unpersist.assert_called()


def test_osm_gx_success_allows_publication(
    osm_pipeline,
):

    p = osm_pipeline

    result = osm.run(
        p["spark"],
        BRONZE_TEST,
        SILVER_TEST,
    )

    p["quality"].assert_called_once_with(p["final"])

    p["writer"].assert_called_once_with(
        p["spark"],
        p["final"],
        SILVER_TEST,
    )

    p["reporter"].assert_called_once()

    kwargs = p["reporter"].call_args.kwargs

    assert kwargs["status"] == "success"

    assert result["status"] == "success"
    assert result["quality_success"] is True
    assert result["counters"]["silver_processed_rows"] == 1
    assert result["report_path"] == REPORT_TEST

    for df in p["cached"]:
        df.unpersist.assert_called()


def test_osm_no_valid_roads_blocks_publication(
    osm_pipeline,
):

    p = osm_pipeline

    p["final"].count.return_value = 0

    with pytest.raises(
        RuntimeError,
        match="Aucune route valide",
    ):
        osm.run(
            p["spark"],
            BRONZE_TEST,
            SILVER_TEST,
        )

    p["quality"].assert_not_called()
    p["writer"].assert_not_called()
    p["reporter"].assert_called_once()

    kwargs = p["reporter"].call_args.kwargs

    assert kwargs["status"] == "blocked"
    assert kwargs["quality_result"]["success"] is False
    assert kwargs["quality_result"]["reason"] == "NO_VALID_ROADS"

    for df in p["cached"]:
        df.unpersist.assert_called()
