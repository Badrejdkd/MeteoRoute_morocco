"""Tests du mécanisme d'attente Bronze au démarrage du streaming Silver."""

from unittest.mock import MagicMock

import pytest

from processing.streaming import meteo_forecast_to_silver as forecast


BRONZE_TABLE = "s3a://bronze/meteo_forecast_raw"


@pytest.fixture
def startup_mocks(monkeypatch):
    """Simule Delta Lake et le temps sans attente réelle."""

    spark = MagicMock()
    clock = {"now": 0.0}

    is_delta_table = MagicMock(return_value=True)

    def fake_monotonic():
        return clock["now"]

    def fake_sleep(seconds):
        clock["now"] += seconds

    sleep = MagicMock(side_effect=fake_sleep)

    monkeypatch.setattr(
        forecast.DeltaTable,
        "isDeltaTable",
        is_delta_table,
    )

    monkeypatch.setattr(
        forecast.time,
        "monotonic",
        fake_monotonic,
    )

    monkeypatch.setattr(
        forecast.time,
        "sleep",
        sleep,
    )

    return spark, is_delta_table, sleep, clock


def test_bronze_immediately_available(startup_mocks):
    spark, exists, sleep, clock = startup_mocks

    forecast.wait_for_bronze_table(spark, BRONZE_TABLE)

    exists.assert_called_once_with(spark, BRONZE_TABLE)
    sleep.assert_not_called()

    assert clock["now"] == 0


def test_bronze_available_after_retries(startup_mocks):
    spark, exists, sleep, clock = startup_mocks

    exists.side_effect = [False, False, True]

    forecast.wait_for_bronze_table(
        spark,
        BRONZE_TABLE,
        timeout_seconds=30,
        poll_seconds=10,
    )

    assert exists.call_count == 3
    assert sleep.call_count == 2
    assert clock["now"] == 20


def test_bronze_timeout(startup_mocks):
    spark, exists, sleep, clock = startup_mocks

    exists.return_value = False

    with pytest.raises(TimeoutError, match="Bronze"):
        forecast.wait_for_bronze_table(
            spark,
            BRONZE_TABLE,
            timeout_seconds=30,
            poll_seconds=10,
        )

    assert clock["now"] == 30
    assert sleep.call_count == 3


def test_wait_does_not_exceed_remaining_time(startup_mocks):
    spark, exists, sleep, clock = startup_mocks

    exists.return_value = False

    with pytest.raises(TimeoutError):
        forecast.wait_for_bronze_table(
            spark,
            BRONZE_TABLE,
            timeout_seconds=25,
            poll_seconds=10,
        )

    delays = [
        call.args[0]
        for call in sleep.call_args_list
    ]

    assert delays == [10, 10, 5]
    assert clock["now"] == 25


def test_minio_access_error_is_propagated(startup_mocks):
    spark, exists, sleep, clock = startup_mocks

    exists.side_effect = PermissionError(
        "Access denied to MinIO"
    )

    with pytest.raises(
        PermissionError,
        match="Access denied",
    ):
        forecast.wait_for_bronze_table(
            spark,
            BRONZE_TABLE,
        )

    exists.assert_called_once()
    sleep.assert_not_called()


def test_zero_timeout_available_table(startup_mocks):
    spark, exists, sleep, clock = startup_mocks

    forecast.wait_for_bronze_table(
        spark,
        BRONZE_TABLE,
        timeout_seconds=0,
    )

    exists.assert_called_once()
    sleep.assert_not_called()


def test_zero_timeout_missing_table(startup_mocks):
    spark, exists, sleep, clock = startup_mocks

    exists.return_value = False

    with pytest.raises(TimeoutError):
        forecast.wait_for_bronze_table(
            spark,
            BRONZE_TABLE,
            timeout_seconds=0,
        )

    exists.assert_called_once()
    sleep.assert_not_called()


@pytest.mark.parametrize(
    "timeout",
    [
        -1,
        float("nan"),
        float("inf"),
        float("-inf"),
    ],
)
def test_invalid_timeout(startup_mocks, timeout):
    spark, exists, sleep, clock = startup_mocks

    with pytest.raises(ValueError):
        forecast.wait_for_bronze_table(
            spark,
            BRONZE_TABLE,
            timeout_seconds=timeout,
        )

    exists.assert_not_called()
    sleep.assert_not_called()


@pytest.mark.parametrize(
    "interval",
    [
        0,
        -1,
        float("nan"),
        float("inf"),
        float("-inf"),
    ],
)
def test_invalid_poll_interval(startup_mocks, interval):
    spark, exists, sleep, clock = startup_mocks

    with pytest.raises(ValueError):
        forecast.wait_for_bronze_table(
            spark,
            BRONZE_TABLE,
            poll_seconds=interval,
        )

    exists.assert_not_called()
    sleep.assert_not_called()