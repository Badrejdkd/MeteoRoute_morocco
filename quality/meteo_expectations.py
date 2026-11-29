"""Règles de qualité Great Expectations pour les données météo Silver."""

from __future__ import annotations

import great_expectations as gx
import great_expectations.expectations as gxe
from pyspark.sql import DataFrame
from uuid import uuid4

REQUIRED_COLUMNS = [
    "zone_id",
    "valid_time_utc",
    "fetched_at_utc",
    "data_type",
    "source_model",
    "temperature_c",
    "relative_humidity_pct",
    "precipitation_mm",
    "weather_code",
    "wind_speed_kmh",
    "wind_gusts_kmh",
    "quality_status",
]


def build_meteo_suite() -> gx.ExpectationSuite:
    """Construit les attentes de qualité météorologique."""

    gx.get_context(mode="ephemeral")

    suite = gx.ExpectationSuite(
        name="meteo_silver_quality"
    )

    # Présence des colonnes obligatoires
    for column in REQUIRED_COLUMNS:
        suite.add_expectation(
            gxe.ExpectColumnToExist(
                column=column
            )
        )

    # Absence de valeurs nulles
    for column in REQUIRED_COLUMNS:
        suite.add_expectation(
            gxe.ExpectColumnValuesToNotBeNull(
                column=column
            )
        )

    # Humidité comprise entre 0 et 100 %
    suite.add_expectation(
        gxe.ExpectColumnValuesToBeBetween(
            column="relative_humidity_pct",
            min_value=0,
            max_value=100,
        )
    )

    # Précipitations, vent et rafales positifs ou nuls
    for column in [
        "precipitation_mm",
        "wind_speed_kmh",
        "wind_gusts_kmh",
    ]:
        suite.add_expectation(
            gxe.ExpectColumnValuesToBeBetween(
                column=column,
                min_value=0,
            )
        )

    # Statut de qualité des données acceptées
    suite.add_expectation(
        gxe.ExpectColumnValuesToBeInSet(
            column="quality_status",
            value_set=["valid"],
        )
    )

    return suite
def validate_meteo_dataframe(df: DataFrame) -> dict:
    """Exécute les règles GX sur un DataFrame Spark."""

    context = gx.get_context(mode="ephemeral")

    suffix = uuid4().hex[:8]

    # Source de données Spark
    datasource = context.data_sources.add_spark(
        name=f"meteo_spark_{suffix}"
    )

    # DataFrame à contrôler
    asset = datasource.add_dataframe_asset(
        name="meteo_silver"
    )

    # Définition du batch
    batch_definition = asset.add_batch_definition_whole_dataframe(
        name="meteo_batch"
    )

    # Enregistrement de la suite
    suite = context.suites.add_or_update(
        build_meteo_suite()
    )

    # Définition de la validation
    validation_definition = gx.ValidationDefinition(
        name=f"meteo_validation_{suffix}",
        data=batch_definition,
        suite=suite,
    )

    validation_definition = context.validation_definitions.add(
        validation_definition
    )

    # Exécution des contrôles
    result = validation_definition.run(
        batch_parameters={"dataframe": df}
    )

    return result.to_json_dict()
