"""Great Expectations quality checks for Silver OSM roads."""

from __future__ import annotations

from uuid import uuid4

import great_expectations as gx

from pyspark.sql import DataFrame


REQUIRED_COLUMNS = [
    "road_segment_id",
    "osm_id",
    "snapshot_date",
    "snapshot_sha256",
    "geometry_sha256",
    "fclass",
    "road_class_group",
    "geometry_wkb",
    "geometry_crs",
    "source_geometry_crs",
    "geometry_type",
    "length_m",
    "min_lon",
    "min_lat",
    "max_lon",
    "max_lat",
    "quality_status",
    "source_url",
    "license"
]


ALLOWED_GEOMETRY_TYPES = [
    "LineString",
    "MultiLineString"
]


ALLOWED_ROAD_GROUPS = [
    "motorway",
    "trunk",
    "primary",
    "secondary",
    "tertiary",
    "local"
]
def build_osm_suite():
    """Construit la suite de contrôles qualité OSM."""

    gx.get_context(mode="ephemeral")

    suite = gx.ExpectationSuite(
        name="osm_silver_quality"
    )

    # 1. Existence des colonnes obligatoires
    for column in REQUIRED_COLUMNS:
        suite.add_expectation(
            gx.expectations.ExpectColumnToExist(
                column=column
            )
        )

    # 2. Absence de valeurs NULL
    for column in REQUIRED_COLUMNS:
        suite.add_expectation(
            gx.expectations.ExpectColumnValuesToNotBeNull(
                column=column
            )
        )

    # 3. Types géométriques autorisés
    suite.add_expectation(
        gx.expectations.ExpectColumnValuesToBeInSet(
            column="geometry_type",
            value_set=ALLOWED_GEOMETRY_TYPES
        )
    )

    # 4. Familles routières autorisées
    suite.add_expectation(
        gx.expectations.ExpectColumnValuesToBeInSet(
            column="road_class_group",
            value_set=ALLOWED_ROAD_GROUPS
        )
    )

    # 5. CRS normalisé
    suite.add_expectation(
        gx.expectations.ExpectColumnValuesToBeInSet(
            column="geometry_crs",
            value_set=["EPSG:4326"]
        )
    )

    # 6. Longueur strictement positive
    suite.add_expectation(
        gx.expectations.ExpectColumnValuesToBeBetween(
            column="length_m",
            min_value=0,
            strict_min=True
        )
    )

    # 7. Validité des longitudes
    for column in ["min_lon", "max_lon"]:
        suite.add_expectation(
            gx.expectations.ExpectColumnValuesToBeBetween(
                column=column,
                min_value=-180,
                max_value=180
            )
        )

    # 8. Validité des latitudes
    for column in ["min_lat", "max_lat"]:
        suite.add_expectation(
            gx.expectations.ExpectColumnValuesToBeBetween(
                column=column,
                min_value=-90,
                max_value=90
            )
        )

    # 9. Cohérence des limites géographiques
    suite.add_expectation(
        gx.expectations.ExpectColumnPairValuesAToBeGreaterThanB(
            column_A="max_lon",
            column_B="min_lon",
            or_equal=True
        )
    )

    suite.add_expectation(
        gx.expectations.ExpectColumnPairValuesAToBeGreaterThanB(
            column_A="max_lat",
            column_B="min_lat",
            or_equal=True
        )
    )

    # 10. Statut qualité
    suite.add_expectation(
        gx.expectations.ExpectColumnValuesToBeInSet(
            column="quality_status",
            value_set=["valid"]
        )
    )

    # 11. Unicité de la clé métier
    suite.add_expectation(
        gx.expectations.ExpectCompoundColumnsToBeUnique(
            column_list=[
                "snapshot_sha256",
                "osm_id",
                "geometry_sha256"
            ]
        )
    )

    return suite
def validate_osm_dataframe(
    dataframe: DataFrame
) -> dict:
    """Exécute les contrôles Great Expectations sur Spark."""

    context = gx.get_context(
        mode="ephemeral"
    )

    suffix = uuid4().hex[:8]

    datasource = context.data_sources.add_spark(
        name=f"osm_spark_{suffix}"
    )

    asset = datasource.add_dataframe_asset(
        name=f"osm_dataframe_{suffix}"
    )

    batch_definition = (
        asset.add_batch_definition_whole_dataframe(
            name=f"osm_batch_{suffix}"
        )
    )

    suite = build_osm_suite()

    suite = context.suites.add_or_update(
        suite
    )

    validation_definition = gx.ValidationDefinition(
        name=f"osm_validation_{suffix}",
        data=batch_definition,
        suite=suite
    )

    validation_definition = (
        context.validation_definitions.add(
            validation_definition
        )
    )

    result = validation_definition.run(
        batch_parameters={
            "dataframe": dataframe
        }
    )

    return result.to_json_dict()