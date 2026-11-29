"""Tests unitaires R2 : jointure spatiale Silver vers Gold."""
from datetime import date, datetime

import pytest
import shapely
from shapely.geometry import LineString, MultiLineString, Point, Polygon, GeometryCollection, box
from pyproj import Geod
from pyspark.sql import functions as F, types as T

from spatial import build_bridge_zone_road as job
from spatial import build_zone_buffers as buffers_job

HASH = 'a' * 64
GEOD = Geod(ellps='WGS84')
BUFFER = box(-7.7, 33.5, -7.5, 33.7)
INSIDE = LineString([(-7.65, 33.6), (-7.55, 33.6)])
PARTIAL = LineString([(-7.8, 33.6), (-7.6, 33.6)])
OUTSIDE = LineString([(-7.9, 33.6), (-7.8, 33.6)])
TOUCH = LineString([(-7.8, 33.5), (-7.7, 33.5)])


def buffer_record(zone_id='CAS', geometry=BUFFER, **changes):
    record = dict(zone_id=zone_id, zone_name=zone_id, buffer_radius_km=10.0,
                  geometry_wkb=shapely.to_wkb(geometry), geometry_crs='EPSG:4326', pilot=True)
    record.update(changes)
    return record


def road_record(geometry=INSIDE, **changes):
    record = dict(road_segment_id='road-1', osm_id='123', snapshot_date=date(2026,11,26),
                  snapshot_sha256=HASH, fclass='primary', road_class_group='primary',
                  name='Route Test', ref='N1', length_m=float(GEOD.geometry_length(geometry)),
                  geometry_wkb=shapely.to_wkb(geometry), geometry_crs='EPSG:4326',
                  license='ODbL', attribution='OpenStreetMap contributors',
                  geometry_type=geometry.geom_type, quality_status='valid',
                  downloaded_at_utc=datetime(2026,11,28,10))
    record.update(changes)
    return record


ROAD_SCHEMA = T.StructType([
    T.StructField(k, t) for k,t in [
        ('road_segment_id',T.StringType()), ('osm_id',T.StringType()),
        ('snapshot_date',T.DateType()), ('snapshot_sha256',T.StringType()),
        ('fclass',T.StringType()), ('road_class_group',T.StringType()),
        ('name',T.StringType()), ('ref',T.StringType()), ('length_m',T.DoubleType()),
        ('geometry_wkb',T.BinaryType()), ('geometry_crs',T.StringType()),
        ('license',T.StringType()), ('attribution',T.StringType()),
        ('geometry_type',T.StringType()), ('quality_status',T.StringType()),
        ('downloaded_at_utc',T.TimestampType())]])


def roads_df(spark, *records):
    return spark.createDataFrame(list(records) or [road_record()], ROAD_SCHEMA)


@pytest.fixture
def gold(spark):
    record = job.build_association(road_record(), buffer_record(), INSIDE, BUFFER)
    return (spark.createDataFrame([record], job.BRIDGE_SCHEMA)
            .withColumn('gold_ingested_at_utc', F.current_timestamp())
            .withColumn('gold_job', F.lit(job.JOB_NAME)))


@pytest.fixture
def real_buffers(spark):
    return buffers_job.build_buffers_spark_dataframe(spark)


# 1. Selection des sources

def test_latest_snapshot(spark):
    df = roads_df(spark, road_record(snapshot_date=date(2026,11,25)),
                  road_record(snapshot_sha256='b'*64),
                  road_record(snapshot_sha256='c'*64, downloaded_at_utc=datetime(2026,11,28,11)))
    rows = job.select_latest_snapshot(df).collect()
    assert len(rows) == 1
    assert rows[0].snapshot_sha256 == 'c'*64


def test_empty_snapshot(spark):
    with pytest.raises(ValueError):
        job.select_latest_snapshot(roads_df(spark).limit(0))


def test_select_radius(spark, real_buffers):
    combined = real_buffers.unionByName(real_buffers.withColumn('buffer_radius_km', F.lit(5.0)))
    selected = job.select_buffers(combined, 5.0)
    assert selected.count() == 15
    assert selected.first().buffer_radius_km == 5.0


def test_select_pilots(real_buffers):
    assert job.select_buffers(real_buffers, 10.0, True).count() == 5


@pytest.mark.parametrize('radius', [0., -1., float('nan'), float('inf'), 99.])
def test_invalid_or_missing_radius(real_buffers, radius):
    with pytest.raises(ValueError):
        job.select_buffers(real_buffers, radius)


def test_valid_roads(spark):
    assert job.validate_roads(roads_df(spark))['success']


@pytest.mark.parametrize('changes', [dict(length_m=0.), dict(length_m=float('nan')),
    dict(geometry_crs='EPSG:3857'), dict(geometry_wkb=b''), dict(quality_status='invalid'),
    dict(geometry_type='Point'), dict(osm_id=None)])
def test_invalid_roads(spark, changes):
    with pytest.raises(ValueError):
        job.validate_roads(roads_df(spark, road_record(**changes)))


def test_duplicate_roads(spark):
    with pytest.raises(ValueError):
        job.validate_roads(roads_df(spark, road_record(), road_record()))


def test_multiple_snapshots(spark):
    with pytest.raises(ValueError):
        job.validate_roads(roads_df(spark, road_record(), road_record(road_segment_id='road-2', snapshot_sha256='b'*64)))


def test_validate_buffers(real_buffers):
    assert job.validate_buffers(real_buffers)['success']


@pytest.mark.parametrize('mode', ['missing','duplicate','wrong_crs','wrong_radius'])
def test_invalid_buffers(real_buffers, mode):
    df = real_buffers
    if mode == 'missing':
        df = df.filter(F.col('zone_id') != 'CAS')
    elif mode == 'duplicate':
        df = df.unionByName(df.filter(F.col('zone_id') == 'CAS'))
    elif mode == 'wrong_crs':
        df = df.withColumn('geometry_crs', F.lit('EPSG:3857'))
    else:
        df = df.withColumn('buffer_radius_km', F.lit(5.0))
    with pytest.raises(ValueError):
        job.validate_buffers(df)


def test_collect_buffers(real_buffers):
    records = job.collect_buffer_records(real_buffers)
    assert len(records) == 15
    assert all(isinstance(r['geometry_wkb'], bytes) for r in records)
    assert [r['zone_id'] for r in records] == sorted(r['zone_id'] for r in records)


# 2. Index et geometries

def test_spatial_index():
    tree, geometries = job.build_spatial_index([buffer_record(), buffer_record('OTHER', box(0,0,1,1))])
    assert len(geometries) == 2
    assert list(tree.query(INSIDE, predicate='intersects')) == [0]


@pytest.mark.parametrize('records', [[], [buffer_record(geometry_crs='EPSG:3857')],
    [buffer_record(geometry=Point(0,0))], [buffer_record(geometry=Polygon())]])
def test_invalid_index(records):
    with pytest.raises(ValueError):
        job.build_spatial_index(records)


@pytest.mark.parametrize('geometry', [None, Point(0,0), Polygon(), LineString()])
def test_no_linear_parts(geometry):
    assert job.extract_linear_parts(geometry) == []
    assert job.compute_geodesic_length(geometry) == 0.0


def test_extract_collection():
    collection = GeometryCollection([INSIDE, Point(0,0), MultiLineString([PARTIAL, OUTSIDE])])
    assert len(job.extract_linear_parts(collection)) == 3


def test_full_intersection():
    assert job.compute_intersection(INSIDE, BUFFER).equals(INSIDE)


def test_partial_intersection():
    result = job.compute_intersection(PARTIAL, BUFFER)
    assert result.equals(LineString([(-7.7,33.6),(-7.6,33.6)]))


@pytest.mark.parametrize('geometry', [OUTSIDE, TOUCH, None, LineString()])
def test_no_intersection(geometry):
    assert job.compute_intersection(geometry, BUFFER) is None


def test_multiline_intersection():
    road = MultiLineString([INSIDE, LineString([(-7.65,33.55),(-7.55,33.55)])])
    assert job.compute_intersection(road, BUFFER).geom_type == 'MultiLineString'


def test_invalid_road_type():
    with pytest.raises(ValueError):
        job.compute_intersection(Point(-7.6,33.6), BUFFER)


def test_geodesic_length():
    _,_,expected = GEOD.inv(-7.65,33.6,-7.55,33.6)
    assert job.compute_geodesic_length(INSIDE) == pytest.approx(expected)


def test_multiline_length():
    assert job.compute_geodesic_length(MultiLineString([INSIDE,PARTIAL])) == pytest.approx(
        job.compute_geodesic_length(INSIDE)+job.compute_geodesic_length(PARTIAL))


@pytest.mark.parametrize('total,covered,expected', [(100.,0.,0.),(100.,50.,.5),(100.,100.,1.),(100.,100.00001,1.)])
def test_coverage_ratio(total, covered, expected):
    assert job.compute_coverage_ratio(total,covered) == pytest.approx(expected)


@pytest.mark.parametrize('total,covered', [(0.,0.),(-1.,0.),(100.,-1.),(100.,101.),
    (float('nan'),1.),(100.,float('nan')),(float('inf'),1.),(100.,float('inf'))])
def test_invalid_ratio(total,covered):
    with pytest.raises(ValueError):
        job.compute_coverage_ratio(total,covered)


def test_partial_metrics():
    metrics = job.compute_intersection_metrics(PARTIAL, job.compute_intersection(PARTIAL,BUFFER))
    assert 0 < metrics['coverage_ratio'] < 1
    assert metrics['coverage_ratio'] == pytest.approx(metrics['intersection_length_m']/metrics['road_length_m'])


def test_decode_road():
    assert job.decode_road_geometry(road_record()).equals(INSIDE)


def test_association():
    result = job.build_association(road_record(),buffer_record(),INSIDE,BUFFER)
    assert set(result) == set(job.BRIDGE_SCHEMA.fieldNames())
    assert result['coverage_ratio'] == 1.0
    assert result['quality_status'] == 'valid'
    assert result['zone_id'] == 'CAS'
    assert shapely.from_wkb(result['intersection_wkb']).equals(INSIDE)


def test_point_contact_not_published():
    assert job.build_association(road_record(TOUCH),buffer_record(),TOUCH,BUFFER) is None


def test_multiple_zone_associations():
    records = [buffer_record(),buffer_record('OTHER',box(-7.68,33.55,-7.52,33.65))]
    tree, geometries = job.build_spatial_index(records)
    result = job.process_road(road_record(),tree,records,geometries)
    assert {r['zone_id'] for r in result} == {'CAS','OTHER'}


# 3. Spark et qualite Gold

def test_distributed_bridge(spark):
    roads = roads_df(spark,road_record(),road_record(OUTSIDE,road_segment_id='road-2'))
    df = job.build_bridge_dataframe(spark,roads,[buffer_record()])
    assert df.columns == job.GOLD_COLUMNS
    assert len(df.columns) == 23
    rows = df.collect()
    assert len(rows) == 1
    assert rows[0].road_segment_id == 'road-1'
    assert rows[0].gold_job == job.JOB_NAME


def test_valid_bridge(gold):
    stats = job.validate_bridge(gold,[buffer_record()])
    assert stats['success']
    assert stats['duplicate_keys'] == 0


@pytest.mark.parametrize('column,value,counter', [
    ('coverage_ratio',1.5,'invalid_metrics'),('coverage_ratio',0.5,'inconsistent_ratios'),
    ('intersection_length_m',0.,'invalid_metrics'),('road_length_m',float('nan'),'invalid_metrics'),
    ('geometry_crs','EPSG:3857','invalid_geometry_metadata'),('quality_status','invalid','invalid_quality_status'),
    ('intersection_wkb',b'','invalid_geometry_metadata'),('zone_id',None,'null_required_rows')])
def test_invalid_gold(gold,column,value,counter):
    df = gold.withColumn(column,F.lit(value).cast(gold.schema[column].dataType))
    stats = job.validate_bridge(df,[buffer_record()])
    assert not stats['success']
    assert stats[counter] == 1


def test_duplicate_gold(gold):
    stats = job.validate_bridge(gold.unionByName(gold),[buffer_record()])
    assert not stats['success']
    assert stats['duplicate_keys'] == 1


def test_missing_zone(gold):
    stats = job.validate_bridge(gold,[buffer_record(),buffer_record('OTHER')])
    assert not stats['success']
    assert stats['missing_zones'] == ['OTHER']


def test_missing_gold_column(gold):
    with pytest.raises(ValueError):
        job.validate_bridge(gold.drop('coverage_ratio'),[buffer_record()])


def test_referential_integrity(spark,gold):
    buffers = spark.createDataFrame([('CAS',10.0)],['zone_id','buffer_radius_km'])
    roads = roads_df(spark)
    assert job.validate_referential_integrity(gold,roads,buffers)['success']


def test_orphan_references(spark,gold):
    buffers = spark.createDataFrame([('OTHER',10.0)],['zone_id','buffer_radius_km'])
    roads = roads_df(spark,road_record(road_segment_id='other'))
    result = job.validate_referential_integrity(gold,roads,buffers)
    assert result == dict(orphan_roads=1,orphan_zones=1,success=False)


def test_statistics(gold):
    result = job.compute_bridge_statistics(gold)
    stats = result['global']
    assert stats['total_associations'] == 1
    assert stats['full_coverage'] == 1
    assert stats['partial_coverage'] == 0
    assert stats['total_intersection_km'] == pytest.approx(job.compute_geodesic_length(INSIDE)/1000)
    assert result['by_zone'][0]['zone_id'] == 'CAS'


# 4. Protection du perimetre de publication

def test_merge_scopes(spark):
    scopes = job.build_merge_scopes(roads_df(spark),[buffer_record(),buffer_record('OTHER')])
    assert len(scopes) == 2
    assert all(s['snapshot_sha256'] == HASH and s['buffer_radius_km'] == 10.0 for s in scopes)


def test_duplicate_scopes(spark):
    with pytest.raises(ValueError):
        job.build_merge_scopes(roads_df(spark),[buffer_record(),buffer_record()])


def test_empty_gold_publication(spark,gold):
    with pytest.raises(ValueError):
        job.write_gold(spark,gold.limit(0),table='unused_test_path')


def test_duplicate_gold_publication(spark,gold):
    with pytest.raises(ValueError):
        job.write_gold(spark,gold.unionByName(gold),table='unused_test_path')


def test_outside_publication_scope(spark,gold):
    with pytest.raises(ValueError,match='hors perimetre'):
        job.write_gold(spark,gold,table='unused_test_path',merge_scopes=[
            dict(snapshot_sha256=HASH,buffer_radius_km=10.0,zone_id='OTHER')])
