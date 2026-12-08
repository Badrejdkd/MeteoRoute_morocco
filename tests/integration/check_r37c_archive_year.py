"""Read-only audit of one R1 archive collection year in the project Bronze bucket."""
import argparse
from collections import Counter
from datetime import date, datetime, timedelta
import hashlib
import json
import math
from urllib.parse import parse_qs, urlsplit

from common import settings, storage
from common.zones import load_zones
from ingestion.open_meteo.client import build_archive_params
from ingestion.open_meteo.collect_archive import Chunk, index_key, payload_key

UNITS = {"time": "iso8601", "temperature_2m": "°C", "relative_humidity_2m": "%",
         "precipitation": "mm", "weather_code": "wmo code", "wind_speed_10m": "km/h",
         "wind_gusts_10m": "km/h"}


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--year', type=int, required=True, choices=range(2021, 2026))
    parser.add_argument('--run-id', required=True)
    args = parser.parse_args()
    if settings.bronze_bucket() != 'bronze' or not args.run_id.startswith('r37c_archive_'):
        raise ValueError('Destination ou identifiant inattendu')
    s = storage.client()
    bucket = settings.bronze_bucket()
    prefix = settings.LANDING_ARCHIVE_PREFIX + '/'
    objects = {x['Key']: x['Size'] for page in s.get_paginator('list_objects_v2').paginate(
        Bucket=bucket, Prefix=prefix) for x in page.get('Contents', [])}
    manifest_keys = sorted(k for k in objects if k.startswith(prefix + 'run_id=')
                           and '/manifest_' in k and k.endswith('.jsonl'))
    records = []
    for key in manifest_keys:
        for line in s.get_object(Bucket=bucket, Key=key)['Body'].read().splitlines():
            if line.strip():
                rec = json.loads(line)
                rec['_manifest'] = key
                records.append(rec)
    zones = load_zones()
    if len(zones) != 15 or len({z.zone_id for z in zones}) != 15:
        raise ValueError('Le référentiel ne contient pas 15 identifiants distincts')
    start, end = date(args.year, 1, 1), date(args.year, 12, 31)
    chunk = Chunk(start, end)
    hours = (end - start).days * 24 + 24
    expected = [(datetime(args.year, 1, 1) + timedelta(hours=i)).strftime('%Y-%m-%dT%H:%M')
                for i in range(hours)]
    output = []
    for zone in zones:
        errors, nulls = [], {}
        raw = payload_key(args.run_id, zone, chunk)
        marker = index_key('best_match', zone, chunk)
        matches = [r for r in records if r.get('zone_id') == zone.zone_id and
                   r.get('start_date') == start.isoformat() and r.get('end_date') == end.isoformat()
                   and r.get('source_model') == 'best_match']
        entry = {'zone': zone.zone_id, 'year': args.year, 'expected_hours': hours,
                 'raw': raw, 'index': marker, 'manifest_entries': len(matches)}
        try:
            if raw not in objects or marker not in objects or len(matches) != 1:
                raise ValueError('objet, index ou manifeste unique absent')
            rec = matches[0]
            content = s.get_object(Bucket=bucket, Key=raw)['Body'].read()
            meta = s.head_object(Bucket=bucket, Key=raw)
            idx = json.loads(s.get_object(Bucket=bucket, Key=marker)['Body'].read())
            sha = hashlib.sha256(content).hexdigest()
            if not (rec['status'] == 'success' and rec['http_status'] == 200 and
                    rec['run_id'] == args.run_id and rec['data_type'] == 'historical' and
                    rec['source'] == 'open-meteo' and rec['endpoint'] == 'archive' and
                    rec['landing_object'] == idx['landing_object'] == raw and
                    rec['landing_uri'] == f's3a://{bucket}/{raw}' and
                    rec['payload_sha256'] == idx['payload_sha256'] == meta['Metadata'].get('sha256') == sha and
                    rec['payload_bytes'] == meta['ContentLength'] == len(content) and
                    idx['run_id'] == args.run_id and idx['zone_id'] == zone.zone_id and
                    idx['start_date'] == start.isoformat() and idx['end_date'] == end.isoformat() and
                    idx['source_model'] == 'best_match' and idx['fetched_at_utc'] == rec['fetched_at_utc']):
                raise ValueError('provenance, taille, statut ou SHA-256 incohérent')
            url = urlsplit(rec['request_url'])
            query = parse_qs(url.query)
            if (f'{url.scheme}://{url.netloc}{url.path}' != settings.OPEN_METEO_ARCHIVE_URL or
                    any(len(v) != 1 for v in query.values()) or
                    {k: v[0] for k, v in query.items()} != build_archive_params(zone, start, end, 'best_match')):
                raise ValueError('URL ou paramètres non conformes à R1')
            body = json.loads(content)
            if body.get('timezone') not in ('UTC', 'GMT') or body.get('utc_offset_seconds') != 0:
                raise ValueError('fuseau non UTC')
            if any(body.get('hourly_units', {}).get(k) != v for k, v in UNITS.items()):
                raise ValueError('unités non conformes')
            hourly = body['hourly']
            times = hourly['time']
            count = Counter(times)
            entry.update(hours=len(times), missing_hours=len(set(expected) - set(times)),
                         extra_hours=len(set(times) - set(expected)),
                         duplicate_hours=sum(n - 1 for n in count.values() if n > 1),
                         first=times[0] if times else None, last=times[-1] if times else None)
            if times != expected:
                errors.append('séquence horaire invalide')
            for name in settings.HOURLY_VARIABLES:
                values = hourly.get(name)
                if not isinstance(values, list) or len(values) != hours:
                    errors.append(f'{name}: tableau absent ou longueur incorrecte')
                    continue
                nulls[name] = sum(v is None for v in values)
                if nulls[name]:
                    errors.append(f'{name}: {nulls[name]} valeurs nulles rejetées par R2')
                for v in values:
                    if v is None:
                        continue
                    if isinstance(v, bool) or not isinstance(v, (int, float)) or not math.isfinite(v):
                        errors.append(f'{name}: valeur non numérique ou non finie'); break
                    if name == 'weather_code' and not isinstance(v, int):
                        errors.append(f'{name}: code non entier'); break
                    if name == 'relative_humidity_2m' and not 0 <= v <= 100:
                        errors.append(f'{name}: humidité hors plage'); break
                    if name in ('precipitation', 'wind_speed_10m', 'wind_gusts_10m') and v < 0:
                        errors.append(f'{name}: valeur négative'); break
            entry.update(sha256=sha, bytes=len(content), manifest=rec['_manifest'],
                         fetched_at_utc=rec['fetched_at_utc'], retry_count=rec['retry_count'], nulls=nulls)
        except (KeyError, ValueError, TypeError) as exc:
            errors.append(str(exc))
        entry['errors'] = errors
        entry['valid'] = not errors
        output.append(entry)
    expected_raw = {payload_key(args.run_id, z, chunk) for z in zones}
    expected_idx = {index_key('best_match', z, chunk) for z in zones}
    relevant = {k for k in objects if k.endswith(f'{start.isoformat()}_{end.isoformat()}.json')}
    orphans = sorted(relevant - expected_raw - expected_idx)
    result = {'run_id': args.run_id, 'year': args.year, 'blocks': output,
              'valid_blocks': sum(x['valid'] for x in output), 'orphan_objects': orphans,
              'manifest_keys': manifest_keys, 'failed_records': [r for r in records if
                   r.get('start_date') == start.isoformat() and r.get('status') != 'success']}
    print(json.dumps(result, ensure_ascii=False, indent=2))
    return 0 if result['valid_blocks'] == 15 and not orphans and not result['failed_records'] else 1


if __name__ == '__main__':
    raise SystemExit(main())
