"""Restaure les tables dans un préfixe S3 neuf, avec contrôle SHA-256."""
import argparse
import hashlib
from pathlib import Path
import re

import boto3
from botocore.config import Config

ROOT = Path(__file__).resolve().parent
parser = argparse.ArgumentParser()
parser.add_argument('--endpoint', required=True, help='Endpoint MinIO accessible depuis ce processus')
parser.add_argument('--bucket', required=True, help='Bucket déjà existant et autorisé pour R4')
parser.add_argument('--prefix', required=True, help='Préfixe neuf et dédié au transfert')
args = parser.parse_args()
prefix = args.prefix.strip('/')
if not re.fullmatch(r'[A-Za-z0-9][A-Za-z0-9._-]{5,100}', prefix):
    raise ValueError('Préfixe dédié attendu : lettres, chiffres, point, tiret et underscore')

entries = []
for line in (ROOT / 'SHA256SUMS').read_text(encoding='utf-8').splitlines():
    sha, relative = line.split('  ', 1)
    path = (ROOT / relative).resolve()
    if not re.fullmatch(r'[0-9a-f]{64}', sha) or not (path.is_relative_to(ROOT / 'gold') or path.is_relative_to(ROOT / 'silver')) or not path.is_file():
        raise ValueError('Entrée de contrôle invalide')
    data = path.read_bytes()
    if hashlib.sha256(data).hexdigest() != sha:
        raise ValueError('Empreinte incorrecte : ' + relative)
    entries.append((relative, path, sha))
if not entries:
    raise ValueError('Export vide')

client = boto3.client('s3', endpoint_url=args.endpoint, region_name='us-east-1',
                      config=Config(s3={'addressing_style': 'path'}))
client.head_bucket(Bucket=args.bucket)
if client.list_objects_v2(Bucket=args.bucket, Prefix=prefix + '/', MaxKeys=1).get('KeyCount', 0):
    raise ValueError('Préfixe cible non vide : aucune copie effectuée')
for relative, path, sha in entries:
    key = prefix + '/' + relative
    with path.open('rb') as data:
        client.put_object(Bucket=args.bucket, Key=key, Body=data, IfNoneMatch='*')
    obj = client.get_object(Bucket=args.bucket, Key=key)
    digest = hashlib.sha256()
    for chunk in iter(lambda: obj['Body'].read(1024 * 1024), b''):
        digest.update(chunk)
    if digest.hexdigest() != sha:
        raise ValueError('Échec de relecture, restaurer dans un nouveau préfixe : ' + key)
print(f'RESTORE_OK: {len(entries)} objets vérifiés ; s3a://{args.bucket}/{prefix}/')
