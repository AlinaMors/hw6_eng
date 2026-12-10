"""Restore an Iceberg archive at the original absolute path; no URI rewriting."""
from __future__ import annotations

import argparse
import hashlib
import json
import re
import shutil
import sqlite3
import tempfile
import zipfile
from pathlib import Path, PurePosixPath
from urllib.parse import unquote, urlsplit

ROOT = Path(__file__).absolute().parent
TABLES = {('bronze', 'vacancies'), ('silver', 'vacancies'), ('gold', 'skill_stacks')}


def digest(path):
    with Path(path).open('rb') as f:
        return hashlib.file_digest(f, 'sha256').hexdigest()


def inventory(z, root=ROOT):
    """Use SQLite metadata, not a hard-coded run ID or a caller's guess."""
    names = set()
    for item in z.infolist():
        name = item.filename
        path = PurePosixPath(name)
        if (not path.parts or path.parts[0] != 'lake' or path.is_absolute()
                or '..' in path.parts or '\\' in name or ':' in name
                or (item.external_attr >> 16) & 0o170000 == 0o120000
                or name in names):
            raise ValueError(f'Unsafe or duplicate archive entry: {name}')
        names.add(name)
    with tempfile.TemporaryDirectory() as temp:
        db = Path(temp) / 'catalog.db'
        db.write_bytes(z.read('lake/catalog.db'))
        with sqlite3.connect(f'{db.as_uri()}?mode=ro', uri=True) as con:
            if con.execute('PRAGMA integrity_check').fetchone()[0] != 'ok':
                raise ValueError('SQLite integrity check failed')
            rows = con.execute('SELECT catalog_name, table_namespace, table_name, metadata_location FROM iceberg_tables').fetchall()
    if {(n,t) for c,n,t,u in rows} != TABLES or len(rows) != len(TABLES):
        raise ValueError('Unexpected Iceberg catalog inventory')
    run_ids = set()
    for catalog, ns, table, uri in rows:
        parsed = urlsplit(uri)
        path = unquote(parsed.path)
        prefix = (root / 'runs').as_posix() + '/'
        if catalog != 'local' or parsed.scheme != 'file' or parsed.netloc or not path.startswith(prefix):
            raise ValueError(f'Archive requires its original project mount: {uri}')
        relative = path[len(prefix):]
        run_id, sep, member = relative.partition('/')
        if not re.fullmatch(r'[A-Za-z0-9][A-Za-z0-9_-]*', run_id) or not sep:
            raise ValueError(f'Invalid run path: {uri}')
        run_ids.add(run_id)
        if member not in names or not member.startswith(f'lake/warehouse/{ns}/{table}/metadata/'):
            raise ValueError(f'Missing metadata: {uri}')
        meta = json.loads(z.read(member))
        expected = (root / 'runs' / run_id / 'lake' / 'warehouse' / ns / table).as_uri()
        if meta['location'].rstrip('/') != expected:
            raise ValueError(f'Metadata location mismatch: {uri}')
        if ns == 'gold' and 'hw3' not in meta.get('refs', {}):
            raise ValueError('Gold tag hw3 missing')
    if len(run_ids) != 1:
        raise ValueError('Multiple run IDs in one archive')
    return run_ids.pop()


def restore(archive, expected_sha=None, root=ROOT):
    archive = Path(archive)
    sha = digest(archive)
    if expected_sha and sha.lower() != expected_sha.lower():
        raise ValueError(f'SHA-256 mismatch: {sha}')
    with zipfile.ZipFile(archive) as z:
        run_id = inventory(z, root)
        bad = z.testzip()
        if bad:
            raise ValueError(f'CRC failure: {bad}')
        target = root / 'runs' / run_id
        target.parent.mkdir(parents=True, exist_ok=True)
        target.mkdir(exist_ok=True)
        if (target / 'lake').exists():
            # Idempotent only if every archived file is byte-identical.
            for item in z.infolist():
                if item.is_dir():
                    continue
                dest = target / item.filename
                if not dest.is_file():
                    raise FileExistsError(f'Existing lake differs: {dest}')
                with z.open(item) as f:
                    if hashlib.file_digest(f, 'sha256').hexdigest() != digest(dest):
                        raise FileExistsError(f'Existing lake differs: {dest}')
        else:
            with tempfile.TemporaryDirectory(dir=target) as tmp:
                z.extractall(tmp)
                shutil.move(str(Path(tmp) / 'lake'), str(target / 'lake'))
        provenance = {'run_id': run_id, 'archive_sha256': sha, 'archive_bytes': archive.stat().st_size,
                      'expected_sha256_verified': bool(expected_sha)}
        (target / 'restored_archive.json').write_text(json.dumps(provenance, indent=2), encoding='utf-8')
    return target, provenance


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('archive')
    parser.add_argument('--sha256', help='Trusted SHA-256 from the original run status')
    parser.add_argument('--no-inspect', action='store_true', help='Only restore/verify file integrity')
    args = parser.parse_args()
    target, provenance = restore(args.archive, args.sha256)
    print(json.dumps(provenance, indent=2))
    if not args.no_inspect:
        from inspect_lake import inspect
        inspect(target)


if __name__ == '__main__':
    main()
