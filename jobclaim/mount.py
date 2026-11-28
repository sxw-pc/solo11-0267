"""A local immutable namespace for a synthetic worker image."""
from collections import deque
import json
from pathlib import PurePosixPath

from .store import one

SCHEMA = """
CREATE TABLE IF NOT EXISTS runtime_mounts(id TEXT PRIMARY KEY, files TEXT NOT NULL, revision INTEGER);
"""


def trace(files, path):
    """Resolve path exactly like read, also listing the links traversed in order."""
    prefix = []
    pending = deque(path.split('/'))
    hops = 0
    used = []
    while pending:
        part = pending.popleft()
        if part in ('', '.'):
            continue
        if part == '..':
            if not prefix:
                return None
            prefix.pop()
            continue
        key = '/'.join([*prefix, part])
        item = files.get(key)
        if item and item['kind'] == 'link':
            hops += 1
            if hops > 16:
                return None
            used.append(key)
            if item['value'].startswith('/'):
                prefix.clear()
            pending.extendleft(reversed(item['value'].split('/')))
        elif item and pending:
            return None
        else:
            prefix.append(part)
    key = '/'.join(prefix)
    item = files.get(key)
    return (key, item['value'], used) if item and item['kind'] == 'file' else None


def read(files, path):
    hit = trace(files, path)
    return (hit[0], hit[1]) if hit else None


def handle(db, command):
    if command['op'] != 'mount':
        return {'decision': 'unknown_operation'}
    old = one(db, 'SELECT revision FROM runtime_mounts WHERE id=?', (command['id'],))
    revision = old['revision'] if old else 0
    if revision != command['revision']:
        return {'decision': 'mount_stale'}
    files = command['files']
    for path, item in files.items():
        if (str(PurePosixPath(path)) != path or any(part in ('','.','..') for part in path.split('/'))
                or item['kind'] not in ('file','link') or not isinstance(item['value'],str)):
            return {'decision': 'mount_denied'}
    db.execute('INSERT INTO runtime_mounts VALUES (?,?,?) ON CONFLICT(id) DO UPDATE SET files=excluded.files, revision=excluded.revision',
               (command['id'],json.dumps(files,sort_keys=True),revision+1))
    return {'decision': 'mounted','revision': revision+1,'nodes':len(files)}
