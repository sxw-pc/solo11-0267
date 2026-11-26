"""Read back byte values from named, immutable local sector captures."""

import hashlib

from .store import one, rows

SCHEMA = '''
CREATE TABLE IF NOT EXISTS block_captures(
    volume TEXT, id TEXT, sector TEXT, generation INTEGER, stream TEXT,
    payload TEXT, checksum TEXT, status TEXT, PRIMARY KEY(volume,id),
    UNIQUE(volume,stream,sector,generation)
);
'''


def decode(payload):
    if not isinstance(payload, str) or len(payload) != 2:
        return None
    try:
        byte = bytes.fromhex(payload)
    except ValueError:
        return None
    return byte if len(byte) == 1 else None


def readable(db, volume, capture):
    row = one(db, 'SELECT * FROM block_captures WHERE volume=? AND id=?', (volume, capture))
    if not row or row['status'] != 'available':
        return None
    byte = decode(row['payload'])
    return row if byte is not None and hashlib.sha256(byte).hexdigest() == row['checksum'] else None


def scan(db, volume, stream):
    captures = rows(db, '''SELECT id FROM block_captures WHERE volume=? AND stream=?
        ORDER BY sector, generation DESC, id''', (volume, stream))
    return [capture for row in captures if (capture := readable(db, volume, row['id']))]


def handle(db, request):
    volume = request['volume']
    op = request['op']
    if op == 'capture-scan':
        return {'decision': 'capture_scan', 'captures': scan(db, volume, request['stream'])}
    if op not in ('capture-put', 'capture-retire', 'capture-read'):
        return {'decision': 'unknown_operation'}
    key = (volume, request['id'])
    if op == 'capture-read':
        row = readable(db, *key)
        return dict(row, decision='capture_read') if row else {'decision': 'capture_unreadable'}
    if op == 'capture-retire':
        if not readable(db, *key):
            return {'decision': 'capture_unreadable'}
        db.execute("UPDATE block_captures SET status='retired' WHERE volume=? AND id=?", key)
        return {'decision': 'capture_retired'}
    byte, generation = decode(request['payload']), request['generation']
    if byte is None or type(generation) is not int or generation < 1:
        return {'decision': 'capture_denied'}
    inserted = db.execute('INSERT OR IGNORE INTO block_captures VALUES (?,?,?,?,?,?,?,?)',
        (*key, request['sector'], generation, request['stream'], byte.hex(),
         hashlib.sha256(byte).hexdigest(), 'available')).rowcount
    return {'decision': 'capture_recorded' if inserted else 'capture_denied'}
