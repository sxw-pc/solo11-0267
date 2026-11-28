"""Portable signed boot bundles carried to the isolated rehearsal bench.

The dispatch desk signs at most one bundle per mounted mirror.  A bundle
records the invocation and link relationships observed at signing time and
carries policy content only as a capped set of entities.  Once imported, a
boot resolves strictly inside the bundle plus locally authorized remounts;
the original mount library is never consulted, so the bench works even when
that library is unavailable.
"""
import json
from pathlib import PurePosixPath

from . import launch, mount
from .store import one, rows

SCHEMA = """
CREATE TABLE IF NOT EXISTS bundles(id TEXT PRIMARY KEY, mount TEXT, revision INTEGER, contract TEXT, signer TEXT, payload TEXT);
CREATE TABLE IF NOT EXISTS bundle_overrides(bundle TEXT, link TEXT, target TEXT, PRIMARY KEY(bundle, link));
CREATE TABLE IF NOT EXISTS bundle_boots(id TEXT PRIMARY KEY, bundle TEXT, entry TEXT, executable TEXT, policy TEXT, output TEXT);
"""

ENTITY_CAP = 2
CONTRACTS = ('frozen', 'following')


def payload(db, bundle_id):
    """The transportable record a fetcher can carry to another library."""
    row = one(db, 'SELECT payload FROM bundles WHERE id=?', (bundle_id,))
    return json.loads(row['payload']) if row else None


def _clean_path(path):
    return (isinstance(path, str) and path and str(PurePosixPath(path)) == path
            and all(part not in ('', '.', '..') for part in path.split('/')))


def _view(record, overrides):
    """The only namespace a bundle boot may resolve against."""
    files = {}
    for path, target in record['links'].items():
        files[path] = {'kind': 'link', 'value': target}
    for path, content in record['files'].items():
        files[path] = {'kind': 'file', 'value': content}
    for path, target in overrides.items():
        files[path] = {'kind': 'link', 'value': target}
    for path, value in record['entities'].items():
        files[path] = {'kind': 'file', 'value': value}
    return files


def resolve_policy(record, overrides, entry):
    """Resolve an entry's policy entity inside the bundle plus authorized remounts."""
    info = record['entries'].get(entry)
    if not info:
        return None
    ref = launch.policy_reference(entry, info['executable'], info['recipe'], 'invocation')
    hit = mount.read(_view(record, overrides), ref)
    if not hit or hit[0] not in record['entities']:
        return None
    return hit[0], record['entities'][hit[0]]


def _overrides(db, bundle_id):
    return {row['link']: row['target']
            for row in rows(db, 'SELECT link, target FROM bundle_overrides WHERE bundle=?', (bundle_id,))}


def _issue(db, command):
    image = one(db, 'SELECT * FROM runtime_mounts WHERE id=?', (command['mount'],))
    if not image:
        return {'decision': 'bundle_denied'}
    if one(db, 'SELECT id FROM bundles WHERE mount=?', (command['mount'],)):
        return {'decision': 'bundle_limit'}
    contract = command.get('contract')
    entries = command.get('entries')
    signer = command.get('signer')
    if (contract not in CONTRACTS or not isinstance(entries, list) or not entries
            or not all(_clean_path(item) for item in entries)
            or not isinstance(signer, str) or not signer
            or not isinstance(command.get('id'), str) or not command['id']):
        return {'decision': 'bundle_denied'}
    files = json.loads(image['files'])
    plan = {'entries': {}, 'links': {}, 'files': {}, 'entities': {}}
    for entry in dict.fromkeys(entries):
        hit = mount.trace(files, entry)
        if not hit or not hit[1].startswith('policy '):
            return {'decision': 'entry_unreadable'}
        target, recipe, used = hit
        for path in used:
            plan['links'][path] = files[path]['value']
        plan['files'][target] = recipe
        ref = launch.policy_reference(entry, target, recipe, 'invocation')
        got = mount.trace(files, ref)
        if not got:
            return {'decision': 'policy_unreadable'}
        policy_path, value, used = got
        for path in used:
            plan['links'][path] = files[path]['value']
        # Entities are keyed by resolved path only; equal bytes elsewhere never merge them.
        plan['entities'][policy_path] = value
        plan['entries'][entry] = {'executable': target, 'recipe': recipe, 'policy': policy_path}
    if len(plan['entities']) > ENTITY_CAP:
        return {'decision': 'entity_cap_exceeded', 'entities': len(plan['entities'])}
    record = {'id': command['id'], 'mount': image['id'], 'revision': image['revision'],
              'contract': contract, 'signer': signer, **plan}
    db.execute('INSERT INTO bundles VALUES (?,?,?,?,?,?)',
               (command['id'], image['id'], image['revision'], contract, signer,
                json.dumps(record, sort_keys=True)))
    return {'decision': 'issued', 'bundle': command['id'],
            'entries': sorted(plan['entries']), 'entities': len(plan['entities'])}


def _valid_record(record):
    if not isinstance(record, dict):
        return False
    if (record.get('contract') not in CONTRACTS or not isinstance(record.get('id'), str)
            or not isinstance(record.get('mount'), str) or not isinstance(record.get('signer'), str)
            or not isinstance(record.get('revision'), int)):
        return False
    entries, entities = record.get('entries'), record.get('entities')
    links, files = record.get('links'), record.get('files')
    if not (isinstance(entries, dict) and entries and isinstance(entities, dict)
            and 1 <= len(entities) <= ENTITY_CAP
            and isinstance(links, dict) and isinstance(files, dict)):
        return False
    if not all(isinstance(key, str) and isinstance(value, str)
               for bag in (links, files, entities) for key, value in bag.items()):
        return False
    for entry, info in entries.items():
        if not _clean_path(entry) or not isinstance(info, dict):
            return False
        executable, recipe, policy = info.get('executable'), info.get('recipe'), info.get('policy')
        if not all(isinstance(s, str) for s in (executable, recipe, policy)):
            return False
        if not recipe.startswith('policy ') or policy not in entities or files.get(executable) != recipe:
            return False
    return True


def _import(db, command):
    record = command.get('bundle')
    if not _valid_record(record) or record['id'] != command['id']:
        return {'decision': 'import_denied'}
    encoded = json.dumps(record, sort_keys=True)
    old = one(db, 'SELECT payload FROM bundles WHERE id=?', (command['id'],))
    if old:
        return {'decision': 'imported' if old['payload'] == encoded else 'bundle_conflict',
                'bundle': command['id']}
    db.execute('INSERT INTO bundles VALUES (?,?,?,?,?,?)',
               (record['id'], record['mount'], record['revision'], record['contract'],
                record['signer'], encoded))
    return {'decision': 'imported', 'bundle': command['id']}


def _remount(db, command):
    row = one(db, 'SELECT payload FROM bundles WHERE id=?', (command['bundle'],))
    link, target = command.get('link'), command.get('target')
    if not row or not isinstance(link, str) or not isinstance(target, str):
        return {'decision': 'remount_denied'}
    record = json.loads(row['payload'])
    # Only the recorded audience links may be rehung; entities are never replaced.
    if link not in record['links'] or PurePosixPath(link).name != 'audience':
        return {'decision': 'remount_denied'}
    tentative = _overrides(db, command['bundle'])
    tentative[link] = target
    # Membership is interpreted along the real boot path for every entry.
    for entry in record['entries']:
        if not resolve_policy(record, tentative, entry):
            return {'decision': 'remount_denied'}
    db.execute('INSERT INTO bundle_overrides VALUES (?,?,?) ON CONFLICT(bundle,link) DO UPDATE SET target=excluded.target',
               (command['bundle'], link, target))
    return {'decision': 'remounted', 'bundle': command['bundle'], 'link': link, 'target': target}


def _boot(db, command):
    row = one(db, 'SELECT payload FROM bundles WHERE id=?', (command['bundle'],))
    if not row or one(db, 'SELECT id FROM bundle_boots WHERE id=?', (command['id'],)):
        return {'decision': 'boot_denied'}
    record = json.loads(row['payload'])
    entry = command.get('entry')
    info = record['entries'].get(entry) if isinstance(entry, str) else None
    if not info:
        return {'decision': 'entry_unreadable'}
    if record['contract'] == 'frozen':
        # The retracer's contract replays the signed content; local remounts never move it.
        value = record['entities'].get(info['policy'])
        hit = (info['policy'], value) if value is not None else None
    else:
        hit = resolve_policy(record, _overrides(db, command['bundle']), entry)
    if not hit:
        return {'decision': 'policy_unreadable'}
    db.execute('INSERT INTO bundle_boots VALUES (?,?,?,?,?,?)',
               (command['id'], command['bundle'], entry, info['executable'], hit[0], hit[1]))
    return {'decision': 'booted', 'executable': info['executable'], 'policy': hit[0], 'output': hit[1]}


def handle(db, command):
    op = command.get('op')
    if op == 'bundle-issue':
        return _issue(db, command)
    if op == 'bundle-import':
        return _import(db, command)
    if op == 'bundle-remount':
        return _remount(db, command)
    if op == 'bundle-boot':
        return _boot(db, command)
    return {'decision': 'unknown_operation'}
