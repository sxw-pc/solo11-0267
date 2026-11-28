"""Run a synthetic worker boot plan against the actual mounted files."""
import json
from pathlib import PurePosixPath

from . import mount
from .store import one

SCHEMA = """
CREATE TABLE IF NOT EXISTS worker_boots(id TEXT PRIMARY KEY, mount TEXT, revision INTEGER, entry TEXT, policy TEXT, output TEXT);
"""


def policy_reference(entry, target, recipe, basis):
    """The directory-relative policy path a boot plan reads for the given basis."""
    parent = str(PurePosixPath(target if basis == 'physical' else entry).parent)
    return parent + '/' + recipe.removeprefix('policy ')


def handle(db, command):
    if command['op'] != 'boot':
        return {'decision': 'unknown_operation'}
    image = one(db, 'SELECT * FROM runtime_mounts WHERE id=?', (command['mount'],))
    if not image or one(db, 'SELECT id FROM worker_boots WHERE id=?', (command['id'],)):
        return {'decision': 'boot_denied'}
    files = json.loads(image['files'])
    entry = mount.read(files, command['entry'])
    if not entry or not entry[1].startswith('policy '):
        return {'decision': 'entry_unreadable'}
    target, recipe = entry
    mode = command['basis']
    if mode not in ('physical','invocation'):
        return {'decision': 'boot_denied'}
    policy = mount.read(files, policy_reference(command['entry'], target, recipe, mode))
    if not policy:
        return {'decision': 'policy_unreadable'}
    db.execute('INSERT INTO worker_boots VALUES (?,?,?,?,?,?)',
               (command['id'],image['id'],image['revision'],target,policy[0],policy[1]))
    return {'decision':'booted','executable':target,'policy':policy[0],'output':policy[1]}
