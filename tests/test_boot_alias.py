import json
from contextlib import closing
from pathlib import Path
import tempfile
import unittest

from jobclaim.store import connect, replay, run


class BootAliasTests(unittest.TestCase):
    def test_worker_uses_mounted_alias_before_parent_path(self):
        commands = json.loads(Path('fixtures/boot_alias.json').read_text())
        with tempfile.TemporaryDirectory() as folder:
            database = str(Path(folder) / 'runtime.sqlite')
            with closing(connect(database)) as db:
                results = [run(db, event['command'], event['input']) for event in commands]
            self.assertEqual([result['output'] for result in results[1:5]], ['default','default','W','E'])
            self.assertEqual(results[-1]['output'], 'E')
            self.assertEqual(results[3]['policy'], 'west/pool/policy')
            self.assertTrue(replay(database)['verified'])
