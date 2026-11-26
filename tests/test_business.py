import hashlib,json,tempfile,unittest
from pathlib import Path
import jobclaim
from jobclaim.store import connect,run,replay,one,rows

ROOT=Path(__file__).resolve().parents[1]
class BusinessTests(unittest.TestCase):
    def setUp(self):
        self.tmp=tempfile.TemporaryDirectory();self.path=Path(self.tmp.name)/'db.sqlite';self.db=connect(str(self.path))
    def tearDown(self):self.db.close();self.tmp.cleanup()
    def feed(self,name):
        commands=json.loads((ROOT/'fixtures'/name).read_text(encoding='utf-8'))
        return [run(self.db,v['command'],v['input']) for v in commands]
    def test_end_to_end_persists_independent_decisions(self):
        result=self.feed('path.json')
        self.assertGreaterEqual(len(result),10)
        self.assertEqual(one(self.db,"SELECT status FROM jobs WHERE id='job-a'")['status'],'committed')
        self.assertEqual(one(self.db,"SELECT status FROM artifacts WHERE id='art-a'")['status'],'verified')
    def test_failure_changes_result_without_erasing_prior_state(self):
        results=self.feed('path.json')
        self.assertIn('winner_denied',[r['decision'] for r in results])
        self.assertTrue(rows(self.db,'SELECT * FROM events'))
    def test_replay_and_event_conflict(self):
        self.feed('path.json')
        event=json.loads((ROOT/'fixtures'/'path.json').read_text(encoding='utf-8'))[0]
        self.assertEqual(run(self.db,event['command'],event['input']),json.loads(one(self.db,'SELECT result FROM events WHERE event_id=?',(event['input']['event_id'],))['result']))
        changed=dict(event['input'],op='changed')
        self.assertEqual(run(self.db,event['command'],changed)['decision'],'event_identity_conflict')
        report=replay(str(self.path))
        self.assertTrue(report['verified'],report['divergences'])
    def test_six_fixtures_are_runnable(self):
        for command in ['attempt', 'artifact', 'commit']:
            for kind in ('normal','failure'):
                with self.subTest(command=command,kind=kind):
                    db=connect(':memory:')
                    for v in json.loads((ROOT/'fixtures'/f'{command}_{kind}.json').read_text(encoding='utf-8')):
                        run(db,v['command'],v['input'])
                    self.assertGreaterEqual(one(db,'SELECT COUNT(*) n FROM events')['n'],1)
                    db.close()
    def test_module_origin(self):
        self.assertEqual(Path(jobclaim.__file__).resolve().parents[1],ROOT)
    def test_missing_chunk_blocks_winner_and_late_attempt_cannot_steal(self):
        events=json.loads((ROOT/'fixtures'/'path.json').read_text(encoding='utf-8'))
        for event in events[:5]:run(self.db,event['command'],event['input'])
        self.assertEqual(run(self.db,'artifact',{'event_id':'early-verify','op':'artifact-verify','id':'early','artifact':'art-a','at':4})['decision'],'artifact_rejected')
        self.assertEqual(run(self.db,'commit',{'event_id':'premature','op':'winner-elect','attempt':'a','artifact':'art-a','at':5})['decision'],'winner_denied')
        self.assertIsNone(one(self.db,"SELECT * FROM winner_claims WHERE job='job-a'"))
        self.assertEqual(run(self.db,'artifact',events[5]['input'])['decision'],'chunk_stored')
        self.assertEqual(run(self.db,'artifact',{'event_id':'verify-repaired','op':'artifact-verify','id':'repaired','artifact':'art-a','at':6})['decision'],'artifact_verified')
    def test_competing_verified_attempts_have_one_winner(self):
        events=json.loads((ROOT/'fixtures'/'path.json').read_text(encoding='utf-8'))
        for event in events[:11]:run(self.db,event['command'],event['input'])
        self.assertEqual(run(self.db,'commit',{'event_id':'elect-b','op':'winner-elect','attempt':'b','artifact':'art-b','at':10})['decision'],'winner_conflict')
        self.assertEqual(one(self.db,"SELECT attempt FROM winner_claims WHERE job='job-a'")['attempt'],'a')
    def test_expired_winner_cannot_commit_and_new_attempt_takes_over(self):
        events=json.loads((ROOT/'fixtures'/'path.json').read_text(encoding='utf-8'))
        for item in events:
            run(self.db,item['command'],item['input'])
            if item['input']['event_id']=='elect-a':break
        self.assertEqual(run(self.db,'attempt',{'event_id':'expire-a','op':'attempt-timeout','attempt':'a','at':100})['decision'],'attempt_expired')
        old_ack={'event_id':'expired-ack','op':'commit-ack','id':'expired-receipt','job':'job-a','artifact':'art-a','digest':'936a185caaa266bb9cbe981e9e05cb78cd732b0b3280eb944412bb6f8f8f07af','generation':1,'at':101}
        self.assertEqual(run(self.db,'commit',old_ack)['decision'],'commit_denied')
        self.assertEqual(one(self.db,"SELECT status FROM winner_terms WHERE job='job-a' AND generation=1")['status'],'expired')
        self.assertEqual(run(self.db,'attempt',{'event_id':'lease-c','op':'attempt-lease','id':'c','lease':'lease-c','job':'job-a','job_uid':'job-uid-1','uid':'attempt-c','generation':3,'at':101,'expires':150})['decision'],'attempt_running')
        digest=hashlib.sha256(b'new-result').hexdigest()
        self.assertEqual(run(self.db,'artifact',{'event_id':'stage-c','op':'artifact-stage','id':'art-c','attempt':'c','input_version':3,'expected_parts':1,'digest':digest})['decision'],'artifact_staged')
        self.assertEqual(run(self.db,'artifact',{'event_id':'chunk-c','op':'chunk-put','id':'chunk-c','artifact':'art-c','part':0,'content':'new-result'})['decision'],'chunk_stored')
        self.assertEqual(run(self.db,'artifact',{'event_id':'verify-c','op':'artifact-verify','id':'verify-c','artifact':'art-c','at':103})['decision'],'artifact_verified')
        self.assertEqual(run(self.db,'commit',{'event_id':'elect-c','op':'winner-elect','attempt':'c','artifact':'art-c','at':104})['decision'],'winner_elected')
        self.assertEqual(run(self.db,'commit',{'event_id':'backdated-c','op':'commit-ack','id':'backdated-c','job':'job-a','artifact':'art-c','digest':digest,'generation':3,'at':103})['decision'],'commit_denied')
        self.assertEqual(run(self.db,'commit',{'event_id':'ack-c','op':'commit-ack','id':'receipt-c','job':'job-a','artifact':'art-c','digest':digest,'generation':3,'at':105})['decision'],'job_committed')
        self.assertEqual([(x['attempt'],x['status']) for x in rows(self.db,'SELECT attempt,status FROM winner_terms ORDER BY generation')],[('a','expired'),('c','committed')])
        self.assertTrue(replay(str(self.path))['verified'])

print('module_file',jobclaim.__file__)
