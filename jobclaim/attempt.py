from .store import one,rows

SCHEMA='''
CREATE TABLE IF NOT EXISTS jobs(id TEXT PRIMARY KEY,uid TEXT,idx INTEGER,input_version INTEGER,max_parallel INTEGER,status TEXT);
CREATE TABLE IF NOT EXISTS attempts(id TEXT PRIMARY KEY,job TEXT,uid TEXT,generation INTEGER,started INTEGER,expires INTEGER,status TEXT);
CREATE TABLE IF NOT EXISTS attempt_leases(id TEXT PRIMARY KEY,attempt TEXT,generation INTEGER,expires INTEGER,status TEXT);
'''

def handle(db,x):
    op=x['op']
    if op=='job-register':
        if x['max_parallel']<1 or x['idx']<0:return {'decision':'invalid_job'}
        old=one(db,'SELECT * FROM jobs WHERE id=?',(x['id'],))
        if old:return {'decision':'job_identity_conflict'}
        db.execute('INSERT INTO jobs VALUES(?,?,?,?,?,?)',(x['id'],x['uid'],x['idx'],x['input_version'],x['max_parallel'],'active'))
        return {'decision':'job_registered'}
    if op=='attempt-lease':
        job=one(db,'SELECT * FROM jobs WHERE id=?',(x['job'],))
        if not job or job['uid']!=x['job_uid'] or job['status']!='active' or x['expires']<=x['at']:
            return {'decision':'lease_denied'}
        active=one(db,"SELECT COUNT(*) n FROM attempts WHERE job=? AND status='running' AND expires>?",(x['job'],x['at']))['n']
        if active>=job['max_parallel']:return {'decision':'parallel_limit'}
        prior=one(db,'SELECT MAX(generation) g FROM attempts WHERE job=?',(x['job'],))['g']
        if prior is not None and x['generation']<=prior:return {'decision':'stale_attempt'}
        db.execute('INSERT INTO attempts VALUES(?,?,?,?,?,?,?)',(x['id'],x['job'],x['uid'],x['generation'],x['at'],x['expires'],'running'))
        db.execute('INSERT INTO attempt_leases VALUES(?,?,?,?,?)',(x['lease'],x['id'],x['generation'],x['expires'],'active'))
        return {'decision':'attempt_running','active':active+1}
    if op=='attempt-timeout':
        a=one(db,'SELECT * FROM attempts WHERE id=?',(x['attempt'],))
        if not a or a['status']!='running' or x['at']<a['expires']:
            return {'decision':'timeout_denied'}
        db.execute("UPDATE attempts SET status='expired' WHERE id=?",(a['id'],))
        db.execute("UPDATE attempt_leases SET status='expired' WHERE attempt=?",(a['id'],))
        db.execute("UPDATE winner_claims SET status='expired' WHERE attempt=? AND status='elected'",(a['id'],))
        db.execute("UPDATE winner_terms SET status='expired' WHERE attempt=? AND status='elected'",(a['id'],))
        return {'decision':'attempt_expired'}
    return {'decision':'unknown_operation'}
