from .store import one,rows

SCHEMA='''
CREATE TABLE IF NOT EXISTS winner_claims(job TEXT PRIMARY KEY,attempt TEXT,artifact TEXT,generation INTEGER,status TEXT);
CREATE TABLE IF NOT EXISTS commit_receipts(id TEXT PRIMARY KEY,job TEXT,artifact TEXT,digest TEXT,at INTEGER,status TEXT);
CREATE TABLE IF NOT EXISTS cleanup_tasks(id TEXT PRIMARY KEY,attempt TEXT,artifact TEXT,status TEXT);
'''

def handle(db,x):
    op=x['op']
    if op=='winner-elect':
        art=one(db,'SELECT * FROM artifacts WHERE id=?',(x['artifact'],))
        a=one(db,'SELECT * FROM attempts WHERE id=?',(x['attempt'],))
        if not art or not a or art['attempt']!=a['id'] or a['status']!='running' or a['expires']<=x['at'] or art['status']!='verified':
            return {'decision':'winner_denied'}
        old=one(db,'SELECT * FROM winner_claims WHERE job=?',(a['job'],))
        if old:return {'decision':'winner_conflict','winner':old['attempt']}
        db.execute('INSERT INTO winner_claims VALUES(?,?,?,?,?)',(a['job'],a['id'],art['id'],a['generation'],'elected'))
        return {'decision':'winner_elected','attempt':a['id']}
    if op=='commit-ack':
        job=one(db,'SELECT * FROM jobs WHERE id=?',(x['job'],))
        claim=one(db,'SELECT * FROM winner_claims WHERE job=?',(x['job'],))
        art=one(db,'SELECT * FROM artifacts WHERE id=?',(claim['artifact'],)) if claim else None
        if not job or not claim or claim['status']!='elected' or not art or x['artifact']!=art['id'] or x['digest']!=art['digest'] or x['generation']!=claim['generation']:
            return {'decision':'commit_denied'}
        db.execute('INSERT INTO commit_receipts VALUES(?,?,?,?,?,?)',(x['id'],job['id'],art['id'],art['digest'],x['at'],'accepted'))
        db.execute("UPDATE winner_claims SET status='committed' WHERE job=?",(job['id'],))
        db.execute("UPDATE jobs SET status='committed' WHERE id=?",(job['id'],))
        return {'decision':'job_committed','artifact':art['id']}
    if op=='loser-cleanup':
        attempt=one(db,'SELECT * FROM attempts WHERE id=?',(x['attempt'],))
        claim=one(db,'SELECT * FROM winner_claims WHERE job=?',(attempt['job'],)) if attempt else None
        art=one(db,'SELECT * FROM artifacts WHERE id=?',(x['artifact'],))
        if not attempt or not claim or claim['status']!='committed' or claim['attempt']==attempt['id'] or not art or art['attempt']!=attempt['id']:
            return {'decision':'cleanup_denied'}
        db.execute('INSERT INTO cleanup_tasks VALUES(?,?,?,?)',(x['id'],attempt['id'],art['id'],'pending'))
        return {'decision':'cleanup_planned'}
    if op=='cleanup-ack':
        task=one(db,'SELECT * FROM cleanup_tasks WHERE id=?',(x['task'],))
        if not task or task['status']!='pending' or x['artifact']!=task['artifact']:
            return {'decision':'cleanup_ack_denied'}
        db.execute("UPDATE cleanup_tasks SET status='done' WHERE id=?",(task['id'],))
        db.execute("UPDATE artifacts SET status='cleaned' WHERE id=?",(task['artifact'],))
        return {'decision':'loser_cleaned'}
    return {'decision':'unknown_operation'}
