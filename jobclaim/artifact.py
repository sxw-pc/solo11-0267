import hashlib
from .store import one,rows

SCHEMA='''
CREATE TABLE IF NOT EXISTS artifacts(id TEXT PRIMARY KEY,attempt TEXT,input_version INTEGER,expected_parts INTEGER,digest TEXT,status TEXT);
CREATE TABLE IF NOT EXISTS artifact_chunks(id TEXT PRIMARY KEY,artifact TEXT,part INTEGER,content TEXT,digest TEXT,UNIQUE(artifact,part));
CREATE TABLE IF NOT EXISTS verifications(id TEXT PRIMARY KEY,artifact TEXT,at INTEGER,observed_digest TEXT,status TEXT);
'''

def handle(db,x):
    op=x['op']
    if op=='artifact-stage':
        a=one(db,'SELECT * FROM attempts WHERE id=?',(x['attempt'],))
        job=one(db,'SELECT * FROM jobs WHERE id=?',(a['job'],)) if a else None
        if not a or not job or a['status']!='running' or job['input_version']!=x['input_version'] or x['expected_parts']<1:
            return {'decision':'stage_denied'}
        db.execute('INSERT INTO artifacts VALUES(?,?,?,?,?,?)',(x['id'],a['id'],x['input_version'],x['expected_parts'],x['digest'],'staged'))
        return {'decision':'artifact_staged'}
    if op=='chunk-put':
        artifact=one(db,'SELECT * FROM artifacts WHERE id=?',(x['artifact'],))
        if not artifact or artifact['status']!='staged' or not 0<=x['part']<artifact['expected_parts']:
            return {'decision':'chunk_denied'}
        digest=hashlib.sha256(x['content'].encode()).hexdigest()
        old=one(db,'SELECT * FROM artifact_chunks WHERE artifact=? AND part=?',(x['artifact'],x['part']))
        if old:return {'decision':'chunk_unchanged' if old['digest']==digest else 'chunk_conflict'}
        db.execute('INSERT INTO artifact_chunks VALUES(?,?,?,?,?)',(x['id'],x['artifact'],x['part'],x['content'],digest))
        return {'decision':'chunk_stored','digest':digest}
    if op=='artifact-verify':
        a=one(db,'SELECT * FROM artifacts WHERE id=?',(x['artifact'],))
        if not a or a['status']!='staged':return {'decision':'verification_denied'}
        chunks=rows(db,'SELECT * FROM artifact_chunks WHERE artifact=? ORDER BY part',(a['id'],))
        closed=[v['part'] for v in chunks]==list(range(a['expected_parts']))
        digest=hashlib.sha256(''.join(v['content'] for v in chunks).encode()).hexdigest() if closed else ''
        status='verified' if closed and digest==a['digest'] else 'rejected'
        db.execute('INSERT INTO verifications VALUES(?,?,?,?,?)',(x['id'],a['id'],x['at'],digest,status))
        # An incomplete upload is repairable; preserve the staged object for a later verification.
        if status=='verified':db.execute("UPDATE artifacts SET status='verified' WHERE id=?",(a['id'],))
        return {'decision':'artifact_verified' if status=='verified' else 'artifact_rejected','closed':closed}
    return {'decision':'unknown_operation'}
