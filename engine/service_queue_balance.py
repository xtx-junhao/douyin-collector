"""Durable redistribution of service backfills; original rows and evidence stay archived."""
import json,sqlite3,time,uuid
from local_config import HERE,ROOT,read,atomic,lanes
import collector_control as ctl
import panel_operations as operations


def commit(path,plan):
    # All original source databases remain intact, so a prepared plan is replayable.
    for move in plan['moves']:
        source=HERE/move['source'];target=HERE/move['target'];row=move['row'];author=row['id']
        with ctl.database('file:'+str(source/'collection.sqlite3')+'?mode=ro',uri=True) as src,ctl.database(target/'collection.sqlite3') as dst:
            columns=list(row);old=dst.execute('SELECT state FROM authors WHERE id=?',(author,)).fetchone()
            if not old:
                dst.execute('INSERT INTO authors('+','.join(columns)+') VALUES('+','.join('?' for _ in columns)+')',[row[k] for k in columns])
            elif old[0]=='assigned_elsewhere':
                dst.execute('UPDATE authors SET '+','.join(k+'=?' for k in columns if k!='id')+' WHERE id=?',[row[k] for k in columns if k!='id']+[author])
            # Replays do not reset an author that has already resumed or finished.
            for work in src.execute('SELECT w.id,w.kind,w.raw FROM works w JOIN members m ON m.work=w.id WHERE m.author=?',(author,)):
                dst.execute('INSERT OR IGNORE INTO works VALUES(?,?,?)',work)
                dst.execute('INSERT OR IGNORE INTO members VALUES(?,?)',(author,work[0]))
            retry=move['retry']
            dst.execute('INSERT INTO works_retries VALUES(?,?,?) ON CONFLICT(author) DO UPDATE SET retry_after=max(works_retries.retry_after,excluded.retry_after)',(author,retry['retry_after'],retry['reason']))
            for table in ('retry_attempts','profile_review_attempts'):
                saved=src.execute('SELECT * FROM '+table+' WHERE author=?',(author,)).fetchone()
                if saved:dst.execute('INSERT OR IGNORE INTO '+table+' VALUES('+','.join('?' for _ in saved)+')',saved)
            note=json.dumps({'request':plan['token'],'source':move['source'],'target':move['target'],'source_saved_members':move['members'],'old_state':'works_pending_service'})
            if not dst.execute("SELECT 1 FROM events WHERE author=? AND kind='service_assignment_received' AND note=?",(author,note)).fetchone():
                dst.execute('INSERT INTO events VALUES(?,?,?,?,?)',(plan['at'],author,'service_assignment_received',0,note))
        with ctl.database(source/'collection.sqlite3') as src:
            src.execute("UPDATE authors SET state='assigned_elsewhere' WHERE id=? AND state='works_pending_service'",(author,))
    for identifier,queue in plan['queues'].items():atomic(HERE/identifier/'creator_queue.json',queue)
    atomic(HERE/'takeover_ownership.json',plan['ownership'])
    for identifier in plan['queues']:(HERE/identifier/'START').touch()
    plan['state']='complete';plan['completed_at']=time.time();atomic(path,plan)


def rebalance(selected=None):
    items=[ctl.get_lane(x) for x in dict.fromkeys(selected or [])]
    if len(items)<2:raise ValueError('至少需要两条启用的线路')
    identifiers=[x['id'] for x in items];token=uuid.uuid4().hex
    with operations.author_boundary(identifiers,token):
        queues={x:read(HERE/x/'creator_queue.json',[]) for x in identifiers}
        own=read(HERE/'takeover_ownership.json');candidates=[];excluded=[]
        for item in items:
            identifier=item['id'];entries={x['douyin_id']:x for x in queues[identifier]};active=read(HERE/identifier/'progress.json').get('author')
            with ctl.database('file:'+str(HERE/identifier/'collection.sqlite3')+'?mode=ro',uri=True) as db:
                db.row_factory=sqlite3.Row
                for record in db.execute("SELECT * FROM authors WHERE state='works_pending_service'"):
                    row=dict(record);author=row['id']
                    circuit=read(HERE/identifier/'service_circuit.json')
                    if author==active or row['end_at'] is not None or circuit.get('active') and circuit.get('author')==author:excluded.append(author);continue
                    if author not in entries or author not in own[item['owner_key']]:raise ValueError('来源队列归属不一致，未执行均分')
                    retry=db.execute('SELECT * FROM works_retries WHERE author=?',(author,)).fetchone()
                    if retry is None:raise ValueError('回补期限缺失，未执行均分')
                    members=db.execute('SELECT count(*) FROM members WHERE author=?',(author,)).fetchone()[0]
                    candidates.append({'source':identifier,'row':row,'entry':entries[author],'retry':dict(retry),'members':members})
        if len({x['row']['id'] for x in candidates})!=len(candidates):raise ValueError('待回补账号重复归属，未执行均分')
        distributed=operations.plan_balance(candidates,identifiers);moving={x['row']['id'] for x in candidates};new_queues={};moves=[]
        for item in items:
            identifier=item['id'];arr=distributed[identifier]
            new_queues[identifier]=sorted([x for x in queues[identifier] if x['douyin_id'] not in moving]+[x['entry'] for x in arr],key=lambda x:x['source_rank'])
            own[item['owner_key']]=[x for x in own[item['owner_key']] if x not in moving]+[x['row']['id'] for x in arr]
            with ctl.database('file:'+str(HERE/identifier/'collection.sqlite3')+'?mode=ro',uri=True) as db:
                for x in arr:
                    if x['source']==identifier:continue
                    old=db.execute('SELECT state,end_at FROM authors WHERE id=?',(x['row']['id'],)).fetchone()
                    if old and (old[0]!='assigned_elsewhere' or old[1] is not None):raise ValueError('目标有未归档记录，未执行均分')
                    moves.append({**x,'target':identifier})
        groups=[set(own.get(x['owner_key'],[])) for x in lanes()]+[set(own.get('already_complete_preserved',[]))]
        if sum(map(len,groups))!=len(set().union(*groups)):raise ValueError('均分结果出现重复，未执行均分')
        plan={'kind':'service_balance','state':'prepared','token':token,'at':time.time(),'sources':{x:[] for x in identifiers},'moves':moves,'queues':new_queues,'ownership':own,'eligible':len(candidates),'excluded':excluded,'distribution':{x:len(distributed[x]) for x in identifiers}}
        path=ROOT/'author_plans'/(token+'.json');atomic(path,plan);commit(path,plan)
    result={'state':'complete','kind':'service_balance','at':time.time(),'request':token,'eligible':len(candidates),'moved':len(moves),'distribution':plan['distribution'],'excluded':len(excluded),'plan':str(path)}
    atomic(ROOT/'assignment_status.json',result);ctl.audit('service_backfills_balanced',**result)
    result['message']=f'已均分 {len(candidates)} 位待回补博主，实际转移 {len(moves)} 位。正在处理的博主保留原线路。'
    return result
