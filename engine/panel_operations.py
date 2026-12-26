"""Durable user-triggered author operations; never replace collection evidence."""
import base64,csv,io,json,re,sqlite3,time,uuid,zipfile,threading
from contextlib import contextmanager
from local_config import HERE,ROOT,atomic,read,lanes,settings
import collector_control as ctl

REVIEW_STATES=('identity_review','collection_review','annual_route_pending','works_pending_service')

def ownership_ids(include_archived=False):
    items=lanes()+(settings().get('archived_lanes',[]) if include_archived else [])
    o=read(HERE/'takeover_ownership.json');keys=[x['owner_key'] for x in items]+['already_complete_preserved']
    return set().union(*(set(o.get(k,[])) for k in keys))

def registered_ids():
    with ctl.database(ctl.LEGACY/'collection.sqlite') as db:
        return {x[0] for x in db.execute('SELECT douyin_id FROM creators')}

def unassigned_rows():
    from link_imports import mode_matches
    from app_policy import policy
    mode=policy()['input_mode']
    owned=ownership_ids(include_archived=True)
    with ctl.database(ctl.LEGACY/'collection.sqlite') as db:
        db.row_factory=sqlite3.Row
        return [dict(x) for x in db.execute('SELECT source_rank,nickname,douyin_id FROM creators ORDER BY source_rank') if x['douyin_id'] not in owned and mode_matches(x['douyin_id'],mode)]

def allocate_unassigned(values):
    selected=list(dict.fromkeys(values.get('lanes',[])))
    if not selected:raise ValueError('请选择接收名单的线路')
    items=[ctl.get_lane(x) for x in selected];token=uuid.uuid4().hex
    with author_boundary(selected,token):
        entries=unassigned_rows();count=values.get('count',len(entries))
        if type(count) is not int or count<1:raise ValueError('没有待分配名单，或数量无效')
        entries=entries[:count];own=read(HERE/'takeover_ownership.json');queues={};rows={}
        for index,item in enumerate(items):
            part=entries[index::len(items)];ident=item['id']
            queues[ident]=sorted(read(HERE/ident/'creator_queue.json',[])+part,key=lambda x:x['source_rank'])
            own.setdefault(item['owner_key'],[]).extend(x['douyin_id'] for x in part)
            rows[ident]=[{'id':x['douyin_id'],'rank':x['source_rank'],'nickname':x['nickname'],'state':'pending','updated':time.time()} for x in part]
        plan={'kind':'allocate','state':'prepared','token':token,'at':time.time(),'sources':{x:[] for x in selected},'target_rows':rows,'queues':queues,'ownership':own}
        path=ROOT/'author_plans'/(token+'.json');atomic(path,plan);commit_plan(path,plan)
    return {'message':f'已将 {len(entries)} 位博主分配到所选线路。'}

def authors_overview():
    reviews=[];allocation=[]
    for lane in lanes():
        r=HERE/lane['id'];active=read(r/'progress.json').get('author')
        with ctl.database('file:'+str(r/'collection.sqlite3')+'?mode=ro',uri=True,timeout=3) as db:
            from link_imports import bind_mode_filter
            bind_mode_filter(db)
            db.row_factory=sqlite3.Row
            counts=dict(db.execute("SELECT state,count(*) FROM authors WHERE selected_task(id) AND state!='assigned_elsewhere' GROUP BY state"))
            pending=db.execute("SELECT count(*) FROM authors a WHERE selected_task(id) AND state='pending' AND profile_json IS NULL AND end_at IS NULL AND NOT EXISTS(SELECT 1 FROM members m WHERE m.author=a.id) AND id NOT IN (SELECT author FROM events WHERE author IS NOT NULL)").fetchone()[0]

            allocation.append({'id':lane['id'],'name':lane['name'],'desired':lane['desired'],'total':sum(counts.values()),'unstarted':pending,'complete':counts.get('complete',0),'reviews':sum(counts.get(k,0) for k in REVIEW_STATES),'active_author':active})
    from link_imports import mode_matches
    from app_policy import policy
    mode=policy()['input_mode']
    return {'reviews':reviews,'review_count':sum(x['reviews'] for x in allocation),'allocation':allocation,'target_unique':sum(mode_matches(x,mode) for x in ownership_ids()),'imported':sum(mode_matches(x,mode) for x in registered_ids()),'unassigned':len(unassigned_rows()),'at':time.time()}

def retry_authors(values):
    identifier=values['lane'];lane=ctl.get_lane(identifier);r=HERE/identifier
    ids=values.get('ids',[])
    if not isinstance(ids,list) or not 1<=len(ids)<=5000 or any(not isinstance(x,str) for x in ids):raise ValueError('请选择1至5000位作者')
    active=read(r/'progress.json').get('author') if ctl.alive(read(r/'process.json').get('pid')) else None;changed=[];skipped=[];stamp=time.time()
    with ctl.database(r/'collection.sqlite3') as db:
        db.execute('BEGIN IMMEDIATE')
        for author in dict.fromkeys(ids):
            old=db.execute('SELECT state,error,end_at FROM authors WHERE id=?',(author,)).fetchone()
            if not old or author==active or old[0] not in REVIEW_STATES or old[2]:skipped.append(author);continue
            # Retain previous cause in immutable event history before a fresh bounded attempt.
            db.execute('INSERT INTO events VALUES(?,?,?,?,?)',(stamp,author,'manual_retry_queued',0,json.dumps({'old_state':old[0],'old_error':old[1]},ensure_ascii=False)))
            if old[0]=='works_pending_service':
                # Respect the existing service deadline, never force an early request.
                db.execute('INSERT OR IGNORE INTO works_retries VALUES(?,?,?)',(author,stamp,'manual_retry'))
            else:
                db.execute("UPDATE authors SET state='pending',error=NULL,updated=? WHERE id=?",(stamp,author))
                db.execute('UPDATE retry_attempts SET attempts=0 WHERE author=?',(author,))
            changed.append(author)
    if changed:(r/'START').touch()
    ctl.audit('manual_author_retry',lane=identifier,ids=changed,skipped=skipped)
    return {'queued':len(changed),'skipped':len(skipped),'message':f'已安排 {len(changed)} 位作者重试，跳过 {len(skipped)} 位正在处理或不适用的作者。'}

@contextmanager
def author_boundary(identifiers,token,timeout=240):
    held=[];started=time.time();deadline=started+timeout;released=threading.Event();keeper=None
    lease=ROOT/'boundary_leases'/(token+'.json')
    atomic(lease,{'token':token,'sources':identifiers,'state':'holding','at':started})
    try:
        for identifier in identifiers:
            r=HERE/identifier;flag=r/'PAUSE_SCHEDULER'
            if flag.exists():raise ValueError('线路已有排程暂停，请稍后再分配')
            held.append(flag);atomic(flag,{'request':token,'until':deadline+120,'reason':'panel_author_assignment'})
        while True:
            waiting=[]
            for identifier in identifiers:
                r=HERE/identifier;proc=read(r/'process.json');p=read(r/'progress.json')
                ack=read(r/'scheduler_paused.json').get('at',0)
                if isinstance(ack,str):ack=ctl.datetime.datetime.fromisoformat(ack).timestamp()
                # Login-only controllers do not select jobs. Other gates retain the active author.
                idle=(r/'WAIT_ACCOUNT_LOGIN').exists() or (r/'CONTROL_PAUSE').exists() and read(r/'control_ack.json').get('at',0)>=read(r/'CONTROL_PAUSE').get('at',0)
                matched=read(r/'scheduler_paused.json').get('request')==token
                if ctl.alive(proc.get('pid')) and not idle and (ack<started or not matched):waiting.append(identifier)
            atomic(ROOT/'assignment_status.json',{'state':'waiting_safe_checkpoint' if waiting else 'planning','waiting':waiting,'at':time.time(),'request':token})
            if not waiting:break
            if time.time()>deadline:raise ValueError('线路暂未到达安全检查点，本次未移动名单，请稍后重试')
            time.sleep(2)
        def renew():
            while not released.wait(10):
                for flag in held:
                    current=read(flag)
                    if current.get('request')==token:
                        current['until']=time.time()+120;atomic(flag,current)
        keeper=threading.Thread(target=renew,daemon=True);keeper.start()
        yield
    finally:
        released.set()
        if keeper:keeper.join(timeout=5)
        pending=read(ROOT/'author_plans'/(token+'.json')).get('state')=='prepared'
        if not pending:
            for flag in held:
                if read(flag).get('request')==token:flag.unlink(missing_ok=True)
        atomic(lease,{'token':token,'sources':identifiers,'state':'holding' if pending else 'released','at':time.time()})

def plan_balance(candidates,eligible):
    # Stable source-rank round robin; only never-started rows are candidates.
    out={x:[] for x in eligible}
    for i,row in enumerate(sorted(candidates,key=lambda x:(x['row']['rank'],x['row']['id']))):out[eligible[i%len(eligible)]].append(row)
    return out

def rebalance(values):
    selected=values.get('lanes',[])
    if len(set(selected))<2:raise ValueError('至少选择两条线路')
    items=[ctl.get_lane(x) for x in dict.fromkeys(selected)]
    if any(x['desired']=='archived' for x in items):raise ValueError('已移除线路不能分配')
    token=uuid.uuid4().hex
    with author_boundary([x['id'] for x in items],token):
        from profile_priority import evidence
        observed,_=evidence(force=True);candidates=[];queues={};by_id={};ownership=read(HERE/'takeover_ownership.json')
        for item in items:
            identifier=item['id'];r=HERE/identifier;queues[identifier]=read(r/'creator_queue.json',[])
            by_id[identifier]={x['douyin_id']:x for x in queues[identifier]}
            active=read(r/'progress.json').get('author')
            with ctl.database(r/'collection.sqlite3') as db:
                db.row_factory=sqlite3.Row
                for row in db.execute("SELECT * FROM authors a WHERE state='pending' AND profile_json IS NULL AND end_at IS NULL AND NOT EXISTS(SELECT 1 FROM members m WHERE m.author=a.id) AND id NOT IN (SELECT author FROM events WHERE author IS NOT NULL)"):
                    if row['id'] not in observed and row['id']!=active:
                        if row['id'] not in by_id[identifier]:raise ValueError('队列归属不一致，未执行分配')
                        candidates.append({'source':identifier,'row':dict(row),'entry':by_id[identifier][row['id']]})
        distributed=plan_balance(candidates,[x['id'] for x in items]);moving={x['row']['id'] for x in candidates};target_queues={};target_rows={};moved=0
        for item in items:
            ident=item['id'];arr=distributed[ident];target_rows[ident]=[x['row'] for x in arr]
            target_queues[ident]=sorted([x for x in queues[ident] if x['douyin_id'] not in moving]+[x['entry'] for x in arr],key=lambda x:x['source_rank'])
            ownership[item['owner_key']]=[x for x in ownership[item['owner_key']] if x not in moving]+[x['row']['id'] for x in arr]
            moved+=sum(x['source']!=ident for x in arr)
        groups=[ownership.get(x['owner_key'],[]) for x in lanes()]+[ownership.get('already_complete_preserved',[])]
        if sum(map(len,groups))!=len(set().union(*map(set,groups))):raise ValueError('发现重复归属，本次取消')
        plan={'state':'prepared','kind':'balance','at':time.time(),'token':token,'sources':{ident:[x['row']['id'] for x in candidates if x['source']==ident] for ident in selected},'target_rows':target_rows,'queues':target_queues,'ownership':ownership}
        path=ROOT/'author_plans'/(token+'.json');atomic(path,plan);commit_plan(path,plan)
    atomic(ROOT/'assignment_status.json',{'state':'complete','at':time.time(),'moved':moved,'eligible':len(candidates)})
    return {'message':f'已均分 {len(candidates)} 位从未开始的作者，实际移动 {moved} 位。已经开始的任务保持不变。'}

def commit_plan(path,plan):
    for identifier,ids in plan.get('sources',{}).items():
        with ctl.database(HERE/identifier/'collection.sqlite3') as db:
            db.executemany("UPDATE authors SET state='assigned_elsewhere' WHERE id=? AND state IN ('pending','assigned_elsewhere')",[(x,) for x in ids])
    if plan.get('legacy_rows'):
        from link_imports import save_target
        for row in plan['legacy_rows']:save_target(row)
        with ctl.database(ctl.LEGACY/'collection.sqlite',timeout=10) as db:
            for row in plan['legacy_rows']:db.execute('INSERT OR IGNORE INTO creators(source_rank,nickname,douyin_id) VALUES(?,?,?)',(row['source_rank'],row['nickname'],row['douyin_id']))
    for identifier,rows in plan['target_rows'].items():
        with ctl.database(HERE/identifier/'collection.sqlite3') as db:
            for row in rows:
                names=list(row);db.execute('INSERT OR IGNORE INTO authors('+','.join(names)+') VALUES('+','.join('?' for _ in names)+')',[row[k] for k in names])
                db.execute("UPDATE authors SET state='pending' WHERE id=? AND state='assigned_elsewhere'",(row['id'],))
        atomic(HERE/identifier/'creator_queue.json',plan['queues'][identifier]);(HERE/identifier/'START').touch()
    atomic(HERE/'takeover_ownership.json',plan['ownership'])
    plan['state']='complete';atomic(path,plan)

def recover_plans():
    for path in (ROOT/'author_plans').glob('*.json'):
        p=read(path)
        if p.get('state')=='prepared':
            if p.get('kind')=='service_balance':
                from service_queue_balance import commit
                commit(path,p)
            else:commit_plan(path,p)
        # Release only our own boundary markers, including completed plans after crash.
        for ident in p.get('sources',{}):
            flag=HERE/ident/'PAUSE_SCHEDULER'
            if read(flag).get('request')==p['token']:flag.unlink(missing_ok=True)
    for path in (ROOT/'boundary_leases').glob('*.json'):
        lease=read(path)
        if lease.get('state')!='holding':continue
        for ident in lease['sources']:
            flag=HERE/ident/'PAUSE_SCHEDULER'
            if read(flag).get('request')==lease['token']:flag.unlink(missing_ok=True)
        lease.update(state='released_after_manager_restart',recovered_at=time.time());atomic(path,lease)

ID_HEADERS={'抖音号','douyin_id','抖音id','抖音ID','账号'}
NAME_HEADERS={'名称','昵称','nickname','博主昵称','博主名称','作者名称'}
def parse_rows(raw,filename,kind='authors'):
    if kind not in ('authors','homepage','names','roster','videos','keywords'):raise ValueError('请选择导入类型')
    from link_imports import canonical,profile_key,keyword_key
    if len(raw)>8*1024*1024:raise ValueError('名单文件最大8MB')
    ext=filename.lower().rsplit('.',1)[-1]
    if ext=='xlsx':
        with zipfile.ZipFile(io.BytesIO(raw)) as z:
            if sum(x.file_size for x in z.infolist())>80*1024*1024:raise ValueError('工作簿解压内容过大，请转为CSV')
        from openpyxl import load_workbook
        wb=load_workbook(io.BytesIO(raw),read_only=True,data_only=False)
        try:rows=list(__import__('itertools').islice(wb.active.values,20002))
        finally:wb.close()
    elif ext in ('csv','txt','tsv'):
        try:txt=raw.decode('utf-8-sig')
        except UnicodeDecodeError:txt=raw.decode('gb18030')
        first=txt.splitlines()[0] if txt.strip() else ''
        delimiter='\t' if ext=='tsv' or '\t' in first and ',' not in first else ','
        if kind=='roster' and delimiter==',' and ',' not in first:
            delimiter='；' if '；' in first else ';' if ';' in first else ','
        rows=list(csv.reader(io.StringIO(txt),delimiter=delimiter)) if txt.strip() else []
    else:raise ValueError('支持CSV、TXT、TSV或XLSX文件')
    if not rows:raise ValueError('名单为空')
    if len(rows)>20001:raise ValueError('每批最多20000行')
    if kind in ('roster','names') or kind in ('authors','homepage') and any(str(x or '').strip() in NAME_HEADERS|ID_HEADERS|{'主页链接','homepage','profile_url'} for x in rows[0]):
        from roster_import import parse
        return parse(rows,kind)
    headers=ID_HEADERS|{'主页链接','homepage','profile_url'} if kind!='videos' else {'视频链接','video_url','链接'}
    if kind=='keywords':headers={'关键词','keyword','搜索词'}
    header=[str(x or '').strip() for x in rows[0]];idcol=next((i for i,x in enumerate(header) if x in headers),None)
    namecol=next((i for i,x in enumerate(header) if x in NAME_HEADERS),None)
    if idcol is None:idcol=0;start=0;namecol=1
    else:start=1
    valid=[];invalid=[];duplicates=0;seen=set()
    for n,row in enumerate(rows[start:],start+1):
        if not row or all(x is None or str(x).strip()=='' for x in row):continue
        value=row[idcol] if idcol<len(row) else '';name=row[namecol] if namecol is not None and namecol<len(row) else ''
        if isinstance(value,(float,bool)) or isinstance(value,int) and len(str(value))>15:
            invalid.append({'line':n,'reason':'数字账号可能被Excel改变精度，请将抖音号列设为文本'});continue
        identifier=str(value or '').strip()
        extra={}
        try:
            if kind=='keywords':
                if not identifier or len(identifier)>100:raise ValueError('关键词长度为1至100个字符')
                extra={'keyword':identifier};name=name or identifier;identifier=keyword_key(identifier)
            elif kind=='videos':
                url=canonical(identifier,'video');identifier=url.rsplit('/',1)[-1];extra={'video_id':identifier,'url':url}
            elif kind=='homepage' or '://' in identifier:
                url=canonical(identifier,'homepage');identifier=profile_key(url);extra={'homepage':url}
            elif not re.fullmatch(r'[A-Za-z0-9_.-]{1,64}',identifier):raise ValueError('请填写抖音号或完整主页链接')
        except ValueError as error:invalid.append({'line':n,'reason':str(error)});continue
        if identifier in seen:duplicates+=1;continue
        seen.add(identifier);valid.append({'douyin_id':identifier,'nickname':str(name or '').strip()[:150],**extra})
    return valid,invalid,duplicates

def preview_import(values):
    filename=str(values.get('filename','名单.txt'))[:240]
    try:raw=base64.b64decode(values.get('base64',''),validate=True)
    except Exception:raise ValueError('文件内容无效')
    from link_imports import direct_rows
    kind=values.get('kind','authors')
    valid,invalid,duplicates=parse_rows(raw,filename,kind);existing={r['id'] for r in direct_rows()} if kind=='videos' else registered_ids()|ownership_ids(include_archived=True)
    from roster_import import aliases,known_aliases
    known=known_aliases(existing) if kind!='videos' else set()
    new=[x for x in valid if x['douyin_id'] not in existing and not (aliases(x)&known)]
    token=uuid.uuid4().hex;folder=ROOT/'imports'/token;folder.mkdir(parents=True)
    # Keep exact input as evidence, never use supplied filename as a path.
    (folder/'source.bin').write_bytes(raw)
    p={'token':token,'kind':kind,'filename':filename,'at':time.time(),'rows':new,'existing':len(valid)-len(new),'duplicates':duplicates,'invalid':invalid,'state':'preview'};atomic(folder/'preview.json',p)
    return {'message':'预览完成，请确认名单后导入。','preview':{k:v for k,v in p.items() if k!='rows'}|{'new_count':len(new),'sample':new[:12],'invalid_count':len(invalid),'invalid':invalid[:30]}}

def commit_import(values):
    token=values.get('token','')
    if not re.fullmatch('[a-f0-9]{32}',token):raise ValueError('导入预览无效')
    p=read(ROOT/'imports'/token/'preview.json')
    if not p:raise ValueError('请先预览名单')
    def result(message,added):
        return {'message':message,'kind':p.get('kind','authors'),'counts':{'imported':added,'duplicates':p.get('duplicates',0)+p.get('existing',0)+len(p['rows'])-added,'invalid':len(p.get('invalid',[]))}}
    if p['state']=='complete':return result('该批名单已经导入，无需重复提交。',p.get('added',0))
    if p.get('kind')=='videos':
        from link_imports import commit_videos
        count=commit_videos(p['rows']);p.update(state='complete',added=count);atomic(ROOT/'imports'/token/'preview.json',p)
        return result(f'已导入 {count} 个视频。请保存视频采集内容后开始，无需分配账号线路。评论另用可见网页。',count)
    if not ctl.LEGACY.joinpath('collection.sqlite').exists():raise ValueError('暂时无法保存名单，请重新打开软件后重试。')
    existing=registered_ids()|ownership_ids(include_archived=True)
    from roster_import import aliases,known_aliases
    known=known_aliases(existing);rows=[x for x in p['rows'] if x['douyin_id'] not in existing and not (aliases(x)&known)]
    if not rows:
        p.update(state='complete',added=0);atomic(ROOT/'imports'/token/'preview.json',p)
        return result('没有新项目；重复项目和原有进度均保留。',0)
    # Prevent collisions with the current consolidator's roster publication.
    import msvcrt
    with (ctl.LEGACY/'consolidate.lock').open('a+b') as lock:
        lock.seek(0)
        try:msvcrt.locking(lock.fileno(),msvcrt.LK_NBLCK,1)
        except OSError:raise ValueError('大汇总正在运行，预览已保留，请完成后再确认导入')
        try:
            with ctl.database(ctl.LEGACY/'collection.sqlite',timeout=3) as db:
                rank=db.execute('SELECT coalesce(max(source_rank),0) FROM creators').fetchone()[0]
            entries=[dict(row,source_rank=rank+i+1,import_batch=token) for i,row in enumerate(rows)]
            plan={'kind':'import','state':'prepared','token':token,'at':time.time(),'sources':{},'legacy_rows':entries,
                  'target_rows':{},'queues':{},'ownership':read(HERE/'takeover_ownership.json')}
            path=ROOT/'author_plans'/(token+'.json');atomic(path,plan);commit_plan(path,plan)
            # Current already-loaded exporter gets new roster support at its next idle boundary.
            atomic(ROOT/'export_reconfigure.json',{'at':time.time(),'state':'pending_idle_boundary','reason':'imported_roster_support'})
            p.update(state='complete',added=len(entries));atomic(ROOT/'imports'/token/'preview.json',p)
        finally:lock.seek(0);msvcrt.locking(lock.fileno(),msvcrt.LK_UNLCK,1)
    return result(f'已导入 {len(entries)} 项。请保存采集内容，再到“线路管理”分配。',len(entries))
