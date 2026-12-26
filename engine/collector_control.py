"""User-operated local control plane. No AI API, cookie extraction or captcha solver."""
import datetime, hashlib, json, os, re, shutil, sqlite3, subprocess, sys, threading, time, uuid
from pathlib import Path
from urllib.parse import urlparse
from contextlib import contextmanager
from local_config import CODE, worker_command, HERE, ROOT, CONFIG, atomic, read, settings, lanes, lane_id, validate_timing, export_options

LEGACY=HERE
BROWSER_PY=Path(sys.executable)
PY=Path(sys.executable)
LOCK=threading.RLock()
@contextmanager
def database(*args,**kwargs):
    db=sqlite3.connect(*args,**kwargs)
    try:
        with db:yield db
    finally:db.close()
COMPONENTS={
 'backend':('durable_pipeline.py',['--run'],'pipeline_runtime/process.json','pipeline_runtime/STOP'),
 'publication':('publish_bridge.py',[],'publication_runtime/status.json','publication_runtime/STOP'),
}

def now():return datetime.datetime.now(datetime.timezone.utc).isoformat()

def alive(pid):
    if not pid:return False
    import ctypes
    from ctypes import wintypes
    k=ctypes.WinDLL('kernel32',use_last_error=True)
    k.OpenProcess.argtypes=[wintypes.DWORD,wintypes.BOOL,wintypes.DWORD];k.OpenProcess.restype=wintypes.HANDLE
    k.GetExitCodeProcess.argtypes=[wintypes.HANDLE,ctypes.POINTER(wintypes.DWORD)]
    k.CloseHandle.argtypes=[wintypes.HANDLE]
    handle=k.OpenProcess(0x1000,False,int(pid))
    if not handle:return False
    try:
        code=wintypes.DWORD();k.GetExitCodeProcess(handle,ctypes.byref(code));return code.value==259
    finally:k.CloseHandle(handle)

def inventory():
    command="[Console]::OutputEncoding = [System.Text.UTF8Encoding]::new(); Get-CimInstance Win32_Process -Filter \"Name='python.exe' OR Name='pythonw.exe'\" | Select-Object ProcessId,ParentProcessId,CommandLine | ConvertTo-Json -Compress"
    r=subprocess.run(['powershell.exe','-NoProfile','-Command',command],capture_output=True,timeout=30,creationflags=0x08000000)
    if r.returncode:raise RuntimeError('无法核对现有进程，暂不自动启动重复进程')
    data=json.loads(r.stdout.decode('utf-8-sig') or '[]');return data if isinstance(data,list) else [data]

def find_component(rows,script):
    matches=[x for x in rows if re.search(r'(?:[/\\\s])'+re.escape(script)+r'(?:["\s]|$)',x.get('CommandLine') or '')]
    parents={x.get('ParentProcessId') for x in matches}
    leaf=[x for x in matches if x['ProcessId'] not in parents]
    return (leaf or matches or [{}])[0].get('ProcessId')

def audit(action, **data):
    ROOT.mkdir(exist_ok=True)
    with (ROOT/'audit.jsonl').open('a',encoding='utf-8') as f:f.write(json.dumps({'at':now(),'action':action,**data},ensure_ascii=False)+'\n')

def initialize():
    ROOT.mkdir(exist_ok=True);(ROOT/'private').mkdir(exist_ok=True)
    if not CONFIG.exists():
        from local_config import lanes as existing_lanes
        config={'version':1,'lanes':existing_lanes(),'components':{k:True for k in COMPONENTS},
                'export':export_options(),'hourly_reports':True,'auto_recover':True,
                'browser_python':str(BROWSER_PY),'worker_python':str(PY)}
        atomic(CONFIG,config)
    if not (ROOT/'private/api_token').exists():(ROOT/'private/api_token').write_text(uuid.uuid4().hex+uuid.uuid4().hex)

def get_lane(identifier):
    identifier=lane_id(identifier)
    return next((x for x in lanes() if x['id']==identifier),None) or (_ for _ in ()).throw(ValueError('线路不存在'))

def set_desired(identifier,value):
    with LOCK:
        c=settings();item=next(x for x in c['lanes'] if x['id']==identifier);item['desired']=value;atomic(CONFIG,c)

def launch(script,args=(),browser=False):
    exe=Path(settings().get('browser_python' if browser else 'worker_python',str(BROWSER_PY if browser else PY)))
    if not exe.is_file():raise ValueError('Python运行环境不存在')
    log=ROOT/'logs';log.mkdir(exist_ok=True)
    with (log/(script+'.log')).open('ab') as f:
        p=subprocess.Popen(worker_command(script,*args),cwd=HERE.parent,stdout=f,stderr=f,creationflags=0x08000000)
    return p.pid

def launch_lane(item):
    with LOCK:
        item=get_lane(item['id'])
        r=HERE/item['id']
        if item.get('desired') in ('archived','stopped'):return
        if alive(read(r/'process.json').get('pid')):return
        if (r/'STOP').exists():return
        atomic(r/'launch_request.json',{'at':time.time()})
        pid=launch('browser_session.py',['--lane',item['id']],browser=True)
        audit('lane_started',lane=item['id'],pid=pid)

def add_lane(name=''):
    if not isinstance(name,str) or len(name.strip())>40:raise ValueError('名称不能超过40个字符')
    with LOCK:
        c=settings()
        if len(c['lanes'])>=24:raise ValueError('本机最多配置24条线路')
        all_lanes=c['lanes']+c.get('archived_lanes',[])
        number=max([x.get('number',0) for x in all_lanes]+[0])+1
        used={x['name'] for x in all_lanes}
        name=name.strip()
        if not name:
            while f'第{number}路' in used:number+=1
            name=f'第{number}路'
        if name in used:raise ValueError('已有同名线路（含归档），请换一个名称。')
        identifier='lane_'+uuid.uuid4().hex[:8]+'_runtime';r=HERE/identifier;r.mkdir()
        base=read(HERE/'browser_runtime/browser_settings.json')
        for key in ['browser_profile_path','account_switch_reason']:base.pop(key,None)
        base.update(browser_profile_path=str(r/'browser_profile'),profile_fetch_mode='visible_dom')
        atomic(r/'browser_settings.json',base);atomic(r/'creator_queue.json',[])
        # Create only the established schema, without importing browser automation.
        with database(HERE/'browser_runtime/collection.sqlite3') as src,database(r/'collection.sqlite3') as dst:
            for sql, in src.execute("SELECT sql FROM sqlite_master WHERE type IN ('table','index') AND sql IS NOT NULL AND name NOT LIKE 'sqlite_%'"):dst.execute(sql)
        (r/'WAIT_ACCOUNT_LOGIN').touch()
        item={'id':identifier,'number':number,'owner_key':identifier,'name':name.strip(),'desired':'stopped'}
        ownership=read(HERE/'takeover_ownership.json');ownership[identifier]=[];atomic(HERE/'takeover_ownership.json',ownership)
        c['lanes'].append(item);atomic(CONFIG,c)
        (r/'STOP').touch();audit('lane_created',lane=identifier)
        return item

def lane_action(identifier,action):
    item=get_lane(identifier);r=HERE/identifier
    if action=='pause':
        if item.get('desired')=='stopped' or not alive(read(r/'process.json').get('pid')):raise ValueError('本路尚未运行，无需暂停。')
        atomic(r/'CONTROL_PAUSE',{'at':time.time(),'owner':'local_manager'});set_desired(identifier,'paused')
    elif action=='resume':
        (r/'CONTROL_PAUSE').unlink(missing_ok=True);(r/'WAIT_ACCOUNT_LOGIN').unlink(missing_ok=True)
        (r/'STOP').unlink(missing_ok=True);(r/'START').touch();set_desired(identifier,'running');launch_lane(item)
    elif action=='stop':
        set_desired(identifier,'stopped');(r/'STOP').touch();(r/'CONTROL_PAUSE').unlink(missing_ok=True)
    elif action in ('login','new_account'):
        if action=='new_account':
            # Explicit UI action: gracefully close only this browser, retain old profile.
            set_desired(identifier,'stopped');(r/'STOP').touch();(r/'CONTROL_PAUSE').unlink(missing_ok=True)
            deadline=time.time()+120
            while alive(read(r/'process.json').get('pid')):
                if time.time()>deadline:raise ValueError('本路仍在保存数据，请稍后再切换账号；没有强制结束')
                time.sleep(1)
            s=read(r/'browser_settings.json');s['browser_profile_path']=str(r/('account_'+datetime.datetime.now().strftime('%Y%m%d_%H%M%S')));atomic(r/'browser_settings.json',s)
        (r/'WAIT_ACCOUNT_LOGIN').touch();(r/'STOP').unlink(missing_ok=True);set_desired(identifier,'login');launch_lane(item)
    elif action=='remove':
        if alive(read(r/'process.json').get('pid')):raise ValueError('请先停止此线路，再移除；已有数据会保留')
        if read(r/'creator_queue.json',[]):raise ValueError('线路仍有归属作者，先转移未开始任务或保留为停用线路')
        with LOCK:
            c=settings();archived=dict(item,desired='archived',archived_at=now())
            c['lanes']=[x for x in c['lanes'] if x['id']!=identifier]
            c.setdefault('archived_lanes',[]).append(archived);atomic(CONFIG,c)
        (r/'STOP').touch()
    else:raise ValueError('不支持的线路操作')
    audit('lane_'+action,lane=identifier)
    return {'message':'操作已提交，请查看线路进度。'}

def save_timing(identifier,values):
    values=validate_timing(values);item=get_lane(identifier);path=HERE/identifier/'browser_settings.json'
    with LOCK:
        s=read(path);s.update(values);s['service_profile_next_seconds']=s.get('between_authors_seconds',30);atomic(path,s)
    audit('timing_saved',lane=identifier,values=values)
    return {'message':'间隔设置已保存。'}

def save_browser_proxy(identifier,values):
    get_lane(identifier);mode=values.get('mode','system')
    route={}
    if mode=='fixed':
        previous=read(ROOT/'private'/f'{identifier}.json')
        server=values.get('server','').strip() or previous.get('server','');u=urlparse(server)
        if u.scheme not in ('http','https','socks5') or not u.hostname or not u.port or u.username or u.password:
            raise ValueError('代理地址使用 http://主机:端口 或 socks5://主机:端口，账号密码填到独立输入框')
        route={'server':server}
        for k in ('username','password'):
            if values.get(k):route[k]=str(values[k])
            elif not values.get('clear_credentials') and server==previous.get('server') and previous.get(k):route[k]=previous[k]
    elif mode!='system':raise ValueError('浏览器仅支持系统网络或固定代理')
    atomic(ROOT/'private'/f'{identifier}.json',route)
    audit('browser_proxy_saved',lane=identifier,mode=mode)
    return {'message':'已保存。固定代理将在此线路下次启动时使用；当前运行不会被打断'}

def save_pool(values):
    from proxy_options import validate
    path=LEGACY/'private/proxy_config.json';new=validate(values,read(path))
    atomic(path,new);audit('proxy_configuration_saved',mode=new['mode'])
    return {'message':'代理配置已保存，新请求将使用此配置。'}


def transfer_unstarted(target,source,count):
    """Move only never-started rows, with a recoverable plan and source scheduler held."""
    dst=get_lane(target);src=get_lane(source)
    if target==source:raise ValueError('来源和目标线路不能相同')
    count=int(count)
    if not 1<=count<=5000:raise ValueError('数量须为1至5000')
    sr=HERE/source;dr=HERE/target;flag=sr/'PAUSE_SCHEDULER'
    if flag.exists():raise ValueError('来源线路已有其他排程暂停，暂不转移')
    token=uuid.uuid4().hex;started=time.time()
    atomic(flag,{'request':token,'until':started+300,'reason':'local_manager_allocation'})
    try:
        # Only take tasks after the source is between authors (not mid-scroll).
        while alive(read(sr/'process.json').get('pid')):
            ack=read(sr/'scheduler_paused.json').get('at')
            ack_ts=datetime.datetime.fromisoformat(ack).timestamp() if isinstance(ack,str) else (ack or 0)
            if ack_ts>=started:break
            if time.time()-started>240:raise ValueError('来源仍在采集当前作者，本次不转移，请稍后重试')
            time.sleep(1)
        with LOCK:
            # Source-wide public history also excludes authors observed by another lane.
            from profile_priority import evidence
            observed,_=evidence(force=True)
            with database(sr/'collection.sqlite3') as db:
                db.row_factory=sqlite3.Row
                rows=[dict(x) for x in db.execute("SELECT * FROM authors a WHERE state='pending' AND profile_json IS NULL AND end_at IS NULL AND NOT EXISTS(SELECT 1 FROM members m WHERE m.author=a.id) AND NOT EXISTS(SELECT 1 FROM events e WHERE e.author=a.id) ORDER BY rank") if x['id'] not in observed][:count]
            if not rows:raise ValueError('来源没有符合条件的全局未读、从未开始作者')
            ids={x['id'] for x in rows};ownership=read(HERE/'takeover_ownership.json')
            original=read(sr/'creator_queue.json',[]);target_queue=read(dr/'creator_queue.json',[])
            additions=[x for x in original if x['douyin_id'] in ids]
            if len(additions)!=len(rows):raise ValueError('队列与归属不一致，已取消分配')
            new_ownership={**ownership,src['owner_key']:[x for x in ownership[src['owner_key']] if x not in ids],dst['owner_key']:ownership[dst['owner_key']]+sorted(ids)}
            groups=[new_ownership[x['owner_key']] for x in lanes()]+[new_ownership['already_complete_preserved']]
            if sum(map(len,groups))!=len(set().union(*map(set,groups))):raise ValueError('分配存在重复作者')
            plan={'state':'prepared','source':source,'target':target,'rows':rows,'source_queue':[x for x in original if x['douyin_id'] not in ids],
                  'target_queue':sorted(target_queue+additions,key=lambda x:x['source_rank']),'ownership':new_ownership,'token':token,'at':now()}
            plan_path=ROOT/'transfers'/(token+'.json');atomic(plan_path,plan)
            commit_transfer(plan_path,plan)
        audit('tasks_transferred',source=source,target=target,count=len(rows))
        return {'message':f'已分配 {len(rows)} 位从未开始的作者；原数据均保留'}
    finally:
        if read(flag).get('request')==token:flag.unlink(missing_ok=True)

def commit_transfer(path,plan):
    # Source row becomes an inert archival row instead of deleting evidence. The
    # durable plan is replayed idempotently after a power loss before workers start.
    sr=HERE/plan['source'];dr=HERE/plan['target']
    with database(sr/'collection.sqlite3') as db:
        db.executemany("UPDATE authors SET state='assigned_elsewhere' WHERE id=? AND state IN ('pending','assigned_elsewhere')",[(x['id'],) for x in plan['rows']])
    atomic(sr/'creator_queue.json',plan['source_queue'])
    with database(dr/'collection.sqlite3') as db:
        for row in plan['rows']:
            names=list(row);db.execute('INSERT OR IGNORE INTO authors('+','.join(names)+') VALUES('+','.join('?' for _ in names)+')',[row[k] for k in names])
            db.execute("UPDATE authors SET state='pending' WHERE id=? AND state='assigned_elsewhere'",(row['id'],))
    atomic(dr/'creator_queue.json',plan['target_queue']);atomic(HERE/'takeover_ownership.json',plan['ownership'])
    plan['state']='complete';atomic(path,plan)
    (dr/'START').touch()

def recover_transfers():
    for p in (ROOT/'transfers').glob('*.json'):
        plan=read(p)
        if plan.get('state')=='prepared':
            commit_transfer(p,plan)
            flag=HERE/plan['source']/'PAUSE_SCHEDULER'
            if read(flag).get('request')==plan['token']:flag.unlink(missing_ok=True)

def configure_export(values):
    hours=float(values.get('hours',5));formats=values.get('formats',['csv']);folder=Path(values.get('folder',''))
    if not 0.25<=hours<=168:raise ValueError('导出周期为0.25至168小时')
    if not formats or set(formats)-{'csv','xlsx','jsonl'}:raise ValueError('至少选择一种格式')
    if not folder.is_absolute():raise ValueError('请使用完整输出目录')
    folder.mkdir(parents=True,exist_ok=True)
    # The established CSV archive remains the canonical validated full export.
    with LOCK:
        c=settings();c['export']={'interval_seconds':int(hours*3600),'folder':str(folder),'formats':formats,'xlsx_max_data_rows':1000000};atomic(CONFIG,c)
        atomic(ROOT/'export_reconfigure.json',{'at':time.time(),'state':'pending_idle_boundary'})
    audit('export_configuration_saved',hours=hours,formats=formats)
    return {'message':'设置已保存。正在运行的导出先完成；下轮使用新周期。XLSX超出单表容量会分卷，完整CSV始终保留'}

def status():
    c=settings();items=[]
    for item in c['lanes']:
        if item.get('desired')=='archived':continue
        r=HERE/item['id'];p=read(r/'progress.json');process=read(r/'process.json');s=read(r/'browser_settings.json');loaded=read(r/'loaded_code.json')
        counts={};last={};works=0
        try:
            with database('file:'+str(r/'collection.sqlite3')+'?mode=ro',uri=True,timeout=2) as db:
                counts=dict(db.execute("SELECT state,count(*) FROM authors WHERE state!='assigned_elsewhere' GROUP BY state"))
                last=dict(db.execute("SELECT kind,max(at) FROM events WHERE kind IN ('saved','profile_saved') GROUP BY kind"))
                works=db.execute('SELECT count(*) FROM works').fetchone()[0]
        except sqlite3.Error:pass
        route=read(ROOT/'private'/f"{item['id']}.json")
        age=time.time()-float(p.get('at') or 0)
        error=read(r/'error.json')
        actual_state=p.get('state')
        if age>240 and actual_state in ('collecting','searching','author_cooldown'):actual_state='stale_progress'
        from lane_health import reconcile
        recovery=reconcile(item['id'],last,process)
        items.append({**item,'pid':process.get('pid'),'alive':alive(process.get('pid')),'state':actual_state,
                      'recovery':recovery,
                      'progress_age_seconds':round(age),'last_error_type':error.get('type'),
                      'author':p.get('author'),'last':last,'authors':counts,'works':works,
                      'timing':{k:s.get(k) for k in validate_timing.__globals__['TIMING']},
                      'settings_loaded':all(loaded.get('runtime_settings',{}).get(k)==s.get(k) for k in validate_timing.__globals__['TIMING']),
                      'control_loaded':loaded.get('source_mtime_ns')==(CODE/'visible_jobs.py').stat().st_mtime_ns,
                      'proxy_configured':bool(route),'proxy_effective_on_next_start':bool(route),'proxy_server':route.get('server',''),'proxy_credentials_saved':bool(route.get('username') or route.get('password')),
                      'pause_acknowledged':(r/'CONTROL_PAUSE').exists() and read(r/'control_ack.json').get('at',0)>read(r/'CONTROL_PAUSE').get('at',0)})
    pool=read(LEGACY/'private/shared_proxy_pool.json')
    pc=read(LEGACY/'private/proxy_config.json')
    return {'at':now(),'lanes':items,'backend':read(HERE/'pipeline_runtime/status.json'),
            'publication':read(HERE/'publication_runtime/status.json'),'monitor':read(HERE/'monitor_runtime/process.json'),
            'aggregate':read(HERE/'pipeline_runtime/export_status.json'),'export':read(HERE/'six_table_export_runtime/status.json'),
            'delivery':read(HERE/'six_table_export_runtime/last_success.json'),'export_options':export_options(),
            'format_export':read(ROOT/'format_export_status.json'),'supervisor':read(ROOT/'supervisor_status.json'),
            'settings':{'auto_recover':c.get('auto_recover'),'hourly_reports':c.get('hourly_reports'),'start_with_windows':c.get('start_with_windows',False)},
            'proxy':{'configured':bool(pc.get('extraction_url')),'provider_host':urlparse(pc.get('extraction_url','')).hostname,'min_extraction_seconds':pc.get('min_extraction_seconds',1.2),'rate_limit_retry_seconds':pc.get('rate_limit_retry_seconds',2),'loaded_min_extraction_seconds':read(HERE/'pipeline_runtime/loaded_code.json').get('proxy_min_extraction_seconds'),'blocked_code':pool.get('blocked_code'),'retry_after':pool.get('retry_after')},
            'latest_report':read(ROOT/'latest_local_report.json')}
