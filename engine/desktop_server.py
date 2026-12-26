import base64,hashlib,hmac,json,math,os,queue,re,secrets,sqlite3,subprocess,sys,threading,time
from http.server import BaseHTTPRequestHandler,ThreadingHTTPServer
from pathlib import Path
import collector_control as ctl
from source_mode import online, require_online, check_requirements, output_path
from local_config import CODE,worker_command,HERE,ROOT,CONFIG,atomic,read,settings,lanes
from app_policy import policy,validate,DEFAULT,needs_dates
from proxy_options import configured as proxy_configured

STOP=threading.Event();JOBS=queue.Queue();TOKEN='';SERVER=None;PORT=0;CHILDREN={};ERRORS={};LAST_LAUNCH={};LOCK=threading.RLock();EXPORT_LOCK=threading.Lock();EXPORT_QUEUED=threading.Event()
STATES={'starting':'正在打开账号','stopping':'正在保存并停止','pausing':'正在暂停','user_paused':'已暂停','stopped':'已停止','waiting_account_login':'请在账号窗口扫码登录','waiting_login':'等待登录','waiting_verification':'请在账号窗口完成验证','waiting_manual_access':'等待人工处理页面','waiting_site_recovery':'官网服务异常，等待重试','searching':'正在核对博主','collecting':'正在采集','author_cooldown':'按设置休息中','queue_finished':'本轮队列已结束','waiting_works_retry':'等待目录回补','profile_saved_works_pending':'资料已保存，目录等待回补','limit_complete':'已达到采集条数','range_complete':'日期范围已采集完成','profile_complete':'博主资料已完成','stale_progress':'状态较久未更新，请检查','needs_diagnostic':'需要检查页面','profile_saved':'资料已保存'}

def initialize():
    ROOT.mkdir(parents=True,exist_ok=True);(ROOT/'private').mkdir(exist_ok=True);(ROOT/'logs').mkdir(exist_ok=True);(HERE/'private').mkdir(exist_ok=True)
    if not CONFIG.exists():
        atomic(CONFIG,{'version':2,'running':False,'setup_complete':False,'lanes':[{'id':'browser_runtime','owner_key':'edge','name':'第1路','desired':'stopped'}],'archived_lanes':[],
          'components':{},'auto_recover':True,'hourly_reports':False,'browser_python':sys.executable,'worker_python':sys.executable,'collection':DEFAULT,
          'export':{'interval_seconds':18000,'folder':str(HERE.parent/'exports'),'formats':['csv']}})
        atomic(HERE/'takeover_ownership.json',{'edge':[],'already_complete_preserved':[]})
    # The bundled interpreter may have moved with a portable package.
    c=settings();c['worker_python']=c['browser_python']=sys.executable
    # Never launch a network task on panel startup. Saved evidence survives.
    c['running']=False
    for saved_lane in c['lanes']:saved_lane['desired']='stopped'
    retired_source=c.get('collection',{}).get('input_mode','authors')=='authors' and c.get('collection',{}).get('video_source')=='favorites'
    if retired_source:
        c['setup_complete']=False;c['running']=False
        for lane in c['lanes']:lane['desired']='stopped'
    numbered=c['lanes']+c.get('archived_lanes',[]);next_number=max([x.get('number',0) for x in numbered]+[0])+1
    for item in numbered:
        if not item.get('number'):item['number']=next_number;next_number+=1
        legacy={'browser_runtime':'第一路','sidebar_runtime':'第二路','third_runtime':'第三路'}
        if item.get('name')==legacy.get(item['id']):item['name']=f"第{item['number']}路"
    atomic(CONFIG,c)
    for lane in c['lanes']:
        r=HERE/lane['id'];r.mkdir(exist_ok=True)
        if retired_source:(r/'STOP').touch()
        schema=(CODE/'lane_schema.sql').read_text(encoding='utf-8')
        schema=re.sub(r'CREATE (TABLE|INDEX) (?!IF NOT EXISTS)',r'CREATE \1 IF NOT EXISTS ',schema,flags=re.I)
        with sqlite3.connect(r/'collection.sqlite3') as db:
            db.executescript(schema)
            db.execute('CREATE INDEX IF NOT EXISTS events_activity_at ON events(at)')
            for (identifier,) in db.execute("SELECT id FROM authors WHERE state='range_complete'").fetchall():
                checkpoint=read(r/'range_checkpoints'/(identifier+'.json'))
                if checkpoint.get('boundary',{}).get('range')!=policy()['video_dates']:
                    db.execute("UPDATE authors SET state='pending',error=NULL WHERE id=?",(identifier,))
        pause=r/'CONTROL_PAUSE'
        if pause.exists() and not pause.read_text(encoding='utf-8').strip():atomic(pause,{'at':time.time(),'owner':'local_manager'})
        if not (r/'creator_queue.json').exists():atomic(r/'creator_queue.json',[])
        if not (r/'browser_settings.json').exists():
            atomic(r/'browser_settings.json',{'browser_profile_path':str(r/'browser_profile'),'locale':'zh-CN','timezone_id':'Asia/Shanghai','minimum_scroll_seconds':5,'between_authors_seconds':30,'site_retry_seconds':180,'works_retry_seconds':600,'author_long_pause_interval_seconds':720,'author_long_pause_seconds':180,'author_order':'source_rank_asc','profile_fetch_mode':'visible_dom'})
            (r/'STOP').touch();(r/'WAIT_ACCOUNT_LOGIN').touch()
    with sqlite3.connect(HERE/'collection.sqlite') as db:db.execute('CREATE TABLE IF NOT EXISTS creators(source_rank INTEGER,nickname TEXT,douyin_id TEXT UNIQUE)')
    for name,value in [('discovery_identity_checks.json',[]),('parallel_pipeline_retry_state.json',{'metadata':{},'comments':{}}),('parallel_pipeline_lane_pauses.json',{})]:
        if not (HERE/name).exists():atomic(HERE/name,value)
    for folder in ('download_runtime','pipeline_runtime','publication_runtime','guest_metadata','guest_comments','creator_profile_observations'):(HERE/folder).mkdir(exist_ok=True)
    if retired_source:
        for folder in ('download_runtime','pipeline_runtime','publication_runtime'):(HERE/folder/'STOP').touch()
    if not (HERE/'pipeline_runtime/comment_settings.json').exists():
        from comment_options import DEFAULT as comment_defaults
        atomic(HERE/'pipeline_runtime/comment_settings.json',comment_defaults)
    import panel_operations
    panel_operations.recover_plans();ctl.recover_transfers()
    import profile_recovery
    profile_recovery.recover_interrupted()
    # Recoverable assignment plans are replayed first. Other interrupted UI jobs
    # must not masquerade as still running, or silently replay start commands.
    for path in (ROOT/'jobs').glob('*.json'):
        old=read(path)
        if old.get('state') in ('queued','running'):
            atomic(path,{'state':'error','message':'软件上次异常退出。已恢复可恢复的名单事务；请核对当前状态后重新操作。没有自动重放开始或账号切换指令。'})

def basic_values(data):
    p=validate(policy()|data.get('network',{}))
    ex=data['export'];hours=ex['hours']
    if type(hours) not in (float,int) or not math.isfinite(hours) or not 0.25<=hours<=168:raise ValueError('导出间隔为0.25至168小时')
    formats=ex.get('formats',['csv'])
    if not isinstance(formats,list) or not formats or set(formats)-{'csv','xlsx','jsonl'}:raise ValueError('导出格式无效')
    folder=output_path(ex.get('folder') or HERE.parent/'exports')
    folder.mkdir(parents=True,exist_ok=True)
    if p['network']=='proxy' and not proxy_configured(read(HERE/'private/proxy_config.json')):raise ValueError('请先保存代理配置，或者选择直接连接')
    return p,{'interval_seconds':int(hours*3600),'folder':str(folder),'formats':sorted(set(formats)|{'csv'})}

def save_basic(data):
    with LOCK,ctl.LOCK:
        p,ex=basic_values(data);c=settings();c['collection']=p;c['export']=ex;atomic(CONFIG,c)
    return {'message':'基础配置已保存。'}

def require_supported_source(p=None):
    p=p or policy()
    if p['input_mode']=='authors' and p['video_source']=='favorites':
        raise ValueError('收藏采集已移除，请选择作品、推荐或喜欢并保存')

def save_collection(data):
    from comment_options import validate as comment_validate,options
    p=validate(policy()|data['collection'])
    require_supported_source(p)
    co=comment_validate(data['comments']) if p['comments'] else options()
    co['enabled']=p['comments']
    ex=basic_values(data)[1] if 'export' in data else settings()['export']
    if (p['metadata'] or p['comments'] or p['video_files'] or needs_dates(p)) and p['network']=='proxy' and not proxy_configured(read(HERE/'private/proxy_config.json')):raise ValueError('请在基础配置中保存代理服务，或者选择直接连接')
    with LOCK,ctl.LOCK:
        c=settings();old=policy();
        if (old['input_mode']!=p['input_mode'] or old['video_source']!=p['video_source']) and (c.get('running') or any(ctl.alive(read(HERE/x['id']/'process.json').get('pid')) for x in lanes())):raise ValueError('请先停止全部并等待窗口关闭，再切换采集对象，进度会保留。')
        c['collection']=p;c['comment_settings']=co;c['export']=ex;c['setup_complete']=True;atomic(CONFIG,c)
        atomic(HERE/'pipeline_runtime/comment_settings.json',co)
        if old['video_dates']!=p['video_dates'] or old['metadata']!=p['metadata'] or old['details']!=p['details']:
            queue_path=HERE/'pipeline_runtime/queue.sqlite3'
            if queue_path.exists():
                with ctl.database(queue_path) as db:
                    db.execute("UPDATE jobs SET state='pending',retry=0,error=NULL WHERE state IN ('excluded','awaiting_date')")
                    # A date-only check is not a completed detail collection.
                    for row in db.execute("SELECT id FROM jobs WHERE kind='metadata' AND state='done'").fetchall():
                        vid=row[0]
                        from app_policy import saved_video_date
                        from app_policy import metadata_covers
                        if needs_dates(p) and saved_video_date(vid) is None or p['metadata'] and not metadata_covers(read(HERE/'guest_metadata'/(vid+'.json')),p):
                            db.execute("UPDATE jobs SET state='pending',retry=0 WHERE kind='metadata' AND id=?",(vid,))
        for lane in lanes():
            r=HERE/lane['id'];s=read(r/'browser_settings.json');s['collection_policy_updated_at']=time.time();atomic(r/'browser_settings.json',s)
            if (old['video_dates']!=p['video_dates'] or old['video_source']!=p['video_source'] or old['video_limit']!=p['video_limit']) and p['directory']:
                with ctl.database(r/'collection.sqlite3') as db:
                    from link_imports import bind_mode_filter
                    bind_mode_filter(db)
                    db.execute("UPDATE authors SET state='pending',error=NULL,end_at=NULL WHERE selected_task(id) AND state IN ('range_complete','complete','limit_complete')")
                (r/'START').touch()
            if p['directory'] and not old['directory']:
                with ctl.database(r/'collection.sqlite3') as db:
                    from link_imports import bind_mode_filter
                    bind_mode_filter(db)
                    db.execute("UPDATE authors SET state='pending',end_at=NULL WHERE selected_task(id) AND state='profile_complete'")
                (r/'START').touch()
    return {'message':'设置已保存，将用于后续采集。已有结果保留。'}

def stop_all():
    with LOCK,ctl.LOCK:
        c=settings();c['running']=False;c['stop_generation']=c.get('stop_generation',0)+1
        for lane in c['lanes']:
            lane['desired']='stopped';r=HERE/lane['id'];(r/'STOP').touch();(r/'CONTROL_PAUSE').unlink(missing_ok=True)
        atomic(CONFIG,c)
        (HERE/'download_runtime/STOP').touch();(HERE/'pipeline_runtime/STOP').touch();(HERE/'publication_runtime/STOP').touch()
    # Cancel queued start/resume requests so a delayed click cannot undo stop.
    retained=[]
    while True:
        try:job=JOBS.get_nowait()
        except queue.Empty:break
        identifier,name,data=job;JOBS.task_done()
        if name in ('start','renew_session','restore_session') or name=='lane' and data.get('operation') in ('resume','login','new_account'):
            atomic(ROOT/'jobs'/(identifier+'.json'),{'state':'error','message':'已被停止操作取消，请按需重新开始'})
        else:retained.append(job)
    for job in retained:JOBS.put(job)
    return {'message':'已请求停止。正在处理的数据会先保存；账号和进度保留，可再次开始。'}

def preflight(browser=True):
    require_online()
    check_requirements(browser)
    import shutil
    from runtime_environment import find_edge
    if browser and find_edge() is None:raise ValueError('未检测到 Microsoft Edge。请安装桌面版 Edge 后重新打开软件；已有数据保留。')
    if shutil.disk_usage(HERE).free<512*1024*1024:raise ValueError('用户数据所在磁盘剩余空间不足512MB，请先腾出空间，已有进度保留')

def ensure_start_allowed(generation):
    if settings().get('stop_generation',0)!=generation:raise ValueError('已按停止操作取消本次启动，请按需重新开始。')

def action(name,data):
    if name in ('start','recover_lane','renew_session','restore_session') or (name=='lane' and data.get('operation') in ('login','resume','new_account')):
        require_online()
    import panel_operations as po
    generation=data.get('_stop_generation',settings().get('stop_generation',0))
    if name=='preview_import':return po.preview_import(data)
    if name=='commit_import':return po.commit_import(data)
    if name=='allocate':return po.allocate_unassigned(data)
    if name=='collection':return save_collection(data)
    if name=='method':
        method=data.get('method')
        if method not in ('authors','works','recommended','likes','videos','keywords'):raise ValueError('请选择采集方式')
        with LOCK,ctl.LOCK:
            c=settings();p=policy();mode=method if method in ('videos','keywords') else 'authors';source=method if method in ('works','recommended','likes') else p['video_source']
            if p['input_mode']==mode and p['video_source']==source:return {'message':'采集方式未改变'}
            if c.get('running') or any(ctl.alive(read(HERE/x['id']/'process.json').get('pid')) for x in lanes()):raise ValueError('请先停止全部并等待窗口关闭，再切换采集方式，已有数据保留。')
            p.update(input_mode=mode,video_source=source)
            if mode!='authors':p.update(profile=False,directory=True)
            c['collection']=validate(p);c['setup_complete']=False;atomic(CONFIG,c)
            for lane in lanes():
                r=HERE/lane['id']
                with ctl.database(r/'collection.sqlite3') as db:db.execute("UPDATE authors SET state='pending',error=NULL,end_at=NULL WHERE state!='assigned_elsewhere'")
            return {'message':'采集方式已选择，请导入对应名单并保存采集内容。'}
    if name=='basic':return save_basic(data)
    if name=='window':
        from window_manager import request
        return request(data['id'],data.get('operation','focus'))
    if name=='minimize_windows':
        from window_manager import request
        results=[]
        for item in lanes():
            if ctl.alive(read(HERE/item['id']/'process.json').get('pid')):results.append(request(item['id'],'minimize'))
        return {'message':f'已请求收起 {len(results)} 个账号窗口，采集会继续。'}
    if name in ('renew_session','restore_session'):
        preflight()
        import profile_recovery
        return profile_recovery.switch(data['id'],restore=name=='restore_session',generation=generation)
    if name=='pool_proxy':
        require_online()
        return ctl.save_pool(data)
    if name=='add_lane':return ctl.add_lane(data.get('name',''))
    if name=='timing':return ctl.save_timing(data['id'],data['values'])
    if name=='retry_authors':return po.retry_authors(data)
    if name=='retry_reviews':
        from review_operations import retry_batch
        return retry_batch(data)
    if name=='balance_service':
        from service_queue_balance import rebalance
        return rebalance(data.get('lanes',[]))
    if name=='rebalance':return po.rebalance(data)
    if name=='lane':
        op=data['operation'];item=ctl.get_lane(data['id'])
        if op=='resume':require_supported_source()
        if op=='resume' and policy()['input_mode']=='videos':raise ValueError('视频链接模式请在实时状态开始，无需启动线路')
        if op in ('login','resume','new_account'):preflight()
        if op=='new_account':
            import profile_recovery
            return profile_recovery.switch(item['id'],generation=generation)
        if op in ('resume','login'):
          with ctl.LOCK:
            ensure_start_allowed(generation)
            if op=='login':return ctl.lane_action(item['id'],op)
            if not settings().get('setup_complete'):raise ValueError('请先保存采集内容')
            if not read(HERE/item['id']/'creator_queue.json'):raise ValueError('本路还没有名单，请先导入或分配名单')
            c=settings();c['running']=True;atomic(CONFIG,c)
            return ctl.lane_action(item['id'],op)
        if op=='remove':
            r=HERE/item['id']
            if ctl.alive(read(r/'process.json').get('pid')):raise ValueError('请先停止本路，等待实际停止后再移除。任务和历史数据会保留。')
            with ctl.LOCK:
                c=settings();c['lanes']=[x for x in c['lanes'] if x['id']!=item['id']];c.setdefault('archived_lanes',[]).append(dict(item,desired='archived',archived_at=time.time()));atomic(CONFIG,c);(r/'STOP').touch()
            return {'message':'线路已移入归档，账号、名单和数据已保留，可随时恢复。'}
        return ctl.lane_action(item['id'],op)
    if name=='restore_lane':
        with ctl.LOCK:
            c=settings();item=next((x for x in c.get('archived_lanes',[]) if x['id']==data.get('id')),None)
            if not item:raise ValueError('找不到该历史线路')
            if len(c['lanes'])>=24:raise ValueError('最多同时使用24条线路，请先归档一条再恢复。')
            c['archived_lanes']=[x for x in c['archived_lanes'] if x['id']!=item['id']]
            c['lanes'].append(dict(item,desired='stopped'));atomic(CONFIG,c);(HERE/item['id']/'STOP').touch()
        return {'message':'线路已恢复。准备好后可点击“开始 / 继续”。'}
    if name=='start':
        require_supported_source()
        direct=policy()['input_mode']=='videos'
        preflight(browser=not direct)
        c=settings()
        if not c.get('setup_complete'):raise ValueError('请先在第二步保存采集内容')
        from link_imports import mode_matches
        if not direct and not any(mode_matches(x,policy()['input_mode']) for x in po.ownership_ids()):raise ValueError('请先导入名单，再到“线路管理”分配')
        if not direct and not c['lanes']:raise ValueError('请添加一条线路')
        from link_imports import direct_rows
        if direct and not direct_rows():raise ValueError('请先导入视频链接')
        with ctl.LOCK:
            ensure_start_allowed(generation);(HERE/'ACCESS_REVIEW').unlink(missing_ok=True);c=settings();c['running']=True;atomic(CONFIG,c)
        for lane in ([] if direct else lanes()):
            with ctl.LOCK:
                ensure_start_allowed(generation)
                if read(HERE/lane['id']/'creator_queue.json',[]):ctl.lane_action(lane['id'],'resume')
        return {'message':'已开始处理视频链接。启用评论时会另开可见网页，受限时请暂停核对。' if direct else '已开始。若官网要求登录或验证，请在对应账号窗口手动完成。'}
    if name=='stop':return stop_all()
    if name=='export':
        if not EXPORT_LOCK.acquire(blocking=False):raise ValueError('已有导出正在进行')
        try:
            atomic(ROOT/'export_attempt.json',{'at':time.time()})
            if ctl.alive(read(ROOT/'export_process.json').get('pid')):raise ValueError('已有导出正在进行，请等待完成。')
            started=time.time()
            with (ROOT/'logs/desktop_export.log').open('ab') as log:
                child=subprocess.Popen(worker_command('desktop_export.py'),cwd=HERE.parent,stdout=log,stderr=log,creationflags=0x08000000)
                CHILDREN['export']=child;atomic(ROOT/'export_process.json',{'pid':child.pid,'at':started})
                code=child.wait()
            result=read(ROOT/'export_status.json')
            if code or result.get('state')!='complete' or result.get('at',0)<started:raise ValueError('本次导出未完成，已有文件和采集进度保留，请检查导出状态。')
            return {'message':'导出完成：'+result['folder'],'receipt':result}
        finally:EXPORT_LOCK.release()
    if name=='retry_backend':
        # Only network/interface failures, never supplier protection or identity deadlines.
        path=HERE/'pipeline_runtime/queue.sqlite3'
        if not path.exists():return {'message':'当前没有需要重试的项目。'}
        with ctl.database(path) as db:
            if not db.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='jobs'").fetchone():return {'message':'当前没有需要重试的项目。'}
            changed=db.execute("UPDATE jobs SET retry=?,attempts=0 WHERE state='pending' AND error IS NOT NULL AND error NOT IN ('comment_video_mismatch','ProxyServiceError','ProxyRateLimited')",(time.time(),)).rowcount
        return {'message':f'已安排重试 {changed} 个项目。需要登录或检查代理的问题，请先处理后再继续。'}
    if name=='open_videos':
        folder=output_path(policy()['download']['folder'] or HERE.parent/'videos');folder.mkdir(parents=True,exist_ok=True);os.startfile(folder);return {'message':'已打开视频保存目录'}
    if name=='retry_downloads':
        q=HERE/'download_runtime/queue.sqlite3'
        if q.exists():
            with ctl.database(q) as db:db.execute("UPDATE jobs SET retry=0,error=NULL WHERE state='pending'")
        return {'message':'未完成的视频已安排重试，开始采集后继续下载。'}
    if name=='open_folder':
        p=output_path(settings()['export']['folder']);p.mkdir(parents=True,exist_ok=True);os.startfile(p);return {'message':'已打开导出目录'}
    if name=='open_data':os.startfile(HERE.parent);return {'message':'已打开用户数据目录'}
    if name=='recover_lane':
        item=ctl.get_lane(data['id'])
        if item['desired'] in ('stopped','archived'):raise ValueError('线路已停止，请使用开始；归档线路不会自动恢复')
        import lane_health
        return lane_health.recover(item['id'])
    if name=='exit':
        stop_all()
        deadline=time.time()+120
        while time.time()<deadline:
            own=[read(HERE/x['id']/'process.json').get('pid') for x in lanes()]+[read(HERE/'download_runtime/process.json').get('pid'),read(HERE/'pipeline_runtime/process.json').get('pid'),read(HERE/'publication_runtime/status.json').get('pid'),read(ROOT/'export_process.json').get('pid')]
            if not any(ctl.alive(x) for x in own):
                STOP.set();threading.Thread(target=SERVER.shutdown,daemon=True).start();return {'message':'已安全退出'}
            time.sleep(1)
        raise ValueError('仍有请求正在保存，未强制关闭。请稍后再次退出。')
    raise ValueError('不支持的操作')

def worker():
    while not STOP.is_set():
        try:identifier,name,data=JOBS.get(timeout=1)
        except queue.Empty:continue
        path=ROOT/'jobs'/(identifier+'.json');atomic(path,{'state':'running'})
        try:result=action(name,data);atomic(path,{'state':'complete','result':result})
        except Exception as e:atomic(path,{'state':'error','message':str(e) if isinstance(e,ValueError) else '操作失败：'+type(e).__name__+'。数据已保留，请检查运行环境。'})
        finally:
            if name=='export':EXPORT_QUEUED.clear()
            JOBS.task_done()

def launch_component(name,script,args,process_file):
    require_online()
    p=CHILDREN.get(name)
    if p and p.poll() is None:return
    if ctl.alive(read(HERE/process_file).get('pid')):return
    if time.time()-LAST_LAUNCH.get(name,0)<60:return
    LAST_LAUNCH[name]=time.time()
    with (ROOT/'logs'/(name+'.log')).open('ab') as log:
        CHILDREN[name]=subprocess.Popen(worker_command(script,*args),cwd=HERE.parent,stdout=log,stderr=log,creationflags=0x08000000)

def supervisor():
    if not online():return
    while not STOP.is_set():
        try:
            if (HERE/'ACCESS_REVIEW').exists():
                if settings().get('running') or any(x.get('desired')=='running' for x in lanes()):stop_all()
                STOP.wait(1)
                continue
            with ctl.LOCK:
                c=settings()
                for lane in c['lanes']:
                    if lane['desired'] not in ('running','login','paused'):continue
                    r=HERE/lane['id']
                    if ctl.alive(read(r/'process.json').get('pid')) or (r/'STOP').exists():continue
                    key=lane['id'];hist=LAST_LAUNCH.setdefault(key,[]);hist[:]=[t for t in hist if time.time()-t<600]
                    if len(hist)>=3:ERRORS[key]='本路连续启动失败，已暂停自动重试，请检查 Edge 是否安装';continue
                    if hist and time.time()-hist[-1]<60:continue
                    hist.append(time.time());ctl.launch_lane(lane)
                if c.get('running'):
                    if policy()['video_files']:
                        (HERE/'download_runtime/STOP').unlink(missing_ok=True)
                        launch_component('downloads','video_downloads.py',[],'download_runtime/process.json')
                    (HERE/'publication_runtime/STOP').unlink(missing_ok=True)
                    launch_component('publication','publish_bridge.py',[],'publication_runtime/status.json')
                    if policy()['metadata'] or policy()['comments'] or needs_dates() or policy()['input_mode']=='videos':
                        (HERE/'pipeline_runtime/STOP').unlink(missing_ok=True)
                        launch_component('backend','durable_pipeline.py',['--run','--workers','64'],'pipeline_runtime/process.json')
                    last=read(ROOT/'last_export.json').get('at',read(ROOT/'first_run.json').get('at',time.time()))
                    retry_ok=time.time()-read(ROOT/'export_attempt.json').get('at',0)>=300
                    if time.time()-last>=c['export']['interval_seconds'] and retry_ok and not EXPORT_LOCK.locked() and not EXPORT_QUEUED.is_set():
                        EXPORT_QUEUED.set();JOBS.put((secrets.token_hex(16),'export',{}))
        except Exception as e:ERRORS['supervisor']=type(e).__name__
        STOP.wait(5)

def status():
    import panel_operations as po
    c=settings();items=[];activity=[];clock=time.time();activity_start=int(clock//60)*60-59*60
    for lane in lanes():
        r=HERE/lane['id'];prog=read(r/'progress.json');pid=read(r/'process.json').get('pid');alive=ctl.alive(pid)
        with ctl.database('file:'+str(r/'collection.sqlite3')+'?mode=ro',uri=True) as db:
            from link_imports import bind_mode_filter
            bind_mode_filter(db)
            counts=dict(db.execute("SELECT state,count(*) FROM authors WHERE selected_task(id) AND state!='assigned_elsewhere' GROUP BY state"));last=dict(db.execute("SELECT kind,max(at) FROM events WHERE kind IN ('saved','profile_saved') GROUP BY kind"))
            activity.extend(db.execute("SELECT CAST(at/60 AS INTEGER)*60,kind,sum(amount) FROM events WHERE selected_task(author) AND at>=? AND at<=? AND (kind='saved' AND coalesce(note,'source:works')=? OR kind='profile_saved' AND ?='works') GROUP BY CAST(at/60 AS INTEGER),kind",(activity_start,clock,'source:'+__import__('app_policy').selected_source(),__import__('app_policy').selected_source())).fetchall())
            from content_sources import lane_video_counts
            works,current_saved=lane_video_counts(db,__import__('app_policy').selected_source(),prog.get('author'))
        state=prog.get('state','stopped') if alive else 'stopped'
        heartbeat=prog.get('at',0)
        if alive and state in ('waiting_login','waiting_verification','waiting_manual_access'):
            observation=read(r/'observation.json')
            if observation.get('pid')==pid:
                heartbeat=max(heartbeat,observation.get('at',0))
        if alive and heartbeat<clock-240:state='stale_progress'
        if alive and (r/'WAIT_ACCOUNT_LOGIN').exists():state='waiting_account_login'
        if alive and lane.get('desired')=='stopped':state='stopping'
        elif not alive and lane.get('desired') in ('running','login') and time.time()-read(r/'launch_request.json').get('at',0)<30:state='starting'
        elif alive and lane.get('desired')=='paused':state='user_paused' if read(r/'control_ack.json').get('at',0)>=read(r/'CONTROL_PAUSE').get('at',time.time()) else 'pausing'
        from service_circuit import ServiceCircuit
        import profile_recovery
        circuit=ServiceCircuit(r/'service_circuit.json');recovery=profile_recovery.status(lane['id'],last)
        attention='verify' if state in ('waiting_verification','waiting_manual_access') else 'login' if state in ('waiting_account_login','waiting_login') else 'session' if circuit.needs_session_rebuild() else 'check' if state in ('needs_diagnostic','stale_progress') else ''
        loaded_count=prog.get('loaded');declared=prog.get('declared')
        catchup=state=='collecting' and prog.get('works_scan_author')==prog.get('author') and prog.get('rereading_saved_works') is True
        from account_identity import status as account_status
        lane={**lane,'account':account_status(r,alive)}
        items.append({**lane,'loaded':loaded_count,'declared':declared,'current_saved':current_saved,'catching_up':catchup,'page_updated_at':prog.get('at'),'state_code':state,'attention':attention,'rebuild_required':circuit.needs_session_rebuild(),'retry_at':circuit.state.get('until'),'recovery':recovery,'alive':alive,'state':STATES.get(state,state),'pid':pid,'author':__import__('link_imports').display_target(prog['author']) if prog.get('author') else None,'authors':counts,'works':works,'last':last,'timing':read(r/'browser_settings.json'),'timing_loaded':read(r/'loaded_code.json').get('runtime_settings'), 'error':ERRORS.get(lane['id'])})
    loaded=read(HERE/'pipeline_runtime/status.json');proxy=read(HERE/'private/proxy_config.json');pool=read(HERE/'private/shared_proxy_pool.json')
    from activity_trend import buckets
    trend=buckets(activity,clock)
    failures=[];queuepath=HERE/'pipeline_runtime/queue.sqlite3'
    if queuepath.exists():
        with ctl.database('file:'+str(queuepath)+'?mode=ro',uri=True,timeout=2) as db:
            if db.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='jobs'").fetchone():
                failures=[{'kind':k,'error':e,'count':n,'retry_at':r} for k,e,n,r in db.execute("SELECT kind,error,count(*),min(retry) FROM jobs WHERE state='pending' AND error IS NOT NULL GROUP BY kind,error ORDER BY count(*) DESC LIMIT 10")]
    from runtime_environment import summary as environment_summary
    from link_imports import direct_rows
    from selection_status import summary as selected_summary
    selected=selected_summary();trend=buckets(selected['activity'],clock) if policy()['input_mode']=='videos' else trend;loaded={**loaded,'counts':selected['counts']};failures=selected['failures']
    return {'online':online(),'synthetic':(HERE.parent/'.synthetic').exists(),'access_review':(HERE/'ACCESS_REVIEW').exists(),'selection':selected,'direct_videos_count':len(direct_rows()),'environment':environment_summary(HERE),'at':time.time(),'version':'1.3.1-source.1','trend':trend,'lanes':items,'archived_count':len(c.get('archived_lanes',[])),'archived_lanes':[{'id':x['id'],'name':x['name']} for x in c.get('archived_lanes',[])],'failures':failures,'running':c.get('running'), 'setup_complete':c.get('setup_complete'),'collection':policy(),'comments':__import__('comment_options').options(),'export':c['export'],'export_status':read(ROOT/'export_status.json'),'downloads':read(HERE/'download_runtime/status.json'),'downloads_alive':ctl.alive(read(HERE/'download_runtime/process.json').get('pid')),'export_last_success':{k:v for k,v in read(ROOT/'last_export.json').items() if k in ('at','folder','tables','files')},'backend':loaded,'backend_alive':ctl.alive(loaded.get('pid')),'policy_loaded':loaded.get('loaded_policy')==policy() and ctl.alive(loaded.get('pid')),'proxy':__import__('proxy_options').public_settings(proxy,pool),'authors':po.authors_overview(),'errors':ERRORS,'data_folder':str(HERE.parent)}

class Handler(BaseHTTPRequestHandler):
    def send(self,code,body,mime='application/json'):
        self.send_response(code);self.send_header('Content-Type',mime+'; charset=utf-8');self.send_header('Cache-Control','no-store');self.send_header('X-Content-Type-Options','nosniff');self.send_header('X-Frame-Options','DENY');self.send_header('Content-Security-Policy',"default-src 'self'; script-src 'self' 'unsafe-inline'; style-src 'self' 'unsafe-inline'; connect-src 'self'; frame-ancestors 'none'");self.end_headers()
        if isinstance(body,bytes):self.wfile.write(body)
        else:
            encoder=json.JSONEncoder(ensure_ascii=False);buffer=[];size=0
            for piece in encoder.iterencode(body):
                buffer.append(piece);size+=len(piece)
                if size>=32768:self.wfile.write(''.join(buffer).encode());buffer=[];size=0
            if buffer:self.wfile.write(''.join(buffer).encode())
    def local(self):return self.headers.get('Host') in (f'127.0.0.1:{PORT}',f'localhost:{PORT}')
    def do_GET(self):
        from urllib.parse import urlsplit,parse_qs
        if not self.local():return self.send(403,{'error':'仅允许本机访问'})
        if self.path=='/':return self.send(200,(CODE/'desktop.html').read_text(encoding='utf-8').replace('__TOKEN__',TOKEN).encode(),'text/html')
        if self.path=='/app.svg':return self.send(200,(CODE/'app.svg').read_bytes(),'image/svg+xml')
        if self.path=='/api/status':
            try:return self.send(200,status())
            except Exception as e:return self.send(503,{'error':'状态读取失败：'+type(e).__name__})
        if self.path.startswith('/api/reviews?'):
            from review_operations import page
            try:return self.send(200,page({k:v[0] for k,v in parse_qs(urlsplit(self.path).query).items()}))
            except ValueError as e:return self.send(400,{'error':str(e)})
        if urlsplit(self.path).path=='/template.csv':
            kind=parse_qs(urlsplit(self.path).query).get('kind',['authors'])[0]
            header={'authors':'抖音号,名称,主页链接','roster':'抖音号,名称,主页链接','names':'名称','homepage':'主页链接,名称','videos':'视频链接','keywords':'关键词'}.get(kind)
            if header is None:return self.send(400,{'error':'模板类型无效'})
            return self.send(200,('\ufeff'+header+'\r\n').encode(),'text/csv')
        if re.fullmatch('/api/job/[a-f0-9]{32}',self.path):return self.send(200,read(ROOT/'jobs'/(self.path.rsplit('/',1)[1]+'.json')))
        return self.send(404,{'error':'页面不存在'})
    def do_POST(self):
        if not self.local() or self.headers.get('Origin') not in (f'http://127.0.0.1:{PORT}',f'http://localhost:{PORT}') or not hmac.compare_digest(self.headers.get('X-Control-Token',''),TOKEN):return self.send(403,{'error':'请从软件窗口操作，或刷新页面'})
        if self.path!='/api/action':return self.send(404,{'error':'接口不存在'})
        try:
            length=int(self.headers.get('Content-Length',0))
            if not 0<length<=12*1024*1024:raise ValueError()
            payload=json.loads(self.rfile.read(length));name=payload['action'];data=payload.get('data',{})
            if not isinstance(name,str) or not isinstance(data,dict):raise ValueError()
        except (ValueError,KeyError):return self.send(400,{'error':'请求格式错误'})
        urgent=name in ('stop','window')
        if not urgent and JOBS.qsize()>20:return self.send(429,{'error':'操作队列繁忙，请稍后再试'})
        if name in ('start','renew_session','restore_session') or name=='lane' and data.get('operation') in ('resume','login','new_account'):
            data['_stop_generation']=settings().get('stop_generation',0)
        identifier=secrets.token_hex(16);atomic(ROOT/'jobs'/(identifier+'.json'),{'state':'queued'})
        if name in ('stop','window'):
            try:atomic(ROOT/'jobs'/(identifier+'.json'),{'state':'complete','result':stop_all() if name=='stop' else action(name,data)})
            except Exception:atomic(ROOT/'jobs'/(identifier+'.json'),{'state':'error','message':'操作未完成，请确认窗口已打开后重试'})
        else:JOBS.put((identifier,name,data))
        self.send(202,{'job':identifier})
    def log_message(self,*args):pass

class LocalHTTPServer(ThreadingHTTPServer):
    # SO_REUSEADDR on Windows may route requests to an older listener.
    allow_reuse_address=False
    def server_bind(self):
        import socket
        if os.name=='nt':self.socket.setsockopt(socket.SOL_SOCKET,socket.SO_EXCLUSIVEADDRUSE,1)
        super().server_bind()

def main(root,port,opener):
    global SERVER,PORT,TOKEN
    initialize();TOKEN=secrets.token_hex(32)
    if not (ROOT/'first_run.json').exists():atomic(ROOT/'first_run.json',{'at':time.time()})
    try:SERVER=LocalHTTPServer(('127.0.0.1',port),Handler)
    except OSError:SERVER=LocalHTTPServer(('127.0.0.1',0),Handler)
    PORT=SERVER.server_port;url=f'http://127.0.0.1:{PORT}/';atomic(root/'endpoint.json',{'pid':os.getpid(),'url':url})
    for f in (worker,supervisor):threading.Thread(target=f,daemon=True).start()
    if opener:opener(url)
    try:SERVER.serve_forever()
    finally:STOP.set();SERVER.server_close()
