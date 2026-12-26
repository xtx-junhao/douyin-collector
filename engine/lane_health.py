"""Evidence-based, lane-local diagnosis and user-requested recovery."""
import ctypes,json,re,subprocess,time,uuid
from pathlib import Path
from local_config import CODE,HERE,ROOT,read,atomic
import collector_control as ctl

def classify(progress,process,live,last,error,controls,now):
    born=float(process.get('started') or 0);at=float(progress.get('at') or 0)
    age=max(0,now-max(at,born));last_save=max(last.values(),default=0)
    state=progress.get('state','unknown');code='healthy';eligible=False
    reason='进度持续更新，无需重启。'
    if controls or state in ('waiting_login','waiting_verification','waiting_manual_access','waiting_account_login','user_paused'):
        code='protected_wait';reason='当前等待登录、验证或已主动暂停，请先完成对应操作；不会自动清除保护。'
    elif state in ('waiting_site_recovery','waiting_works_retry','queue_finished'):
        code='scheduled_wait';reason='当前为网站恢复、作品回补或队列等待；重启不能解决网站服务异常。'
    elif not live:
        code='exited';reason='本路控制程序已退出，可以续用原登录资料和队列启动。';eligible=True
    elif now-born<240:
        code='starting';reason='本路刚启动，先等待页面连接和进度更新。'
    elif state=='author_cooldown' and float(progress.get('resume_at') or 0)>now:
        code='scheduled_wait';reason='仍在计划休息时间内，到时自动继续。'
    elif age<300 or now-last_save<300:
        pass
    else:
        code='stalled';eligible=True;reason='本路超过5分钟没有新进度，可以尝试恢复。'
        if float(error.get('at') or 0)>=born and error.get('type')=='MemoryError':
            code='memory_error';reason='内存不足，本路已超过5分钟没有新进度。'
    return {'code':code,'reason':reason,'can_recover':eligible,'progress_age_seconds':round(age),
            'last_saved_at':last_save or None,'resume_at':progress.get('resume_at'),'pid':process.get('pid'),
            'state':state,'checked_at':now}

def diagnose(identifier):
    item=ctl.get_lane(identifier);r=HERE/item['id'];p=read(r/'progress.json');proc=read(r/'process.json')
    last={}
    try:
        with ctl.database('file:'+str(r/'collection.sqlite3')+'?mode=ro',uri=True,timeout=3) as db:
            last=dict(db.execute("SELECT kind,max(at) FROM events WHERE kind IN ('saved','profile_saved') GROUP BY kind"))
    except Exception:raise ValueError('暂时无法读取进度，请稍后重试。')
    controls=[n for n in ('STOP','CONTROL_PAUSE','PAUSE_SCHEDULER','WAIT_ACCOUNT_LOGIN') if (r/n).exists()]
    if item.get('desired') in ('paused','stopped','login','archived'):controls.append('desired')
    error=read(r/'error.json');born=float(proc.get('started') or 0)
    for name in ('stderr.log','restart_stderr.log'):
        f=r/name
        if f.exists() and f.stat().st_mtime>=born:
            with f.open('rb') as stream:
                stream.seek(max(0,f.stat().st_size-8192));tail=stream.read().decode('utf-8','replace')
            if 'MemoryError' in tail and 'Connection.run()' in tail:
                error={'type':'MemoryError','at':f.stat().st_mtime};break
    d=classify(p,proc,ctl.alive(proc.get('pid')),last,error,controls,time.time())
    d.update(lane=item['id'],name=item['name'],author=p.get('author'),controls=controls,
             latest_recovery=read(ROOT/'health'/item['id']/'latest.json'))
    atomic(ROOT/'health'/item['id']/'diagnosis.json',d)
    return d

def process_inventory():
    cmd="[Console]::OutputEncoding=[Text.UTF8Encoding]::new(); Get-CimInstance Win32_Process | Select-Object ProcessId,ParentProcessId,Name,CommandLine,@{n='Birth';e={$_.CreationDate.ToUniversalTime().Ticks.ToString()}} | ConvertTo-Json -Compress"
    out=subprocess.check_output(['powershell.exe','-NoProfile','-Command',cmd],timeout=30,creationflags=0x08000000)
    return json.loads(out.decode('utf-8-sig'))

def matches_lane(row,lane):
    cmd=row.get('CommandLine') or ''
    expected=str(CODE/'browser_session.py').replace('\\','/').lower()
    if expected not in cmd.replace('\\','/').lower():return False
    if (CODE.parent/'worker.py').exists():
        binding=re.search(r'--data-work\s+(?:"([^"]+)"|(\S+))',cmd)
        if not binding or Path(binding.group(1) or binding.group(2)).resolve()!=HERE.resolve():return False
    if row.get('Name','').lower() not in ('python.exe','pythonw.exe') or not re.search(r'[/\\\s]browser_session\.py(?:["\s]|$)',cmd):return False
    explicit=re.search(r'--lane\s+([^\s"]+)',cmd)
    actual=explicit.group(1) if explicit else 'third_runtime' if '--third-lane' in cmd else 'sidebar_runtime' if '--second-lane' in cmd else 'browser_runtime'
    return actual==lane

def tree(rows,pid,lane):
    root=next((x for x in rows if x['ProcessId']==pid),None)
    if not root or not matches_lane(root,lane):raise ValueError('无法确认本路状态，未执行恢复。请重新打开软件后检查。')
    ids={pid};ordered=[root]
    for parent in ordered:
        for row in rows:
            if row['ParentProcessId']==parent['ProcessId'] and row['ProcessId'] not in ids:
                ordered.append(row);ids.add(row['ProcessId'])
    return [{'pid':x['ProcessId'],'birth':x['Birth']} for x in ordered]

def stop_verified_tree(plan,path):
    # Creation timestamps prevent PID reuse from targeting an unrelated process.
    atomic(path,plan)
    script="$items=Get-Content -LiteralPath $args[0] -Raw | ConvertFrom-Json; foreach($item in $items){$p=Get-Process -Id ([int]$item.pid) -ErrorAction SilentlyContinue; if($p){$ticks=$p.StartTime.ToUniversalTime().Ticks; if(($ticks-($ticks%10)).ToString() -eq $item.birth){try {Stop-Process -Id $p.Id -ErrorAction Stop} catch {$still=Get-Process -Id ([int]$item.pid) -ErrorAction SilentlyContinue; if($still){$born=$still.StartTime.ToUniversalTime().Ticks; if(($born-($born%10)).ToString() -eq $item.birth){throw}}}}}}"
    helper=path.with_suffix('.ps1');helper.write_text(script,encoding='utf-8')
    subprocess.run(['powershell.exe','-NoProfile','-File',str(helper),str(path)],check=True,timeout=40,creationflags=0x08000000,capture_output=True)

def enough_memory():
    class Memory(ctypes.Structure):
        _fields_=[('length',ctypes.c_ulong),('load',ctypes.c_ulong)]+[(x,ctypes.c_ulonglong) for x in ('total_phys','avail_phys','total_page','avail_page','total_virtual','avail_virtual','extended')]
    m=Memory();m.length=ctypes.sizeof(m)
    if not ctypes.windll.kernel32.GlobalMemoryStatusEx(ctypes.byref(m)):return False
    return min(m.avail_phys,m.avail_page)>=768*1024*1024

def recover(identifier):
    d=diagnose(identifier)
    if not d['can_recover']:return {'message':d['reason'],'diagnosis':d}
    if not enough_memory():raise ValueError('当前可用内存仍不足，先等待汇总释放资源；没有重启线路')
    item=ctl.get_lane(identifier);r=HERE/item['id'];base=ROOT/'health'/item['id'];history=read(base/'attempts.json',[])
    now=time.time();history=[v for v in history if now-v<1800]
    if len(history)>=2:raise ValueError('本路30分钟内已恢复两次，请先查看诊断，避免反复重启')
    root=base/(str(int(now))+'_'+uuid.uuid4().hex[:8]);root.mkdir(parents=True)
    before=read(r/'process.json');progress=read(r/'progress.json');pid=before.get('pid')
    plan=tree(process_inventory(),pid,item['id']) if ctl.alive(pid) else []
    if plan and abs((int(plan[0]['birth'])-621355968000000000)/10000000-float(before.get('started') or 0))>120:
        raise ValueError('本路状态已变化，请稍后重新检查。')
    atomic(root/'before.json',{'process':before,'progress':progress,'pacing':read(r/'author_pacing.json'),'diagnosis':d})
    atomic(base/'attempts.json',history+[now])
    def record(stage,**extra):
        atomic(base/'latest.json',{'at':time.time(),'stage':stage,'old_pid':pid,'evidence':str(root),**extra})
    record('stopping_failed_controller')
    ctl.set_desired(item['id'],'stopped');atomic(r/'STOP',{'owner':'lane_health','at':now})
    try:
        deadline=time.monotonic()+12
        while ctl.alive(pid) and time.monotonic()<deadline:time.sleep(1)
        if ctl.alive(pid):
            current=read(r/'progress.json')
            if float(current.get('at') or 0)>float(progress.get('at') or 0):
                record('progress_resumed');return {'message':'本路已自行恢复进度，取消强制恢复。'}
            fresh=tree(process_inventory(),pid,item['id'])
            if fresh[0]!=plan[0]:raise ValueError('本路状态已变化，请稍后重新检查。')
            stop_verified_tree([fresh[0]]+list(reversed(fresh[1:])),root/'process_tree.json')
        deadline=time.monotonic()+8
        while ctl.alive(pid) and time.monotonic()<deadline:time.sleep(.5)
        if ctl.alive(pid):raise ValueError('本路仍在退出中，请稍后重试。')
    except Exception:
        record('recovery_error');raise
    finally:
        # Only remove the marker created by this operation; preserve any other pause.
        mark=read(r/'STOP') if (r/'STOP').exists() and (r/'STOP').stat().st_size else {}
        if mark.get('owner')=='lane_health' and mark.get('at')==now:(r/'STOP').unlink()
        ctl.set_desired(item['id'],'running')
    ctl.launch_lane(ctl.get_lane(item['id']));record('awaiting_effective_save')
    return {'message':'本路已重新启动，账号和进度已保留。'}

def reconcile(identifier,last,process):
    path=ROOT/'health'/identifier/'latest.json';v=read(path)
    if v.get('stage')=='awaiting_effective_save' and max(last.values(),default=0)>v['at']:
        v.update(stage='verified_saved',verified_at=time.time(),new_pid=process.get('pid'),last_saved_at=max(last.values()));atomic(path,v)
    return v
