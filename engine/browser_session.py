"""Own the existing task's ordinary visible Edge session; no credential extraction."""
import asyncio
import importlib
import json
import os
import sys
import time
from pathlib import Path

from local_config import HERE, CODE
LEGACY = HERE
SOURCE = CODE
SIDEBAR='--second-lane' in sys.argv
THIRD='--third-lane' in sys.argv
if SIDEBAR and THIRD:raise ValueError('Choose only one browser lane')
LANE='third_runtime' if THIRD else 'sidebar_runtime' if SIDEBAR else 'browser_runtime'
if '--lane' in sys.argv:
    from local_config import lane_id
    LANE=lane_id(sys.argv[sys.argv.index('--lane')+1])
if LANE!='browser_runtime':
    os.environ['DOUYIN_VISIBLE_LANE']=LANE
    os.environ.pop('DOUYIN_FIRST_AUTHOR',None)
RUNTIME = HERE / LANE
PROFILE = RUNTIME/'browser_profile' if LANE!='browser_runtime' else RUNTIME/'browser_profile'
RUNTIME.mkdir(exist_ok=True)
# Only profiles created by this independent instance can be used.
stored_profile = __import__('local_config').read(RUNTIME/'browser_settings.json').get('browser_profile_path')
if stored_profile:
    candidate=Path(stored_profile).resolve()
    if candidate.parent!=RUNTIME.resolve() or not (candidate.name=='browser_profile' or __import__('re').fullmatch('recovery_profile_[a-f0-9]{12}',candidate.name)):
        raise ValueError('请使用本线路独立创建的浏览器资料目录')
    PROFILE=candidate
initial_settings=json.loads((RUNTIME/'browser_settings.json').read_text(encoding='utf-8')) if (RUNTIME/'browser_settings.json').exists() else {}
sys.path.insert(0, str(SOURCE))
from runner import OBSERVE, exact_id
sys.path.insert(0, str(CODE))
from browser_recovery import screenshot as diagnostic_screenshot, run_guarded, idle_checkpoint

def write(name,value):
    from local_config import atomic
    atomic(RUNTIME/name,value)

async def main():
    import msvcrt
    lock=(RUNTIME/'session.lock').open('a+b')
    try:
        lock.write(b'0');lock.flush();lock.seek(0)
        msvcrt.locking(lock.fileno(),msvcrt.LK_NBLCK,1)
        await run_session()
    finally:
        # Exceptions can retain a coroutine frame and its file handle. Explicit
        # close releases our lock before the same controller attempts recovery.
        lock.close()

async def run_session():
    from playwright.async_api import async_playwright
    write('process.json',{'pid':os.getpid(),'started':time.time(),'profile':str(PROFILE),'session_source_mtime_ns':Path(__file__).stat().st_mtime_ns})
    async with async_playwright() as p:
        settings=json.loads((RUNTIME/'browser_settings.json').read_text(encoding='utf-8')) if (RUNTIME/'browser_settings.json').exists() else {}
        from runtime_environment import find_edge
        edge=find_edge()
        if edge is None:raise ValueError('未检测到 Microsoft Edge，请安装后重试。')
        options={'executable_path':str(edge),'headless':False,'viewport':settings.get('viewport',{'width':1280,'height':900}),'args':['--restore-last-session']}
        for key in ('locale','timezone_id'):
            if settings.get(key):options[key]=settings[key]
        # Browser route credentials remain local and never enter status files.
        from local_config import ROOT as CONTROL_ROOT, read as config_read
        route=config_read(CONTROL_ROOT/'private'/f'{LANE}.json')
        if route.get('server'):options['proxy']=route
        context=await p.chromium.launch_persistent_context(str(PROFILE),**options)
        from account_identity import attach as attach_identity
        close_identity=attach_identity(context,PROFILE)
        write('loaded_settings.json',{'at':time.time(),'pid':os.getpid(),'settings':settings,'user_agent':'installed_Edge_default','proxy':'unchanged_system_route','profile_preserved':True})
        context.set_default_timeout(12000)
        pages=[x for x in context.pages if 'douyin.com' in x.url]
        page=pages[0] if pages else context.pages[0]
        from local_config import lanes
        from window_manager import manage
        lane_name=next((f"{x.get('number',1):02d}路 · {x['name']}" for x in lanes() if x['id']==LANE),'采集线路')
        window_task=asyncio.create_task(manage(context,lambda:page,RUNTIME,lane_name))
        if not pages:
            # Return only to the original unresolved account, with the same profile.
            start_url='https://www.douyin.com/'
            if (RUNTIME/'WAIT_ACCOUNT_LOGIN').exists():start_url='https://www.douyin.com/'
            await page.goto(start_url,wait_until='domcontentloaded')
        write('launch.json',{'pid':os.getpid(),'pages':[x.url for x in context.pages],'original_account':None,'state':'diagnosing_original_session'})
        last_shot=0;last_attempt=0;last_result={};retries={}
        from login_refresh import LoginRefresh
        login_refresh = LoginRefresh()
        (RUNTIME/'START').touch()
        while not (RUNTIME/'STOP').exists():
            if (RUNTIME/'WAIT_ACCOUNT_LOGIN').exists():
                previous=json.loads((RUNTIME/'progress.json').read_text(encoding='utf-8')) if (RUNTIME/'progress.json').exists() else {}
                write('progress.json',{**previous,'at':time.time(),'pid':os.getpid(),'state':'waiting_account_login','reason':'user_switching_to_backup_account','author':previous.get('author')})
                await asyncio.sleep(2)
                continue
            try:
                await idle_checkpoint(RUNTIME)
                data=await asyncio.wait_for(page.evaluate(OBSERVE),timeout=8)
                if not (RUNTIME/'PAUSE_SCHEDULER').exists():
                    data=await login_refresh.check(page,data,OBSERVE)
                write('observation.json',{'at':time.time(),'url':page.url,'pid':os.getpid(),**data})
                if time.time()-last_shot>60 or (RUNTIME/'SCREENSHOT').exists():
                    await diagnostic_screenshot(page, RUNTIME/'current.png', lambda e: write('screenshot_error.json',e))
                    last_shot=time.time()
                    (RUNTIME/'SCREENSHOT').unlink(missing_ok=True)
                state=last_result.get('state');identifier=last_result.get('author')
                access_restored=state in ('waiting_verification','waiting_login','waiting_manual_access') and not data['challenge'] and not data['login']
                ordinary_retry=state in ('needs_diagnostic','observation_blocked')
                auto_resume=(access_restored or ordinary_retry or state=='reload_requested') and time.time()-last_attempt>=5
                if (RUNTIME/'START').exists() or auto_resume:
                    (RUNTIME/'START').unlink(missing_ok=True)
                    import visible_jobs
                    importlib.reload(visible_jobs)
                    if ordinary_retry:retries[identifier]=retries.get(identifier,0)+1
                    last_attempt=time.time()
                    result=await run_guarded(visible_jobs.run(context,page,data), RUNTIME)
                    last_result=result
                    write('run_result.json',result)
            except Exception as e:
                write('error.json',{'at':time.time(),'type':type(e).__name__,'message':str(e)[:400]})
                # Resume only after another successful observation; collection rechecks gates.
                (RUNTIME/'START').touch()
                if page.is_closed():
                    if context.browser and context.browser.is_connected():
                        pages=[x for x in context.pages if not x.is_closed() and 'douyin.com' in x.url]
                        page=pages[0] if pages else await context.new_page()
                        last_result={};(RUNTIME/'START').touch()
                        write('reconnect.json',{'at':time.time(),'reason':'page_closed','session_preserved':True})
                    else:break
            await asyncio.sleep(5)
        write('stopped.json',{'at':time.time(),'pid':os.getpid()})
        window_task.cancel();await asyncio.gather(window_task,return_exceptions=True)
        await close_identity()
        await context.close()

if __name__=='__main__':
    from source_mode import require_online
    require_online()

    while not (RUNTIME/'STOP').exists():
        try:asyncio.run(main())
        except Exception as e:
            write('fatal.json',{'at':time.time(),'type':type(e).__name__,'message':str(e)[:500]})
        if (RUNTIME/'STOP').exists():break
        write('reconnect.json',{'at':time.time(),'reason':'browser_session_ended','retry_after':time.time()+10,'profile_preserved':True})
        time.sleep(10)
