"""Ordinary rendered-DOM collection with durable queue and incremental writes."""
import asyncio
import importlib
import json
import os
import re
import sqlite3
import sys
import time
from pathlib import Path
from urllib.parse import quote,unquote,urljoin,urlparse
from runner import OBSERVE,exact_id,profile_payload,parse_visible_works_count,require_profile_url
from link_imports import identity_matches,profile_target
import profile_priority
importlib.reload(profile_priority)
from profile_priority import evidence,priority
import author_pacing
importlib.reload(author_pacing)
AuthorPacing=author_pacing.AuthorPacing
PACER=None
import service_circuit
CIRCUIT=None
from browser_recovery import screenshot as diagnostic_screenshot
from local_config import HERE, CODE
R=HERE/os.environ.get('DOUYIN_VISIBLE_LANE','browser_runtime')
LOADED_MTIME=Path(__file__).stat().st_mtime_ns
SETTINGS=json.loads((R/'browser_settings.json').read_text(encoding='utf-8')) if (R/'browser_settings.json').exists() else {}
SETTINGS_MTIME=(R/'browser_settings.json').stat().st_mtime_ns if (R/'browser_settings.json').exists() else 0

def reload_due():
    return Path(__file__).stat().st_mtime_ns!=LOADED_MTIME or ((R/'browser_settings.json').stat().st_mtime_ns if (R/'browser_settings.json').exists() else 0)!=SETTINGS_MTIME

async def control_checkpoint():
    """Pause without closing Edge or discarding the current author/cursor."""
    if (R/'STOP').exists():raise RuntimeError('stop_requested')
    flag=R/'PAUSE_SCHEDULER'
    while flag.exists():
        from local_config import read
        pause=read(flag)
        if pause.get('reason') not in ('panel_author_assignment','local_manager_allocation'):break
        if (R/'STOP').exists():raise RuntimeError('stop_requested')
        if pause.get('until',0)<time.time():
            from local_config import ROOT
            request=str(pause.get('request',''))
            pending=bool(re.fullmatch('[a-f0-9]{32}',request)) and read(ROOT/'author_plans'/(request+'.json')).get('state')=='prepared'
            if not pending:break
        atomic(R/'scheduler_paused.json',{'at':time.time(),'pid':os.getpid(),'request':pause.get('request'),'checkpoint':'between_requests'})
        await asyncio.sleep(.2)
    while (R/'CONTROL_PAUSE').exists():
        if (R/'STOP').exists():raise RuntimeError('stop_requested')
        atomic(R/'control_ack.json',{'at':time.time(),'pid':os.getpid(),'paused':True})
        old=json.loads((R/'progress.json').read_text(encoding='utf-8')) if (R/'progress.json').exists() else {}
        atomic(R/'progress.json',{**old,'at':time.time(),'pid':os.getpid(),'state':'user_paused','reason':'local_manager'})
        await asyncio.sleep(1)
LEGACY=HERE
if str(CODE) not in sys.path:sys.path.append(str(CODE))
import creator_profile_data
importlib.reload(creator_profile_data)
PILOT=HERE
SEARCH=r'''() => {
 const visible=e=>e.getBoundingClientRect().width>0&&e.getBoundingClientRect().height>0&&getComputedStyle(e).visibility!=='hidden';
 const result=[];
 for(const e of document.querySelectorAll('body *')) {
   if(!visible(e))continue;
   const t=(e.textContent||'').trim();
   const m=t.match(/^抖音号\s*[:：]\s*([A-Za-z0-9_.-]+)$/);
   if(!m)continue;
   let n=e;
   for(let i=0;n&&i<7;i++,n=n.parentElement){
     const urls=[...new Set([...(n.matches('a[href]')?[n]:[]),...n.querySelectorAll('a[href]')].map(a=>a.href).filter(x=>/^\/user\/|^https:\/\/www\.douyin\.com\/user\//.test(x||'')))];
     if(urls.length===1){result.push({id:m[1],href:urls[0],id_text:t,card_text:n.innerText});break;}
     if(urls.length>1)break;
   }
 }
 return result;
}'''
def atomic(path,data):
    from local_config import atomic as durable_atomic
    durable_atomic(path,data)
def timestamp():
    from datetime import datetime,timezone
    return datetime.now(timezone.utc).isoformat()
def select_exact_result(candidates,identifier):
    matched={urljoin('https://www.douyin.com',c['href']):c for c in candidates if c['id']==identifier}
    if len(matched)!=1:raise ValueError('exact_search_field_missing_or_ambiguous')
    url,candidate=next(iter(matched.items()));require_profile_url(url);return url,candidate
class Gate(Exception):pass
class ReloadRequested(Exception):pass
def verified_resume_url(job):
    if job.get('state') not in ('pending','collecting','retry'):return None
    try:
        payload=json.loads(job.get('profile_json') or '{}')
        url=job.get('url')
        if not identity_matches(job['id'],payload.get('fields',{}).get('official_douyin_id_display'),url) or payload.get('profile_url')!=url:return None
        require_profile_url(url)
        return url
    except (ValueError,TypeError,KeyError):return None
def current_profile_matches(job,data,url):
    if not identity_matches(job['id'],exact_id(data.get('meta','')),url):return False
    try:require_profile_url(url)
    except (ValueError,TypeError):return False
    verified=verified_resume_url(job)
    return bool(verified and urlparse(verified).path==urlparse(url).path) or (R/'search'/f"{job['id']}.json").exists()

class Store:
    def __init__(self,path):
        self.db=sqlite3.connect(path);self.db.row_factory=sqlite3.Row
        self.db.execute('PRAGMA journal_mode=WAL')
        self.db.executescript('''
        CREATE TABLE IF NOT EXISTS authors(id TEXT PRIMARY KEY,rank INTEGER,nickname TEXT,state TEXT DEFAULT 'pending',url TEXT,declared TEXT,profile_json TEXT,end_at TEXT,error TEXT,updated REAL);
        CREATE TABLE IF NOT EXISTS works(id TEXT PRIMARY KEY,kind TEXT,raw TEXT);
        CREATE TABLE IF NOT EXISTS members(author TEXT,work TEXT,PRIMARY KEY(author,work));
        CREATE TABLE IF NOT EXISTS events(at REAL,author TEXT,kind TEXT,amount INTEGER,note TEXT);
        CREATE TABLE IF NOT EXISTS retry_attempts(author TEXT PRIMARY KEY,attempts INTEGER);
        CREATE TABLE IF NOT EXISTS works_retries(author TEXT PRIMARY KEY,retry_after REAL,reason TEXT);
        CREATE TABLE IF NOT EXISTS profile_review_attempts(author TEXT PRIMARY KEY,at REAL);
        CREATE TABLE IF NOT EXISTS scheduler_policy(key TEXT PRIMARY KEY,value INTEGER,author TEXT,updated REAL);
        ''')
        if not self.db.execute("SELECT 1 FROM scheduler_policy WHERE key='works_service_unavailable'").fetchone():
            recent=self.db.execute("SELECT kind,author,at FROM events WHERE kind IN ('works_deferred','saved','actual_end') ORDER BY at DESC LIMIT 1").fetchone()
            with self.db:self.db.execute('INSERT OR IGNORE INTO scheduler_policy VALUES(?,?,?,?)',('works_service_unavailable',int(bool(recent and recent['kind']=='works_deferred')),recent['author'] if recent else None,recent['at'] if recent else time.time()))
    def seed(self,rows):
        with self.db:self.db.executemany('INSERT OR IGNORE INTO authors(id,rank,nickname,updated) VALUES(?,?,?,?)',[(x['douyin_id'],x['source_rank'],x['nickname'],time.time()) for x in rows])
    def mark(self,identifier,state,error=None):
        with self.db:self.db.execute('UPDATE authors SET state=?,error=?,updated=? WHERE id=?',(state,error,time.time(),identifier))
    def save_profile(self,identifier,payload,declared):
        if not identity_matches(identifier,payload['fields']['official_douyin_id_display'],payload['profile_url']):raise ValueError('profile_identity_mismatch')
        with self.db:
            old=self.db.execute('SELECT profile_json FROM authors WHERE id=?',(identifier,)).fetchone()
            self.db.execute('UPDATE authors SET profile_json=?,url=?,declared=coalesce(?,declared),updated=? WHERE id=?',(json.dumps(payload,ensure_ascii=False),payload['profile_url'],str(declared) if declared is not None else None,time.time(),identifier))
            self.db.execute('INSERT INTO events VALUES(?,?,?,?,?)',(time.time(),identifier,'profile_saved',int(not old[0]),'public_profile_observation_saved'))
    def defer_works(self,identifier,delay=None):
        if delay is None:delay=max(30,float(SETTINGS.get('works_retry_seconds',600)))
        retry_after=time.time()+delay
        with self.db:
            self.db.execute("UPDATE authors SET state='works_pending_service',error='profile_saved_works_service_error',updated=? WHERE id=?",(time.time(),identifier))
            self.db.execute('INSERT OR REPLACE INTO works_retries VALUES(?,?,?)',(identifier,retry_after,'site_service_error'))
            self.db.execute('INSERT INTO events VALUES(?,?,?,?,?)',(time.time(),identifier,'works_deferred',1,'profile retained; works retry scheduled'))
            self.db.execute('INSERT OR REPLACE INTO scheduler_policy VALUES(?,?,?,?)',('works_service_unavailable',1,identifier,time.time()))
        return retry_after
    def works_available(self,identifier):
        with self.db:self.db.execute('INSERT OR REPLACE INTO scheduler_policy VALUES(?,?,?,?)',('works_service_unavailable',0,identifier,time.time()))
    def private_profile(self,identifier):
        with self.db:
            self.db.execute("UPDATE authors SET state=CASE WHEN state='complete' THEN state ELSE 'private_profile' END,error='private_account_public_header_saved_works_not_visible',updated=? WHERE id=?",(time.time(),identifier))
            self.db.execute('DELETE FROM works_retries WHERE author=?',(identifier,))
            self.db.execute('INSERT INTO events VALUES(?,?,?,?,?)',(time.time(),identifier,'private_profile',1,'visible public header retained; works restricted'))
    def next_job(self,current=None,at=None,profile_evidence=None,order_mode=None,service_unread_first=None):
        rows=self.db.execute("""SELECT a.* FROM authors a LEFT JOIN works_retries r ON a.id=r.author
          WHERE a.state IN ('pending','collecting','retry') OR (a.state='works_pending_service' AND r.retry_after<=?)
          ORDER BY a.rank""",(time.time() if at is None else at,)).fetchall()
        observed,verified=profile_evidence if profile_evidence is not None else (set(),set())
        if profile_evidence is not None:
            # A finished works directory may still need its public profile checked.
            # Do not repeatedly refetch ambiguous fields throughout the same day.
            rows+= [a for a in self.db.execute("SELECT a.* FROM authors a LEFT JOIN profile_review_attempts p ON a.id=p.author WHERE a.state='complete' AND (p.at IS NULL OR p.at<?)",((time.time() if at is None else at)-86400,)) if a['id'] not in verified and not __import__('link_imports').keyword_target(a['id'])]
        from link_imports import mode_matches
        from app_policy import policy
        rows=[r for r in rows if mode_matches(r['id'],policy()['input_mode'])]
        if not rows:return None
        mode=order_mode or SETTINGS.get('author_order','profile_priority')
        use_exception=SETTINGS.get('service_unread_first',False) if service_unread_first is None else service_unread_first
        service_blocked=bool(self.db.execute("SELECT value FROM scheduler_policy WHERE key='works_service_unavailable'").fetchone()[0])
        if profile_evidence is not None:
            observed=set(observed)|{a['id'] for a in rows if a['profile_json'] is not None}
        unread_first=bool(use_exception and service_blocked and profile_evidence is not None and mode=='source_rank_asc')
        # The user confirmed that original source rank is followers descending.
        # Preserve unfinished work, then original rank, including unread authors.
        # Eligibility and retry deadlines remain unchanged.
        row=min(rows,key=lambda a:(0 if a['state'] in ('collecting','retry') else 1,
            *((int(a['id'] in observed),) if unread_first else ()),
            *((a['rank'],) if mode=='source_rank_asc' else ()),
            priority(a['id'],observed,verified),0 if a['state']=='works_pending_service' else 1,a['rank']))
        result=dict(row);result['profile_priority']=priority(row['id'],observed,verified);result['profile_only']=row['state']=='complete'
        result['author_order']=mode
        result['service_unread_first_active']=unread_first
        return result
    def save(self,identifier,data,url):
        from content_sources import source_schema
        source_schema(self.db)
        from link_imports import keyword_target
        if keyword_target(identifier):
            from keyword_search import valid_page
            if not valid_page(identifier,url):raise ValueError('search_identity_mismatch')
        else:
            require_profile_url(url)
            if not identity_matches(identifier,exact_id(data['meta']),url):raise ValueError('history_identity_mismatch')
        added=0
        with self.db:
            for x in data['links']:
                u=urljoin('https://www.douyin.com',x['url']);parsed=urlparse(u);m=re.fullmatch(r'/(video|note)/(\d+)/?',parsed.path)
                if not m or parsed.hostname!='www.douyin.com':raise ValueError('invalid_work_url')
                item={**x,'url':u};self.db.execute('INSERT OR IGNORE INTO works VALUES(?,?,?)',(m[2],m[1],json.dumps(item,ensure_ascii=False)))
                self.db.execute('INSERT OR IGNORE INTO members VALUES(?,?)',(identifier,m[2]))
                added+=self.db.execute('INSERT OR IGNORE INTO member_sources VALUES(?,?,?)',(identifier,m[2],getattr(self,'source','works'))).rowcount
            if added:self.db.execute('INSERT INTO events VALUES(?,?,?,?,?)',(time.time(),identifier,'saved',added,'source:'+getattr(self,'source','works')))
            self.db.execute('UPDATE authors SET updated=?,declared=? WHERE id=?',(time.time(),str(data.get('declared')),identifier))
        return added
    def complete(self,identifier,data,url):
        require_profile_url(url)
        if not identity_matches(identifier,exact_id(data['meta']),url):raise ValueError('end_identity_mismatch')
        if not data['end'] and not(data.get('empty') and data.get('declared')=='0' and not data['links']):raise ValueError('missing_actual_end')
        with self.db:
            self.db.execute('UPDATE authors SET state=?,end_at=?,updated=? WHERE id=?',('complete',timestamp(),time.time(),identifier))
            self.db.execute('DELETE FROM works_retries WHERE author=?',(identifier,))
            self.db.execute('INSERT INTO events VALUES(?,?,?,?,?)',(time.time(),identifier,'actual_end',1,None))
    def snapshot(self,identifier):
        row=dict(self.db.execute('SELECT * FROM authors WHERE id=?',(identifier,)).fetchone())
        from content_sources import source_schema
        source_schema(self.db)
        sources={}
        for item in self.db.execute('SELECT work,source FROM member_sources WHERE author=?',(identifier,)):sources.setdefault(item[0],[]).append(item[1])
        items=[(x['kind'],{**json.loads(x['raw']),'collection_sources':sources.get(x['id'],['works'])}) for x in self.db.execute('SELECT w.id,w.kind,w.raw FROM works w JOIN members m ON w.id=m.work WHERE m.author=?',(identifier,))]
        return {'douyin_id':identifier,'nickname':row['nickname'],'profile_url':row['url'],'declared_works':int(row['declared']) if str(row['declared']).isdigit() else row['declared'],'collected_at':timestamp(),'list_end_reached':row['state']=='complete','latest_scan_end_reached':row['state']=='complete','date_range_complete':row['state']=='range_complete','capture_source':'independent_visible_dom_program','videos':[x for k,x in items if k=='video'],'notes':[x for k,x in items if k=='note']}
    def summary(self):
        return {'authors':dict(self.db.execute('SELECT state,count(*) FROM authors GROUP BY state').fetchall()),'works':dict(self.db.execute('SELECT kind,count(*) FROM works GROUP BY kind').fetchall()),'memberships':self.db.execute('SELECT count(*) FROM members').fetchone()[0],'profiles_saved':self.db.execute('SELECT count(*) FROM authors WHERE profile_json IS NOT NULL').fetchone()[0],'last_profile_saved':self.db.execute("SELECT max(at) FROM events WHERE kind='profile_saved'").fetchone()[0],'new_profiles_30m':self.db.execute("SELECT coalesce(sum(amount),0) FROM events WHERE kind='profile_saved' AND at>?",(time.time()-1800,)).fetchone()[0]}
async def observe(page):
    await control_checkpoint()
    try:d=await asyncio.wait_for(page.evaluate(OBSERVE),timeout=10)
    except Exception as e:
        if 'Execution context was destroyed' not in str(e):raise
        await page.wait_for_load_state('domcontentloaded',timeout=10000)
        d=await asyncio.wait_for(page.evaluate(OBSERVE),timeout=10)
    if d['challenge']:raise Gate('waiting_verification')
    if d['login']:raise Gate('waiting_login')
    from local_config import read
    response=read(R/'works_response.json')
    if response.get('page_url')==page.url and time.time()-response.get('clock',0)<120:
        d['works_service_error']=response.get('http_status',200)>=500 or response.get('http_status')==200 and response.get('response_bytes')==0
    return d
async def periodic_break(identifier):
    started=time.monotonic()
    while PACER is not None and PACER.periodic_remaining()>0:
        await control_checkpoint()
        report_page_state('author_cooldown',identifier,resume_at=PACER.state['periodic_until'],
            pause_reason='every_12_minutes',authors_processed=PACER.state['authors_processed'],
            remaining_seconds=round(PACER.periodic_remaining(),1),next_periodic_at=PACER.state['next_periodic_at'])
        if (R/'STOP').exists():raise RuntimeError('stop_requested')
        if reload_due():raise ReloadRequested()
        await asyncio.sleep(min(1,PACER.periodic_remaining()))
    return time.monotonic()-started
async def settled(page,identifier,seconds=25):
    deadline=time.monotonic()+seconds
    while True:
        d=await observe(page)
        stats=all(re.search(re.escape(label)+r'\s*\n\s*[0-9][0-9,.]*[万亿]?(?:\n|$)',d['raw']) for label in ('关注','粉丝','获赞'))
        if identity_matches(identifier,exact_id(d['meta']),page.url,bind=True) and stats and (d['declared'] is not None or site_error(d) or private_profile(d)):return d
        if time.monotonic()>=deadline:raise TimeoutError('profile_not_ready')
        await asyncio.sleep(.4)
def report_page_state(state,identifier,**extra):
    try:previous=json.loads((R/'progress.json').read_text(encoding='utf-8'))
    except (OSError,ValueError):previous={}
    if previous.get('author')!=identifier:
        for key in ('loaded','declared','scrolls','works_scan_author','works_scan_at','works_scan_added','current_author_stored','rereading_saved_works','profile_saved_at','query','source'):
            previous.pop(key,None)
    if previous.get('author')!=identifier or previous.get('state')!=state:
        for key in ('reason','pause_reason','resume_at','remaining_seconds','retry_after'):
            previous.pop(key,None)
    atomic(R/'progress.json',{**previous,'at':time.time(),'pid':os.getpid(),'state':state,'author':identifier,**extra})
def site_error(d):
    text=d.get('body','')
    return bool(d.get('works_service_error')) or bool(re.search(r'\b(?:502|503|504)\b.{0,30}(?:Gateway|Unavailable)|Bad Gateway|Gateway Time-out|服务异常|服务器繁忙',text,re.I))
def private_profile(d):
    lines={x.strip() for x in d.get('body','').splitlines() if x.strip()}
    return '私密账号' in lines and '发起关注请求，通过后即可查看该账号内容' in lines and not d.get('links')
async def recover_site(page,identifier):
    if CIRCUIT is not None:CIRCUIT.note_error(identifier)
    current=await observe(page)
    atomic(R/'site_recovery.json',{'at':timestamp(),'author':identifier,'url':page.url,'body':current.get('body','')[:3000]})
    await diagnostic_screenshot(page, path=str(R/'site_recovery.png'))
    delay=max(30,float(SETTINGS.get('site_retry_seconds',600)))
    report_page_state('waiting_site_recovery',identifier,reason='site_service_error',retry_after=time.time()+delay)
    # Same browser and same page. A server error is not an identity mismatch.
    # Retain this author during the configured ten-minute recovery interval.
    until=time.monotonic()+delay
    next_check=time.monotonic()+5
    while time.monotonic()<until:
        await control_checkpoint()
        if (R/'STOP').exists():raise RuntimeError('stop_requested')
        if reload_due():raise ReloadRequested()
        if time.monotonic()>=next_check:
            current=await observe(page);next_check=time.monotonic()+5
            if current.get('body','').strip() and not site_error(current):
                atomic(R/'site_recovered.json',{'at':timestamp(),'author':identifier,'url':page.url,'method':'page_restored_without_extra_reload'})
                return
        await asyncio.sleep(.5)
    current=await observe(page)
    if current.get('body','').strip() and not site_error(current):return
    await periodic_break(identifier)
    await page.reload(wait_until='domcontentloaded')
async def search(page,identifier,reuse=False,nickname=None):
    from roster_navigation import queries as lookup_queries,select as select_candidate,verify_result
    queries=lookup_queries(identifier,nickname)
    found=None
    while not found:
        service_unresolved=False
        for index,(query,lookup_kind) in enumerate(queries):
            await periodic_break(identifier)
            report_page_state('searching',identifier,query=query)
            if index>0 or not reuse:
                await observe(page)
                await page.goto('https://www.douyin.com/search/'+quote(query,safe='')+'?type=user',wait_until='domcontentloaded')
            reuse=False
            deadline=time.monotonic()+15
            while True:
                current=await observe(page);candidates=await page.evaluate(SEARCH)
                correct_page=unquote(urlparse(page.url).path)=='/search/'+query
                atomic(R/'search'/f'{identifier}.json',{'at':timestamp(),'url':page.url,'query':query,'search_method':'id' if index==0 else 'nickname_fallback','correct_search_page':correct_page,'candidates':candidates,'visible_text':current.get('body','')[:8000]})
                if site_error(current):
                    await recover_site(page,identifier)
                    if site_error(await observe(page)):
                        service_unresolved=True
                        break  # Try this same author's roster nickname after the configured wait.
                    deadline=time.monotonic()+15;continue
                if not correct_page:
                    if time.monotonic()>=deadline:raise TimeoutError('search_navigation_not_ready')
                    await asyncio.sleep(.4);continue
                try:found=select_candidate(candidates,identifier,query,lookup_kind)
                except ValueError:
                    if time.monotonic()>=deadline:break
                    await asyncio.sleep(.4);continue
                break
            if found:break
        if not found and not service_unresolved:break
        # A failed search service cannot prove an identity mismatch. Keep this
        # author and repeat the ID/nickname cycle with the configured recovery wait.
    if not found:raise ValueError('exact_search_field_missing_or_ambiguous')
    url,evidence=found
    await observe(page);await page.goto(url,wait_until='domcontentloaded')
    return await verify_result(page,identifier,url,evidence,query,lookup_kind)
async def release_access_wait(page,store,job):
    # Access restoration is not identity confirmation. A cleared search may
    # contain no exact match; normal collect/search must try ID then nickname,
    # apply bounded identity review, and retain service-error/gate handling.
    await observe(page)
    store.mark(job['id'],'retry','manual_access_cleared_identity_recheck_pending')
    return job['id']

async def collect(page,store,job,reuse=False):
    identifier=job['id']
    from link_imports import keyword_target
    if keyword_target(identifier):
        from keyword_search import collect as collect_keyword
        return await collect_keyword(page,store,job)
    from app_policy import policy
    store.source=policy()['video_source']
    if not job.get('profile_only'):store.mark(identifier,'collecting')
    current=await observe(page)
    if current_profile_matches(job,current,page.url):
        require_profile_url(page.url);d=await settled(page,identifier)
    elif verified_resume_url(job):
        # Resume a previously verified unfinished author without repeating search.
        # settled() rechecks the current visible ID and observe() retains all gates.
        await page.goto(verified_resume_url(job),wait_until='domcontentloaded')
        fresh=await observe(page)
        while site_error(fresh) and not identity_matches(identifier,exact_id(fresh.get('meta','')),page.url):
            await recover_site(page,identifier);fresh=await observe(page)
        d=await settled(page,identifier)
    else:
        from roster_navigation import open_with_fallback
        d=await open_with_fallback(page,identifier,job.get('nickname'),reuse)
    payload=None
    if payload is None:
        more=page.get_by_text('更多',exact=True)
        if await more.count()==1 and await more.is_visible():
            await observe(page);await more.click();d=await settled(page,identifier)
        payload=profile_payload(d,identifier,page.url,timestamp())
        if private_profile(d):
            payload.update(profile_visibility='private',works_access='not_public',access_evidence='私密账号；发起关注请求，通过后即可查看该账号内容',capture_scope='publicly_visible_header_only')
        shot=R/'screenshots'/f'{identifier}_profile.png';shot.parent.mkdir(exist_ok=True)
        if await diagnostic_screenshot(page, path=str(shot)):
            payload['screenshot_path']=str(shot)
        else:
            payload['screenshot_capture_status']='failed_current_attempt'
        # Keep missing text pending. Never infer gender from a platform icon.
    if private_profile(d) or payload.get('profile_visibility')=='private':
        payload['access_evidence']='私密账号；发起关注请求，通过后即可查看该账号内容' if private_profile(d) else 'official_guest_profile_api: user.secret=1'
    store.save_profile(identifier,payload,d['declared']);atomic(R/'profiles'/f'{identifier}.json',payload)
    report_page_state('profile_saved',identifier,profile_saved_at=timestamp(),**store.summary())
    if private_profile(d) or payload.get('profile_visibility')=='private':
        store.private_profile(identifier)
        atomic(R/'directories'/f'profile_{identifier}.json',{**store.snapshot(identifier),'latest_scan_end_reached':False,'works_state':'private_profile','profile_visibility':'private','declared_works_current':None,'works_access':'not_public','access_evidence':payload['access_evidence']})
        report_page_state('private_profile',identifier,reason='private_account_public_header_saved_works_not_visible',**store.summary())
        return
    from app_policy import policy
    if not policy()['directory']:
        store.mark(identifier,'profile_complete');return
    if job.get('profile_only'):return
    if store.source!='works':
        from content_sources import collect_list
        return await collect_list(page,store,job,store.source)
    from content_sources import activate,selected as source_selected
    # Restored browser tabs can still show likes or favorites from a prior task.
    # Explicitly enter works before applying its newest-first date boundary.
    await activate(page,'works',identifier,R)
    last_save=0;last_progress=time.monotonic();previous=None;scrolls=0;last_scroll=0;availability_recorded=False
    while not (R/'STOP').exists():
        await control_checkpoint()
        if reload_due():raise ReloadRequested()
        last_progress+=await periodic_break(identifier)
        d=await settled(page,identifier)
        if not await source_selected(page,'作品'):raise ValueError('页面视频来源发生变化，已停止采集')
        from video_range import select_links,resolve_date,DateUnavailable
        for item in d['links']:
            match=re.search(r'/(?:video|note)/(\d+)',item['url'])
            cached=getattr(page,'_video_date_evidence',{}).get(match[1] if match else '',{})
            if cached:
                if cached.get('pinned') is True or item.get('pinned') is not True:item['pinned']=cached.get('pinned')
                if cached.get('create_time'):item['create_time']=cached['create_time']
        async def date_for(item):
            await control_checkpoint()
            if reload_due():raise ReloadRequested()
            return await resolve_date(page,item)
        from content_sources import saved_ids
        p=policy();saved=saved_ids(store,identifier,'works',p)
        remaining=max(0,p['video_limit']-len(saved)) if p['video_limit'] else None
        links=[x for x in d['links'] if re.search(r'/(?:video|note)/(\d+)',x['url'])[1] not in saved] if remaining is not None else d['links']
        try:
            selected,boundary=await select_links(links,date_for,max_items=remaining)
        except DateUnavailable as error:
            store.mark(identifier,'collection_review',str(error));report_page_state('needs_diagnostic',identifier,reason=str(error));return
        added=store.save(identifier,{**d,'links':selected},page.url)
        if remaining is not None and len(selected)>=remaining:
            store.mark(identifier,'limit_complete');atomic(R/'directories'/f'profile_{identifier}.json',store.snapshot(identifier))
            report_page_state('limit_complete',identifier,**store.summary());return
        stored_count=store.db.execute('SELECT count(*) FROM members WHERE author=?',(identifier,)).fetchone()[0]
        scan={'works_scan_author':identifier,'works_scan_at':time.time(),'works_scan_added':added,
              'current_author_stored':stored_count,
              'rereading_saved_works':bool(selected and not added and len(d['links'])<stored_count)}
        if not availability_recorded and not site_error(d) and (d['links'] or d['end'] or (d.get('empty') and d['declared']=='0')):
            store.works_available(identifier);availability_recorded=True
            if CIRCUIT is not None:CIRCUIT.success(identifier)
        if boundary:
            atomic(R/'range_checkpoints'/(identifier+'.json'),{'at':timestamp(),'boundary':boundary,'range_complete':True})
            atomic(R/'directories'/f'profile_{identifier}.json',{**store.snapshot(identifier),'date_range_complete':True,'list_end_reached':False,'latest_scan_end_reached':False,'date_boundary':boundary})
            store.mark(identifier,'range_complete')
            report_page_state('range_complete',identifier,reason='已遇到早于起始日期的非置顶视频，转到下一位博主',**store.summary());return
        if site_error(d):
            retry_after=store.defer_works(identifier)
            if CIRCUIT is not None:CIRCUIT.failure(identifier)
            atomic(R/'directories'/f'profile_{identifier}.json',{**store.snapshot(identifier),'works_state':'works_pending_service','works_retry_after':retry_after})
            atomic(R/'works_pending'/f'{identifier}.json',{'at':timestamp(),'author':identifier,'url':page.url,'profile_saved':True,'retry_after':retry_after,'reason':'site_service_error','body':d.get('body','')[:3000]})
            report_page_state('profile_saved_works_pending',identifier,reason='profile_saved_works_service_error',retry_after=retry_after,next_author_delay_seconds=max(1,float(SETTINGS.get('between_authors_seconds',30))),**store.summary())
            return 'works_pending_service'
        if not availability_recorded and (d['links'] or d['end'] or (d.get('empty') and d['declared']=='0')):
            store.works_available(identifier);availability_recorded=True
            if CIRCUIT is not None:CIRCUIT.success(identifier)
        current=(len(d['links']),d['links'][-1]['url'] if d['links'] else None)
        if current!=previous:last_progress=time.monotonic();previous=current
        if d['end'] or (d.get('empty') and d['declared']=='0' and not d['links']):
            store.complete(identifier,d,page.url);atomic(R/'directories'/f'profile_{identifier}.json',store.snapshot(identifier))
            await diagnostic_screenshot(page, path=str(R/'screenshots'/f'{identifier}_end.png'));return
        if time.time()-last_save>=10:
            atomic(R/'directories'/f'profile_{identifier}.json',store.snapshot(identifier));last_save=time.time()
        count=parse_visible_works_count(d['declared'])
        if count is None:raise ValueError('missing_current_works_count')
        # All author sizes now follow the same visible-page crawl until a real end.
        if time.monotonic()-last_progress>45:raise TimeoutError('no_visible_progress_45s')
        if not d['links']:await asyncio.sleep(.5);continue
        interval=max(1,float(SETTINGS.get('minimum_scroll_seconds',5)))
        if last_scroll and time.monotonic()-last_scroll<interval:
            await asyncio.sleep(interval-(time.monotonic()-last_scroll))
        href=d['links'][-1]['url'];link=page.locator('a[href='+json.dumps(href)+']').last
        await link.scroll_into_view_if_needed();check=await observe(page)
        if not identity_matches(identifier,exact_id(check['meta']),page.url):raise ValueError('identity_changed_before_scroll')
        box=await link.bounding_box()
        if box:
            await asyncio.wait_for(page.mouse.move(box['x']+box['width']/2,box['y']+min(80,box['height']/2)), 10);await asyncio.wait_for(page.mouse.wheel(0,1200), 10)
        scrolls+=1;last_scroll=time.monotonic()
        atomic(R/'progress.json',{'at':time.time(),'pid':os.getpid(),'state':'collecting','author':identifier,'loaded':len(d['links']),'declared':d['declared'],'scrolls':scrolls,'minimum_scroll_seconds':interval,**scan,**store.summary()})
        until=time.monotonic()+2
        while time.monotonic()<until:
            fresh=await observe(page)
            if fresh['end'] or len(fresh['links'])!=current[0]:break
            await asyncio.sleep(.2)
async def run(context,page,data):
    from app_policy import policy
    global PACER,CIRCUIT
    CIRCUIT=service_circuit.ServiceCircuit(R/'service_circuit.json')
    await control_checkpoint()
    atomic(R/'loaded_code.json',{'at':timestamp(),'pid':os.getpid(),'source_mtime_ns':LOADED_MTIME,'runtime_settings':SETTINGS,'pacing_version':3,'pacing_source_mtime_ns':Path(author_pacing.__file__).stat().st_mtime_ns})
    while (R/'PAUSE_SCHEDULER').exists():
        pause=json.loads((R/'PAUSE_SCHEDULER').read_text(encoding='utf-8-sig'))
        if pause.get('until') and time.time()>=pause['until']:
            (R/'PAUSE_SCHEDULER').unlink(missing_ok=True);break
        report_page_state('user_paused',None,resume_at=pause.get('until'))
        await asyncio.sleep(1)
    previous=getattr(page,'_takeover_response_handler',None)
    if previous:page.remove_listener('response',previous)
    async def on_response(response):
        if response.request.resource_type=='document' and response.frame==page.main_frame:
            h=response.headers
            atomic(R/'document_response.json',{'at':timestamp(),'url':response.url,'status':response.status,'headers':{k:h[k] for k in ('server','content-type','cache-control','age','via') if k in h}})
        endpoint=urlparse(response.url).path
        if response.request.resource_type in ('xhr','fetch') and any(endpoint.rstrip('/').endswith(suffix) for suffix in ('/aweme/post','/aweme/favorite','/aweme/listcollection')) and urlparse(response.url).hostname in ('www.douyin.com','douyin.com'):
            result={'at':timestamp(),'clock':time.time(),'page_url':page.url,'endpoint':endpoint,'http_status':response.status}
            try:
                body=await response.body();result['response_bytes']=len(body)
                if body:
                    payload=json.loads(body)
                    if isinstance(payload,dict):
                        result.update(status_code=payload.get('status_code'),works_returned=len(payload.get('aweme_list') or []),has_more=payload.get('has_more'))
                        if payload.get('status_code')==0:
                            cache=getattr(page,'_video_date_evidence',{})
                            for item in payload.get('aweme_list') or []:
                                vid=str(item.get('aweme_id',''));stamp=item.get('create_time')
                                from app_policy import policy as current_policy
                                if current_policy()['video_files']:
                                    from video_downloads import remember_media
                                    remember_media(item)
                                if vid.isdigit() and type(stamp) in (int,float) and stamp>0:
                                    cache[vid]={'video_id':vid,'create_time':stamp,'pinned':item.get('is_top') in (True,1,'1'),'source':'official_browser_post_response','observed_at':timestamp()}
                            page._video_date_evidence=cache
            except Exception as error:result['diagnostic_error']=type(error).__name__
            atomic(R/'works_response.json',result)
    page.on('response',on_response);page._takeover_response_handler=on_response
    account_test=R/'ACCOUNT_TEST.json'
    if account_test.exists():
        command=json.loads(account_test.read_text(encoding='utf-8'));account_test.unlink()
        require_profile_url(command['url'])
        await observe(page)
        await page.goto(command['url'],wait_until='domcontentloaded')
        data=await settled(page,command['author'])
        await asyncio.sleep(5)
        data=await observe(page)
        result={'state':'account_test_complete','at':timestamp(),'author':command['author'],
                'identity_confirmed':exact_id(data.get('meta',''))==command['author'],
                'visible_work_links':len(data.get('links') or []),'service_error':site_error(data)}
        result['works_usable']=result['identity_confirmed'] and result['visible_work_links']>0 and not result['service_error']
        atomic(R/'account_test_result.json',result)
        report_page_state('account_test_complete',command['author'],works_usable=result['works_usable'])
        return result
    if (R/'DIAG').exists():
        (R/'DIAG').unlink()
        tabs=await page.evaluate('''() => Array.from(document.querySelectorAll('[role="tab"],h2')).filter(e=>e.getBoundingClientRect().width>0).map(e=>({text:e.innerText,tag:e.tagName,role:e.getAttribute('role'),selected:e.getAttribute('aria-selected'),state:e.getAttribute('data-state'),className:e.className,parent:e.parentElement?.outerHTML.slice(0,1800)})).slice(0,24)''')
        atomic(R/'source_tabs_diagnostic.json',{'at':timestamp(),'url':page.url,'tabs':tabs})
        d=await page.evaluate('''() => ({header:document.querySelector('h1')?.parentElement?.parentElement?.outerHTML,more:Array.from(document.querySelectorAll('body *')).filter(e=>e.children.length===0&&e.textContent==='更多').map(e=>({tag:e.tagName,html:e.parentElement.outerHTML})),links:Array.from(document.querySelectorAll('a[href]')).filter(e=>(e.getAttribute('href')||'').includes('/user/')).slice(0,4).map(e=>({href:e.getAttribute('href'),html:e.outerHTML.slice(0,12000)})),idNodes:Array.from(document.querySelectorAll('body *')).filter(e=>(e.textContent||'').includes('抖音号')&&(e.textContent||'').length<90).slice(0,12).map(e=>({tag:e.tagName,text:e.textContent,html:e.outerHTML.slice(0,2000)}))})''')
        atomic(R/'dom_diagnostic.json',d)
        return {'state':'dom_diagnostic_complete'}
    store=Store(R/'collection.sqlite3');queue_path=R/'creator_queue.json'
    pacing=AuthorPacing(R/'author_pacing.json',SETTINGS)
    PACER=pacing
    rows=json.loads(queue_path.read_text(encoding='utf-8-sig'))
    checks=json.loads((LEGACY/'discovery_identity_checks.json').read_text(encoding='utf-8-sig'))
    blocked={x['douyin_id'] for x in checks if x.get('status')=='waiting_user_verification'}
    store.seed(rows)
    # User removed the 3000-work/year-filter requirement. Requeue retained partials.
    deferred=[x['id'] for x in store.db.execute("SELECT id FROM authors WHERE state='annual_route_pending'")]
    if deferred:
        with store.db:
            store.db.execute("UPDATE authors SET state='pending',error=NULL,updated=? WHERE state='annual_route_pending'",(time.time(),))
        atomic(R/'large_author_requeue.json',{'at':timestamp(),'authors':deferred,'reason':'user_removed_3000_year_filter_requirement','existing_works_preserved':True})
    started=time.time();initial=store.summary()
    waiting=[dict(x) for x in store.db.execute("SELECT * FROM authors WHERE state IN ('waiting_verification','waiting_login')")]
    resumed_author=None
    for job in waiting:
        try:
            resumed_author=await release_access_wait(page,store,job)
        except Exception:
            return {'state':'waiting_manual_access','author':job['id']}
        break  # Resume this original author through normal identity checks first.
    atomic(R/'trial.json',{'started':started,'initial':initial,'required_productive_seconds':1800,'state':'in_progress'})
    current_identifier=resumed_author or exact_id(data.get('meta',''))
    while not (R/'STOP').exists():
        await control_checkpoint()
        if (R/'PAUSE_SCHEDULER').exists():
            atomic(R/'scheduler_paused.json',{'at':timestamp(),'pid':os.getpid()})
            await asyncio.sleep(1);continue
        while pacing.remaining()>0:
            await control_checkpoint()
            report_page_state('author_cooldown',pacing.state.get('last_author'),resume_at=pacing.state['next_allowed_at'],pause_reason=pacing.state['reason'],authors_processed=pacing.state['authors_processed'],remaining_seconds=round(pacing.remaining(),1),**store.summary())
            if (R/'STOP').exists():return {'state':'stopped'}
            if reload_due():return {'state':'reload_requested'}
            await asyncio.sleep(min(1,pacing.remaining()))
        while policy()['directory'] and CIRCUIT.state.get('active') and (CIRCUIT.remaining()>0 or CIRCUIT.state.get('manual_required')):
            await control_checkpoint()
            if reload_due():return {'state':'reload_requested'}
            report_page_state('waiting_site_recovery',CIRCUIT.state['author'],retry_after=CIRCUIT.state['until'])
            await asyncio.sleep(1)
        job=None
        if policy()['directory'] and CIRCUIT.state.get('active'):
            probe=store.db.execute('SELECT * FROM authors WHERE id=?',(CIRCUIT.state['author'],)).fetchone()
            if probe and probe['state'] in ('works_pending_service','collecting','retry'):
                job=dict(probe);job.update(profile_priority='service_probe',profile_only=False,author_order='source_rank_asc',service_unread_first_active=False)
            else:
                report_page_state('waiting_site_recovery',CIRCUIT.state['author'])
                await asyncio.sleep(1);continue
        if job is None:job=store.next_job(current_identifier,profile_evidence=evidence())
        current_identifier=None
        if not job:
            due=store.db.execute("SELECT min(r.retry_after) FROM works_retries r JOIN authors a ON a.id=r.author WHERE a.state='works_pending_service'").fetchone()[0]
            if due is None:break
            report_page_state('waiting_works_retry',None,retry_after=due,**store.summary())
            if reload_due():return {'state':'reload_requested'}
            await asyncio.sleep(5);continue
        if reload_due():
            return {'state':'reload_requested','author':job['id']}
        identifier=job['id']
        atomic(R/'queue_priority.json',{'at':timestamp(),'author':identifier,'priority':job['profile_priority'],
            'author_order':job['author_order'],'source_rank':job['rank'],
            'service_unread_first_active':job['service_unread_first_active'],
            'order':(['active_author']+(['globally_unread_first_during_works_service_error'] if job['service_unread_first_active'] else [])+['source_rank_asc_user_confirmed_followers_desc'] if job['author_order']=='source_rank_asc' else ['unread_profile','read_but_unverified','verified_profile_works_backfill']),
            'global_evidence':True})
        if identifier in blocked:store.mark(identifier,'waiting_existing_access');continue
        if (R/'STOP').exists():break
        try:
            if job.get('profile_only'):
                with store.db:store.db.execute('INSERT OR REPLACE INTO profile_review_attempts VALUES(?,?)',(identifier,time.time()))
            reuse=urlparse(page.url).path=='/search/'+quote(identifier,safe='')
            await collect(page,store,job,reuse)
            pacing.finish(identifier)
            if reload_due():
                return {'state':'reload_requested','author':identifier}
        except ReloadRequested:
            if not job.get('profile_only'):store.mark(identifier,'retry','reload_requested_preserving_author')
            return {'state':'reload_requested','author':identifier}
        except Gate as e:
            if not job.get('profile_only'):store.mark(identifier,str(e))
            await diagnostic_screenshot(page, path=str(R/'gate.png'))
            atomic(R/'progress.json',{'at':time.time(),'pid':os.getpid(),'state':str(e),'author':identifier,**store.summary()})
            return {'state':str(e),'author':identifier,'started':started,'summary':store.summary()}
        except Exception as e:
            if job.get('profile_only'):
                atomic(R/'profile_retry_errors'/f'{identifier}.json',{'at':timestamp(),'error':str(e)[:300],'directory_complete_preserved':True})
                if str(e)=='stop_requested':return {'state':'reload_requested','author':identifier}
                pacing.finish(identifier)
                continue
            if str(e)=='stop_requested':
                store.mark(identifier,'retry','reload_requested_preserving_author')
                return {'state':'reload_requested','author':identifier}
            if str(e)=='exact_search_field_missing_or_ambiguous':
                store.mark(identifier,'identity_review','exact_search_field_missing_or_ambiguous')
                with store.db:store.db.execute('INSERT INTO events VALUES(?,?,?,?,?)',(time.time(),identifier,'identity_review',0,'No unique exact search ID; retained for review, proceeding to next author'))
                atomic(R/'progress.json',{'at':time.time(),'pid':os.getpid(),'state':'advancing_after_identity_review','author':identifier,**store.summary()})
                pacing.finish(identifier)
                continue
            store.mark(identifier,'retry',type(e).__name__+': '+str(e)[:160])
            atomic(R/'progress.json',{'at':time.time(),'pid':os.getpid(),'state':'needs_diagnostic','author':identifier,**store.summary()})
            atomic(R/'last_collection_error.json',{'at':time.time(),'author':identifier,'type':type(e).__name__,'message':str(e)[:300]})
            await diagnostic_screenshot(page, path=str(R/'collection_error.png'))
            try:await observe(page)
            except Gate as gate:
                store.mark(identifier,str(gate))
                atomic(R/'progress.json',{'at':time.time(),'pid':os.getpid(),'state':str(gate),'author':identifier,**store.summary()})
                return {'state':str(gate),'author':identifier}
            except Exception:return {'state':'observation_blocked','author':identifier}
            with store.db:
                store.db.execute('INSERT INTO retry_attempts VALUES(?,1) ON CONFLICT(author) DO UPDATE SET attempts=attempts+1',(identifier,))
                attempts=store.db.execute('SELECT attempts FROM retry_attempts WHERE author=?',(identifier,)).fetchone()[0]
            if attempts>=3:
                store.mark(identifier,'collection_review',type(e).__name__+': '+str(e)[:160]);pacing.finish(identifier);continue
            return {'state':'needs_diagnostic','author':identifier,'summary':store.summary()}
    result={'state':'queue_finished','started':started,'finished':time.time(),'summary':store.summary()}
    atomic(R/'progress.json',{'at':time.time(),'pid':os.getpid(),**result});return result
