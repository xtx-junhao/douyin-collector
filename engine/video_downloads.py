from app_policy import selected_source
"""Durable, opt-in public MP4 downloads with validated HTTP range recovery."""
import asyncio,hashlib,json,os,re,shutil,sqlite3,time
from pathlib import Path
from urllib.parse import urlsplit,urljoin
from local_config import HERE,ROOT,read,atomic,settings
from source_mode import AccessPaused, output_path
from app_policy import policy,video_in_range,saved_video_date,create_session

R=HERE/'download_runtime'
HOSTS=('douyin.com','iesdouyin.com','douyinvod.com','amemv.com','snssdk.com','bytecdn.cn','byteoversea.com','bytedance.com','pstatp.com')

class Interrupted(Exception):pass

def valid_url(url):
    u=urlsplit(url)
    return u.scheme=='https' and not u.username and not u.password and u.port in (None,443) and any(u.hostname==h or (u.hostname or '').endswith('.'+h) for h in HOSTS)

def media_urls(item):
    if item.get('images'):return []
    video=item.get('video') or {}
    # Use the official download address when provided; otherwise the public play address.
    return list(dict.fromkeys(u for key in ('download_addr','play_addr') for u in (video.get(key) or {}).get('url_list',[]) if isinstance(u,str) and valid_url(u)))

def remember_media(item):
    """Store only video address evidence from an ordinary official page response."""
    vid=str(item.get('aweme_id',''))
    if not vid.isdigit() or not media_urls(item):return
    video=item.get('video') or {}
    value={'aweme_id':vid,'create_time':item.get('create_time'),'video':{key:{'url_list':[u for u in (video.get(key) or {}).get('url_list',[]) if isinstance(u,str) and valid_url(u)]} for key in ('download_addr','play_addr')},'observed_at':time.time()}
    atomic(HERE/'media_sources'/(vid+'.json'),value)

def destination(folder,author,vid):
    if not str(vid).isdigit():raise ValueError('invalid_video_id')
    label=re.sub(r'[^\w.-]','_',author)[:40].strip('.') or 'unknown'
    name='博主_'+label+'_'+hashlib.sha256(author.encode()).hexdigest()[:8]
    return Path(folder)/name/(str(vid)+'.mp4')

def is_mp4(path):
    with Path(path).open('rb') as f:return f.read(12)[4:8]==b'ftyp'

def receipt_ok(path,vid):
    proof=read(Path(str(path)+'.download.json'))
    return proof.get('video_id')==vid and path.exists() and path.stat().st_size==proof.get('bytes') and is_mp4(path)

async def close_response(response):
    if getattr(response,'quit_now',None):response.quit_now.set()
    await response.aclose()

async def get_stream(session,url,headers):
    for _ in range(6):
        if not valid_url(url):raise RuntimeError('unsupported_media_host')
        response=await session.get(url,headers=headers,stream=True,allow_redirects=False,timeout=(15,60))
        if response.status_code not in (301,302,303,307,308):return response
        target=urljoin(url,response.headers.get('Location',''))
        await close_response(response)
        if target==url:raise RuntimeError('invalid_media_redirect')
        url=target
    raise RuntimeError('too_many_media_redirects')

async def transfer(session,url,path,vid,keep_running=lambda:True,progress=lambda *_:None):
    """Never append a different entity or publish partial/HTML responses as MP4."""
    path=Path(path);path.parent.mkdir(parents=True,exist_ok=True)
    part=Path(str(path)+'.part');meta_path=Path(str(part)+'.json');old=read(meta_path)
    if path.exists():
        if receipt_ok(path,vid):return path.stat().st_size
        if old.get('video_id')==vid and old.get('total')==path.stat().st_size and is_mp4(path):
            atomic(Path(str(path)+'.download.json'),{'video_id':vid,'bytes':path.stat().st_size,'at':time.time()});return path.stat().st_size
        raise RuntimeError('existing_file_conflict')
    if part.exists() and old.get('video_id')==vid and old.get('total',0)>0 and part.stat().st_size==old['total'] and is_mp4(part):
        if not keep_running():raise Interrupted()
        part.rename(path)
        atomic(Path(str(path)+'.download.json'),{'video_id':vid,'bytes':path.stat().st_size,'at':time.time()})
        meta_path.unlink(missing_ok=True)
        return path.stat().st_size
    offset=part.stat().st_size if part.exists() else 0
    validator=old.get('validator') if old.get('video_id')==vid else None
    if offset and not validator:offset=0
    headers={'Accept-Encoding':'identity'}
    if offset:headers.update(Range=f'bytes={offset}-',**{'If-Range':validator})
    if not keep_running():raise Interrupted()
    if shutil.disk_usage(path.parent).free<256*1024*1024:raise RuntimeError('disk_space_low')
    response=await get_stream(session,url,headers)
    try:
        code=response.status_code;rh=response.headers
        if code==416:atomic(meta_path,{})
        if code not in (200,206):raise RuntimeError('download_http_'+str(code))
        if rh.get('Content-Encoding','identity').lower() not in ('','identity'):raise RuntimeError('compressed_media_response')
        mime=rh.get('Content-Type','').split(';')[0].lower()
        if mime and not (mime.startswith('video/') or mime in ('application/octet-stream','binary/octet-stream')):raise RuntimeError('not_video_response')
        if code==206:
            match=re.fullmatch(r'bytes (\d+)-(\d+)/(\d+)',rh.get('Content-Range',''))
            if not match or int(match[1])!=offset or int(match[2])!=int(match[3])-1:
                atomic(meta_path,{});raise RuntimeError('invalid_download_range')
            total=int(match[3])
            if old.get('total') and old['total']!=total:
                atomic(meta_path,{});raise RuntimeError('download_entity_changed')
        else:offset=0;total=int(rh.get('Content-Length') or 0)
        current_validator=rh.get('ETag')
        if not current_validator or current_validator.startswith('W/'):current_validator=rh.get('Last-Modified')
        if code==206 and validator and current_validator and validator!=current_validator:
            atomic(meta_path,{});raise RuntimeError('download_entity_changed')
        if total and shutil.disk_usage(path.parent).free<total-offset+64*1024*1024:raise RuntimeError('disk_space_low')
        atomic(meta_path,{'video_id':vid,'validator':current_validator,'total':total})
        size=offset;last_check=0
        with part.open('ab' if offset else 'wb') as f:
            async for chunk in response.aiter_content():
                if not keep_running():raise Interrupted()
                if time.monotonic()-last_check>1:
                    if shutil.disk_usage(path.parent).free<64*1024*1024:raise RuntimeError('disk_space_low')
                    progress(size,total);last_check=time.monotonic()
                f.write(chunk);size+=len(chunk)
                if total and size>total:raise RuntimeError('download_size_mismatch')
            f.flush();os.fsync(f.fileno())
        if not size or total and size!=total:raise RuntimeError('download_incomplete')
        if not is_mp4(part):
            atomic(meta_path,{});raise RuntimeError('unsupported_video_format')
        if not keep_running():raise Interrupted()
        # Windows rename refuses to overwrite any pre-existing user file.
        part.rename(path)
        atomic(Path(str(path)+'.download.json'),{'video_id':vid,'bytes':size,'at':time.time()})
        meta_path.unlink(missing_ok=True);progress(size,size)
        return size
    finally:await close_response(response)

class DownloadQueue:
    def __init__(self,path):
        self.db=sqlite3.connect(path,timeout=10);self.db.row_factory=sqlite3.Row
        self.db.executescript("PRAGMA journal_mode=WAL;CREATE TABLE IF NOT EXISTS jobs(id TEXT PRIMARY KEY,author TEXT,state TEXT DEFAULT 'pending',path TEXT,bytes INTEGER DEFAULT 0,total INTEGER DEFAULT 0,retry REAL DEFAULT 0,error TEXT,attempts INTEGER DEFAULT 0);CREATE TABLE IF NOT EXISTS sources(path TEXT PRIMARY KEY,mtime INTEGER);CREATE INDEX IF NOT EXISTS ready ON jobs(state,retry,id);")
        with self.db:self.db.execute("UPDATE jobs SET state='pending' WHERE state='running'")
        self.date_key=None
    def ingest(self):
        from panel_operations import ownership_ids
        from link_imports import direct_rows
        from content_sources import membership_ids
        self.allowed_ids={r['id'] for r in direct_rows()} if policy()['input_mode']=='videos' else membership_ids(selected_source())
        if policy()['input_mode']=='videos':
            with self.db:self.db.executemany('INSERT OR IGNORE INTO jobs(id,author) VALUES(?,?)',[(r['id'],'direct_video_import') for r in direct_rows()])
        allowed=ownership_ids();key=json.dumps([policy()['video_dates'],selected_source(),policy()['input_mode']])
        if key!=self.date_key:
            with self.db:self.db.execute("UPDATE jobs SET state='pending',retry=0 WHERE state IN ('excluded','awaiting_date')")
            with self.db:self.db.execute('DELETE FROM sources')
            self.date_key=key
        known=dict(self.db.execute('SELECT path,mtime FROM sources'))
        for p in HERE.glob('profile_*.json'):
            if policy()['input_mode']=='videos':break
            sig=p.stat().st_mtime_ns
            if known.get(p.name)==sig:continue
            data=read(p);author=str(data.get('douyin_id',''))
            if author not in allowed:continue
            rows=[]
            for item in data.get('videos',[]):
                if selected_source() not in item.get('collection_sources',['works']):continue
                u=urlsplit(item.get('url',''));m=re.fullmatch(r'/video/(\d+)/?',u.path)
                if m and u.hostname=='www.douyin.com':rows.append((m[1],author))
            with self.db:
                self.db.executemany('INSERT OR IGNORE INTO jobs(id,author) VALUES(?,?)',rows)
                self.db.execute('INSERT OR REPLACE INTO sources VALUES(?,?)',(p.name,sig))
        # Dates may become known without a directory file modification.
        for row in self.db.execute("SELECT id FROM jobs WHERE state='awaiting_date'").fetchall():
            if saved_video_date(row['id']) is not None:
                with self.db:self.db.execute("UPDATE jobs SET state='pending' WHERE id=?",(row['id'],))
    def claim(self):
        from link_imports import direct_rows
        ids={r['id'] for r in direct_rows()}
        from content_sources import membership_ids
        allowed=ids if policy()['input_mode']=='videos' else getattr(self,'allowed_ids',None)
        if allowed is None:allowed=membership_ids(selected_source())
        rows=self.db.execute("SELECT * FROM jobs WHERE state='pending' AND retry<=? ORDER BY id DESC",(time.time(),)).fetchall()
        direct=policy()['input_mode']=='videos'
        row=next((r for r in rows if r['id'] in allowed),None)
        if row:
            with self.db:self.db.execute("UPDATE jobs SET state='running' WHERE id=?",(row['id'],))
            return dict(row)
    def update(self,vid,**values):
        with self.db:self.db.execute('UPDATE jobs SET '+','.join(k+'=?' for k in values)+' WHERE id=?',(*values.values(),vid))
    def summary(self):
        counts=dict(self.db.execute('SELECT state,count(*) FROM jobs GROUP BY state'))
        rows=[dict(r) for r in self.db.execute("SELECT id,bytes,total,error FROM jobs WHERE state='running' OR error IS NOT NULL ORDER BY state='running' DESC LIMIT 8")]
        return {'counts':counts,'current':rows,'saved_bytes':self.db.execute("SELECT coalesce(sum(bytes),0) FROM jobs WHERE state='done'").fetchone()[0]}

def active(options=None):
    c=settings();p=policy()
    return c.get('running') and p['video_files'] and not (R/'STOP').exists() and (options is None or p['download']==options)

async def resolve(session,vid,fresh=False):
    item=read(HERE/'media_sources'/(vid+'.json')) if not fresh else {}
    if not media_urls(item) and not fresh:item=read(HERE/'guest_metadata'/(vid+'.json')).get('metadata',{})
    if not media_urls(item):
        from probe_share_metadata import extract
        response=await session.get('https://www.iesdouyin.com/share/video/'+vid+'/',timeout=20)
        if response.status_code!=200:raise RuntimeError('share_http_'+str(response.status_code))
        item=extract(response.text,vid)
    if str(item.get('aweme_id'))!=vid:raise RuntimeError('video_identity_mismatch')
    if video_in_range(item.get('create_time')) is not True:raise RuntimeError('video_date_not_confirmed')
    urls=media_urls(item)
    if not urls:raise RuntimeError('download_address_unavailable')
    return urls

async def worker(q,index):
    from collect_guest_metadata import MetadataCollector
    from shared_proxy_pool import acquire_proxy
    adapter=MetadataCollector.__new__(MetadataCollector)
    while not (R/'STOP').exists():
        p=policy()
        if not active() or index>=p['download']['workers']:await asyncio.sleep(.5);continue
        job=q.claim()
        if not job:await asyncio.sleep(1);continue
        vid=job['id'];session=None
        try:
            eligibility=video_in_range(saved_video_date(vid))
            if eligibility is not True:
                q.update(vid,state='excluded' if eligibility is False else 'awaiting_date',error=None);continue
            options=p['download'];folder=options['folder'] or str(HERE.parent/'videos')
            path=output_path(job['path'] or destination(folder,job['author'],vid))
            q.update(vid,path=str(path),error=None)
            session=await create_session(adapter,'video_files',acquire_proxy)
            from proxy_options import identity as proxy_identity
            route=(p['network'],proxy_identity(read(HERE/'private/proxy_config.json')))
            def unchanged():
                current=policy()
                return active(options) and current['network']==route[0] and (route[0]!='proxy' or proxy_identity(read(HERE/'private/proxy_config.json'))==route[1])
            for attempt in range(2):
                urls=await resolve(session,vid,fresh=bool(attempt))
                try:
                    size=await transfer(session,urls[0],path,vid,unchanged,lambda n,total:q.update(vid,bytes=n,total=total))
                    q.update(vid,state='done',bytes=size,total=size,error=None,retry=0,attempts=0);break
                except RuntimeError as error:
                    if attempt==0 and str(error) in ('download_http_404','download_http_410'):continue
                    raise
        except AccessPaused:
            q.update(vid,state='pending',error='access_review',retry=time.time()+86400)
            (R/'STOP').touch()
            from source_mode import pause_for_review
            pause_for_review()
            return
        except Interrupted:q.update(vid,state='pending',error=None,retry=0)
        except Exception as error:
            message=str(error) if isinstance(error,RuntimeError) and re.fullmatch('[A-Za-z0-9_]+',str(error)) else type(error).__name__
            q.update(vid,state='pending',error=message,retry=time.time()+min(3600,60*2**min(job['attempts'],6)),attempts=job['attempts']+1)
        finally:
            if session:await session.close()

async def run():
    R.mkdir(exist_ok=True)
    import msvcrt
    lock=(R/'worker.lock').open('a+b');lock.write(b'0');lock.flush();lock.seek(0);msvcrt.locking(lock.fileno(),msvcrt.LK_NBLCK,1)
    atomic(R/'process.json',{'pid':os.getpid(),'at':time.time()})
    q=DownloadQueue(R/'queue.sqlite3');workers=[asyncio.create_task(worker(q,i)) for i in range(4)]
    try:
        tick=0
        while not (R/'STOP').exists():
            try:
                if active() and tick%10==0:q.ingest()
                atomic(R/'status.json',{'pid':os.getpid(),'at':time.time(),'enabled':policy()['video_files'],'running':bool(active()),**q.summary()})
            except Exception as error:atomic(R/'error.json',{'at':time.time(),'error':type(error).__name__})
            for i,task in enumerate(workers):
                if task.done():
                    try:task.result()
                    except Exception:pass
                    workers[i]=asyncio.create_task(worker(q,i))
            tick+=1;await asyncio.sleep(1)
        await asyncio.wait_for(asyncio.gather(*workers),70)
    finally:
        for task in workers:task.cancel()
        await asyncio.gather(*workers,return_exceptions=True)
        atomic(R/'status.json',{'pid':os.getpid(),'at':time.time(),'running':False,**q.summary()})
        q.db.close();lock.close()

if __name__=='__main__':
    from source_mode import require_online
    require_online()
    asyncio.run(run())
