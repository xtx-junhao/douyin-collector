from app_policy import selected_source
"""Continuous workers and a durable queue; exports cannot stop collection."""
import argparse,asyncio,hashlib,json,os,re,sqlite3,sys,time
from pathlib import Path
from datetime import datetime,timezone
from collections import deque

from local_config import HERE, CODE
W=HERE
R=HERE/'pipeline_runtime'
R.mkdir(exist_ok=True)
sys.path.insert(0,str(CODE))

def now():return datetime.now(timezone.utc).isoformat()
def read(p):return json.loads(p.read_text(encoding='utf-8-sig'))
def write(p,data):
    p.parent.mkdir(exist_ok=True,parents=True)
    tmp=p.with_name(p.name+'.new')
    tmp.write_text(json.dumps(data,ensure_ascii=False,indent=2),encoding='utf-8');os.replace(tmp,p)

class Queue:
    def __init__(self,path):
        self.db=sqlite3.connect(path,timeout=30);self.db.row_factory=sqlite3.Row
        self.db.execute('PRAGMA journal_mode=WAL')
        self.db.executescript('''
        CREATE TABLE IF NOT EXISTS videos(id TEXT PRIMARY KEY,author TEXT,raw TEXT);
        CREATE TABLE IF NOT EXISTS jobs(kind TEXT,id TEXT,state TEXT DEFAULT 'pending',attempts INTEGER DEFAULT 0,retry REAL DEFAULT 0,error TEXT,PRIMARY KEY(kind,id));
        CREATE INDEX IF NOT EXISTS queue_claim ON jobs(kind,state,retry);
        CREATE INDEX IF NOT EXISTS queue_ready_order ON jobs(kind,state,attempts,id DESC,retry);
        CREATE TABLE IF NOT EXISTS events(at REAL,kind TEXT,id TEXT,ok INTEGER,comments INTEGER,error TEXT);
        CREATE TABLE IF NOT EXISTS sources(path TEXT PRIMARY KEY,mtime INTEGER,size INTEGER);
        CREATE TABLE IF NOT EXISTS selected_videos(id TEXT PRIMARY KEY);
        ''')
    def seed(self,rows):
        valid=[]
        for r in rows:
            vid=str(r.get('video_id',''))
            if not vid.isdigit() or not r.get('douyin_id'):raise ValueError('invalid_directory_identity')
            valid.append((vid,str(r['douyin_id']),json.dumps(r,ensure_ascii=False)))
        with self.db:
            self.db.executemany('INSERT OR IGNORE INTO videos VALUES(?,?,?)',valid)
            self.db.executemany('INSERT OR IGNORE INTO selected_videos VALUES(?)',[(r['video_id'],) for r in rows if not r.get('direct_video')])
            self.db.executemany('UPDATE videos SET raw=? WHERE id=?',[(x[2],x[0]) for x,r in zip(valid,rows) if r.get('direct_video')])
            self.db.executemany('INSERT OR IGNORE INTO jobs(kind,id) VALUES(?,?)',[(k,x[0]) for x in valid for k in ('metadata','comments')])
            self.db.executemany("UPDATE jobs SET state='pending' WHERE id=? AND state='awaiting_date'",[(x[0],) for x in valid])
    def bootstrap(self):
        self.ingest_profiles()
        deferred=read(W/'parallel_pipeline_retry_state.json')
        with self.db:
            self.db.execute("UPDATE jobs SET state='pending' WHERE state IN ('running','excluded','awaiting_date')")
            for k in ('metadata','comments'):
                from app_policy import metadata_covers
                done=[];incomplete=[]
                for p in (W/('guest_'+k)).glob('*.json'):
                    try:covered=k!='metadata' or metadata_covers(read(p))
                    except (ValueError,OSError):covered=False
                    (done if covered else incomplete).append((p.stem,k))
                self.db.executemany("UPDATE jobs SET state='pending',retry=0,error=NULL WHERE id=? AND kind=?",incomplete)
                self.db.executemany("UPDATE jobs SET state='done' WHERE id=? AND kind=?",done)
                self.db.executemany("UPDATE jobs SET retry=max(retry,?),attempts=max(attempts,?) WHERE kind=? AND id=? AND state!='done'",[(v.get('retry_after',0),v.get('attempts',0),k,vid) for vid,v in deferred[k].items()])
            from comment_identity import pending_identity_reviews, REVIEW_DELAY
            # Old review files may still contain the former 24-hour deadline.
            # Apply the current policy without changing saved response evidence.
            review_cap=time.time()+REVIEW_DELAY
            self.db.executemany("UPDATE jobs SET retry=?,error='comment_video_mismatch' WHERE kind='comments' AND id=? AND state!='done' AND (error IS NULL OR error='comment_video_mismatch')",[(min(v.get('retry_after',0),review_cap),vid) for vid,v in pending_identity_reviews().items()])
    def ingest_profiles(self,source=None):
        from app_policy import policy
        if policy()['input_mode']=='videos':
            from link_imports import direct_rows
            self.seed([{'video_id':r['id'],'douyin_id':'direct_video_import','video_url':r['url'],'direct_video':True} for r in direct_rows()])
            return {'database_changes':0,'errors':[]}
        from content_sources import membership_ids
        from panel_operations import ownership_ids
        from link_imports import mode_matches
        owned=ownership_ids()
        self.allowed_ids=membership_ids(selected_source())
        key=(policy()['input_mode'],selected_source())
        if getattr(self,'source_key',None)!=key:
            with self.db:self.db.execute('DELETE FROM sources')
            self.source_key=key
        known={x['path']:(x['mtime'],x['size']) for x in self.db.execute('SELECT * FROM sources')}
        with self.db:
            self.db.execute('CREATE TABLE IF NOT EXISTS selected_videos(id TEXT PRIMARY KEY)')
            self.db.execute('DELETE FROM selected_videos')
            self.db.executemany('INSERT INTO selected_videos VALUES(?)',[(v,) for v in self.allowed_ids])
        added=0;errors=[]
        for p in (source or W).glob('profile_*.json'):
            stat=p.stat();sig=(stat.st_mtime_ns,stat.st_size)
            if known.get(p.name)==sig:continue
            try:
                data=read(p);author=data['douyin_id']
                if p.stem!='profile_'+author:raise ValueError('profile_filename_identity')
                if author not in owned or not mode_matches(author,policy()['input_mode']):continue
                rows=[]
                for item in data.get('videos',[])+data.get('notes',[]):
                    if selected_source() not in item.get('collection_sources',['works']):continue
                    from urllib.parse import urlparse
                    parsed=urlparse(item['url']);m=re.fullmatch(r'/(?:video|note)/(\d+)/?',parsed.path)
                    if not m or parsed.hostname!='www.douyin.com':raise ValueError('video_route_mismatch')
                    if m[1] not in self.allowed_ids:continue
                    from app_policy import needs_dates,video_in_range,saved_video_date
                    if needs_dates() and video_in_range(saved_video_date(m[1])) is not True:continue
                    rows.append({'video_id':m[1],'douyin_id':author,'video_url':item['url']})
                before=self.db.total_changes;self.seed(rows);added+=self.db.total_changes-before
                with self.db:self.db.execute('INSERT OR REPLACE INTO sources VALUES(?,?,?)',(p.name,*sig))
            except Exception as e:errors.append({'file':p.name,'type':type(e).__name__})
        return {'database_changes':added,'errors':errors}
    def claim(self,kind,clock=None):
        clock=time.time() if clock is None else clock
        with self.db:
            # Find one eligible key in priority order before loading its payload.
            # Joining every pending payload before sorting blocks the async loop.
            from app_policy import needs_dates
            gate=" AND EXISTS(SELECT 1 FROM jobs m WHERE m.kind='metadata' AND m.id=jobs.id AND m.state IN ('done','excluded'))" if kind=='comments' and needs_dates() else ''
            from app_policy import policy
            mode_gate=" AND id IN (SELECT id FROM videos WHERE json_extract(raw,'$.direct_video')=1)" if policy()['input_mode']=='videos' else " AND id IN (SELECT id FROM selected_videos)"
            row=self.db.execute("SELECT id,attempts FROM jobs INDEXED BY queue_ready_order WHERE kind=? AND state='pending' AND retry<=?"+gate+mode_gate+" ORDER BY attempts,id DESC LIMIT 1",(kind,clock)).fetchone()
            if row:
                payload=self.db.execute('SELECT raw FROM videos WHERE id=?',(row['id'],)).fetchone()
                self.db.execute("UPDATE jobs SET state='running' WHERE kind=? AND id=?",(kind,row['id']))
        return {**dict(row),'raw':payload['raw']} if row else None
    def finish(self,kind,job,comments=0,error=None,identity=False,clock=None):
        clock=time.time() if clock is None else clock
        attempts=job['attempts']+1
        from comment_identity import REVIEW_DELAY
        delay=REVIEW_DELAY if identity else (86400 if attempts>=3 else 900)
        if error=='ProxyRateLimited':attempts=job['attempts'];delay=2
        with self.db:
            self.db.execute('UPDATE jobs SET state=?,attempts=?,retry=?,error=? WHERE kind=? AND id=?',('done' if error is None else 'pending',0 if error is None else attempts,0 if error is None else clock+delay,error,kind,job['id']))
            self.db.execute('INSERT INTO events VALUES(?,?,?,?,?,?)',(clock,kind,job['id'],int(error is None),comments,error))
    def counts(self):
        return {k:{r['state']:r['n'] for r in self.db.execute('SELECT state,count(*) n FROM jobs WHERE kind=? GROUP BY state',(k,))} for k in ('metadata','comments')}
    def recover_claim(self,kind,job,clock=None):
        clock=time.time() if clock is None else clock
        # Preserve attempt budget and any later cooldown; never undo a commit.
        with self.db:
            return self.db.execute("UPDATE jobs SET state='pending',retry=max(retry,?) WHERE kind=? AND id=? AND state='running'",(clock+2,kind,job['id'])).rowcount

class Pipeline:
    def __init__(self,q,workers,trial=False):
        self.q=q;self.workers=workers;self.started=time.time();self.stop=asyncio.Event()
        self.trial=trial
        self.source=HERE/'browser_runtime/directories' if trial else W
        self.response_root=R if trial else W
        self.pauses=read(W/'parallel_pipeline_lane_pauses.json');self.active={k:0 for k in ('metadata','comments')}
        if (R/'service_pauses.json').exists():self.pauses.update(read(R/'service_pauses.json'))
        # A provider rate-limit pause is distinct from a site access restriction.
        # Other service pauses remain manual; do not clear or reinterpret them.
        for pause in self.pauses.values():
            if pause.get('code')==429:
                pause.update(reason='provider_rate_limited',resume_at=time.time()+2)
        self.saved={k:0 for k in self.active};self.failed={k:0 for k in self.active};self.comments=0
        self.cool_until={k:0 for k in self.active};self.streak={k:0 for k in self.active}
        self.peak={k:0 for k in self.active}
        self.speed_window=deque(maxlen=61)
        self.claimed={};self.worker_recoveries=0
    async def close_session(self,session):
        if session is None:return
        try:
            await asyncio.wait_for(session.close(),10)
        except Exception as error:
            # curl can raise when cleaning an already-closed handle. Cleanup must
            # not kill a worker or leave its durable job permanently running.
            with (R/'session_cleanup_errors.jsonl').open('a',encoding='utf-8') as f:
                f.write(json.dumps({'at':now(),'error':type(error).__name__})+'\n')
    async def supervise_worker(self,kind,index):
        while not self.stop.is_set():
            failure=None
            try:
                await self.worker(kind,index)
            except asyncio.CancelledError:
                if self.stop.is_set():raise
                failure='unexpected_worker_cancellation'
            except Exception as error:
                failure=type(error).__name__
            finally:
                job=self.claimed.pop((kind,index),None)
                recovered=self.q.recover_claim(kind,job) if job else 0
                if failure or recovered:
                    self.worker_recoveries+=1
                    with (R/'worker_recovery.jsonl').open('a',encoding='utf-8') as f:
                        f.write(json.dumps({'at':now(),'kind':kind,'worker':index,'error':failure,'job_id':job['id'] if job else None,'requeued':recovered})+'\n')
            if not self.stop.is_set():await asyncio.sleep(2)
    async def worker(self,kind,index):
        from source_mode import AccessPaused, pause_for_review
        from collect_guest_metadata import MetadataCollector
        from shared_proxy_pool import acquire_proxy
        from proxy_service import ProxyServiceError
        from comment_identity import CommentVideoMismatch
        from configurable_comments import ConfigurableCollector,CommentPolicyReload
        from comment_options import options
        cls=ConfigurableCollector if kind=='comments' else MetadataCollector
        adapter=cls()
        session=None;born=0
        from proxy_options import identity as proxy_identity
        from local_config import read as optional_config
        route_key=(__import__('app_policy').policy()['network'],proxy_identity(optional_config(W/'private/proxy_config.json')))
        try:
            while not self.stop.is_set():
                from app_policy import policy, allowed_worker
                if not allowed_worker(kind,index):await asyncio.sleep(1);continue
                if kind=='comments' and not options()['enabled']:await asyncio.sleep(2);continue
                new_route=(policy()['network'],proxy_identity(optional_config(W/'private/proxy_config.json')))
                if new_route!=route_key:
                    route_key=new_route;self.pauses.pop(kind,None);write(R/'service_pauses.json',self.pauses)
                    if session:await self.close_session(session);session=None
                pause=self.pauses.get(kind)
                if pause and pause.get('code')==429 and pause.get('resume_at',float('inf'))<=time.time():
                    self.pauses.pop(kind);write(R/'service_pauses.json',self.pauses)
                if kind in self.pauses or self.cool_until[kind]>time.time():await asyncio.sleep(0.5);continue
                job=self.q.claim(kind)
                if not job:await asyncio.sleep(2);continue
                self.claimed[(kind,index)]=job
                video=json.loads(job['raw']);video['direct_video']=policy()['input_mode']=='videos';self.active[kind]+=1;error=None;identity=False;n=0
                self.peak[kind]=max(self.peak[kind],self.active[kind])
                # A previous run may have saved a response just before its queue commit.
                destination=self.response_root/('guest_'+kind)/(job['id']+'.json')
                from app_policy import needs_dates,video_in_range,saved_video_date
                eligible=video_in_range(saved_video_date(job['id']))
                if needs_dates() and eligible is None and not (kind=='metadata' and video.get('direct_video')):
                    # Let the newest-first browser scan establish eligibility.
                    # Never walk a historical full catalogue just to find dates.
                    with self.q.db:self.q.db.execute("UPDATE jobs SET state='awaiting_date',error=NULL WHERE kind=? AND id=?",(kind,job['id']))
                    self.active[kind]-=1;continue
                if needs_dates() and eligible is False:
                    with self.q.db:self.q.db.execute("UPDATE jobs SET state='excluded',error=NULL WHERE kind=? AND id=?",(kind,job['id']))
                    self.active[kind]-=1;continue
                if kind=='metadata' and needs_dates() and eligible is True and not policy()['metadata']:
                    self.q.finish(kind,job);self.active[kind]-=1;continue
                from app_policy import metadata_covers
                if destination.exists() and (kind!='metadata' or metadata_covers(read(destination))) and (not needs_dates() or eligible is not None):
                    self.q.finish(kind,job);self.active[kind]-=1;continue
                try:
                    for attempt in range(2):
                        try:
                            if session is None or time.monotonic()-born>80:
                                if session:await self.close_session(session)
                                from app_policy import create_session
                                session=await create_session(adapter,kind,acquire_proxy)
                                born=time.monotonic()
                            n=await adapter.get_comments(session,video);error=None;break
                        except AccessPaused:
                            error='access_review'
                            pause_for_review()
                            self.stop.set()
                            break
                        except CommentPolicyReload:
                            self.q.recover_claim(kind,job);return
                        except CommentVideoMismatch:
                            error='comment_video_mismatch';identity=True;break
                        except ProxyServiceError as e:
                            error=str(e)[:100] if isinstance(e,RuntimeError) and re.fullmatch('[A-Za-z0-9_]+',str(e)) else type(e).__name__
                            limited=e.service_code==429
                            if limited:error='ProxyRateLimited'
                            self.pauses[kind]={'at':now(),'reason':'provider_rate_limited' if limited else 'provider_service_requires_review','code':e.service_code}
                            if limited:self.pauses[kind]['resume_at']=e.retry_after or time.time()+2
                            write(R/'service_pauses.json',self.pauses);break
                        except Exception as e:
                            error=(str(e) if isinstance(e,RuntimeError) and re.fullmatch('[A-Za-z0-9_]+',str(e)) else type(e).__name__)
                            if session:await self.close_session(session);session=None
                    self.q.finish(kind,job,n,error,identity)
                    if error is None and kind=='metadata' and needs_dates() and video_in_range(saved_video_date(job['id'])) is False:
                        with self.q.db:self.q.db.execute("UPDATE jobs SET state='excluded' WHERE kind=? AND id=?",(kind,job['id']))
                    if error:
                        self.failed[kind]+=1
                        if not identity and not (kind in self.pauses and self.pauses[kind].get('code')==429):self.streak[kind]+=1
                        if self.streak[kind]>=12:
                            self.cool_until[kind]=time.time()+60;self.streak[kind]=0
                    else:
                        self.saved[kind]+=1;self.comments+=n;self.streak[kind]=0
                finally:self.active[kind]-=1
        finally:
            if session:await self.close_session(session)
    async def supervise_background(self, name, factory):
        while not self.stop.is_set():
            try:
                await factory()
                if not self.stop.is_set():raise RuntimeError('background_task_returned')
            except asyncio.CancelledError:
                raise
            except Exception as error:
                try:
                    with (R/'background_recoveries.jsonl').open('a',encoding='utf-8') as stream:
                        stream.write(json.dumps({'at':now(),'task':name,'error':type(error).__name__})+'\n')
                except OSError:
                    pass
                await asyncio.sleep(2)

    async def report(self):
        while not self.stop.is_set():
            if (R/'STOP').exists() or (W/'ACCESS_REVIEW').exists():self.stop.set()
            count=self.q.counts()
            point={'at':time.time(),'directory':sum(count['metadata'].values()),'done':{k:count[k].get('done',0) for k in count}}
            self.speed_window.append(point);base=self.speed_window[0];span=point['at']-base['at']
            throughput={'sample_seconds':round(span,1),'window_start':base['at'],'window_end':point['at'],'incoming_per_minute':None,'completed_per_minute':{},'backlog_change':{}}
            if span>=10:
                new=point['directory']-base['directory'];throughput['incoming_per_minute']=round(new*60/span,1)
                for kind in count:
                    saved=point['done'][kind]-base['done'][kind]
                    throughput['completed_per_minute'][kind]=round(saved*60/span,1)
                    throughput['backlog_change'][kind]=new-saved
            state='partially_paused' if self.pauses else 'collecting' if any(self.active.values()) else 'waiting_for_directory'
            snapshot={'updated_at':now(),'pid':os.getpid(),'started':self.started,'state':state,'counts':count,'saved_since_start':self.saved,'failed_since_start':self.failed,'comments_since_start':self.comments,'active_requests':self.active,'configured_workers':__import__('app_policy').policy()['workers'], 'loaded_policy':__import__('app_policy').policy(),'peak_active_requests':self.peak,'throughput':throughput,'lane_pauses':self.pauses,'export_independent':True}
            snapshot['worker_recoveries']=self.worker_recoveries
            write(R/'status.json',snapshot)
            with (R/'history.jsonl').open('a',encoding='utf-8') as f:f.write(json.dumps(snapshot,ensure_ascii=False)+'\n')
            await asyncio.sleep(5)
    async def ingest(self):
        while not self.stop.is_set():
            if (R/'STOP').exists():
                self.stop.set()
                break
            # Only ~600 small profile files are checked. Saved responses and the
            # full video catalogue are never rescanned in the request hot path.
            result=self.q.ingest_profiles(self.source);write(R/'ingest.json',{'at':now(),**result})
            await asyncio.sleep(10)
    async def run(self):
        import msvcrt
        lock_path = R/'trial.lock' if self.trial else W/'parallel_pipeline.lock'
        with lock_path.open('a+b') as lock:
            if not lock.tell():
                lock.write(b'0')
                lock.flush()
            lock.seek(0)
            msvcrt.locking(lock.fileno(),msvcrt.LK_NBLCK,1)
            await self.run_locked()

    async def run_locked(self):
        from shared_proxy_pool import MIN_EXTRACTION_INTERVAL_SECONDS
        write(R/'process.json',{'pid':os.getpid(),'started':now(),'workers_per_lane':self.workers})
        from comment_identity import REVIEW_DELAY
        modules=('proxy_service.py','shared_proxy_pool.py','comment_identity.py',
                 'public_comments.py','collect_guest_comments.py','collect_guest_metadata.py')
        write(R/'loaded_code.json',{'pid':os.getpid(),'at':now(),'source_sha256':hashlib.sha256(Path(__file__).read_bytes()).hexdigest(),'workers_per_lane':self.workers,'comment_identity_retry_seconds':REVIEW_DELAY,'proxy_min_extraction_seconds':MIN_EXTRACTION_INTERVAL_SECONDS,'proxy_modules_sha256':{name:hashlib.sha256((CODE/name).read_bytes()).hexdigest() for name in modules}})
        from comment_options import options,digest
        loaded=read(R/'loaded_code.json');loaded.update(comment_settings=options(),comment_settings_sha256=digest(options()),comment_collector_sha256=hashlib.sha256((CODE/'configurable_comments.py').read_bytes()).hexdigest());write(R/'loaded_code.json',loaded)
        if self.trial:
            import collect_guest_comments as cc,collect_guest_metadata as cm
            cc.DEST=R/'guest_comments';cm.DEST=R/'guest_metadata';cc.DEST.mkdir(exist_ok=True);cm.DEST.mkdir(exist_ok=True)
            self.q.ingest_profiles(self.source)
        else:self.q.bootstrap()
        jobs=[asyncio.create_task(self.supervise_worker(k,i)) for k in self.active for i in range(self.workers)]
        reporters=[asyncio.create_task(self.supervise_background('report',self.report)),asyncio.create_task(self.supervise_background('ingest',self.ingest))]
        await self.stop.wait();await asyncio.gather(*jobs)
        for t in reporters:t.cancel()
        await asyncio.gather(*reporters,return_exceptions=True)
        write(R/'stopped.json',{'at':now(),'counts':self.q.counts()})

def main():
    global R
    settings=read(R/'settings.json') if (R/'settings.json').exists() else {}
    p=argparse.ArgumentParser();p.add_argument('--run',action='store_true');p.add_argument('--trial',action='store_true');p.add_argument('--prepare',action='store_true');p.add_argument('--workers',type=int,default=settings.get('workers_per_lane',8));args=p.parse_args()
    if not 1<=args.workers<=64:p.error('workers must be between 1 and 64')
    if args.trial:R=HERE/'pipeline_trial_runtime';R.mkdir(exist_ok=True)
    q=Queue(R/'queue.sqlite3')
    if args.prepare:
        t=time.time();q.bootstrap();result=q.ingest_profiles();write(R/'prepared.json',{'at':now(),'seconds':time.time()-t,'counts':q.counts(),**result});print(json.dumps(q.counts()));return
    if args.run:asyncio.run(Pipeline(q,args.workers,args.trial).run())
if __name__=='__main__':
    from source_mode import require_online
    require_online()
    main()
