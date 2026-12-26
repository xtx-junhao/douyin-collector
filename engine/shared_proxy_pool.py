"""Reserve each outbound request against a process-shared proxy budget."""
import json,msvcrt,os,time,urllib.request,urllib.error,hashlib
from urllib.parse import urlsplit
from pathlib import Path
from proxy_service import parse_entries,ProxyServiceError
from proxy_options import identity
from local_config import HERE as ROOT

MIN_EXTRACTION_INTERVAL_SECONDS=1.2
RATE_LIMIT_RETRY_SECONDS=2.0

class NoProviderRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self,*args,**kwargs):
        # API headers may contain bearer credentials. Do not forward them to an
        # unexpected host; users can configure the provider's final API URL.
        return None

def atomic(path,value):
    temp=path.with_name(path.name+'.pool.tmp')
    temp.write_text(json.dumps(value,ensure_ascii=False),encoding='utf-8');os.replace(temp,path)

def ip_key(proxy):
    # Different ports or credentials on the same IP do not create a new budget.
    return hashlib.sha256(urlsplit(proxy).hostname.lower().encode()).hexdigest()

def acquire_proxy(private=ROOT/'private',fetch=None):
    private=Path(private)
    path=private/'shared_proxy_pool.json'
    with (private/'shared_proxy_pool.lock').open('a+b') as lock:
        lock.seek(0);deadline=time.monotonic()+40
        while True:
            try:msvcrt.locking(lock.fileno(),msvcrt.LK_NBLCK,1);break
            except OSError:
                if time.monotonic()>=deadline:raise RuntimeError('proxy_pool_lock_timeout') from None
                time.sleep(.1)
        try:
            config=json.loads((private/'proxy_config.json').read_text(encoding='utf-8'))
            key=identity(config);lease=config.get('lease_id',key);mode=config.get('mode','extract')
            pool=json.loads(path.read_text(encoding='utf-8')) if path.exists() else {}
            if pool.get('lease_id')!=lease:pool={'lease_id':lease,'entries':[],'ledger':{},'last_extraction':0}
            if pool.get('configuration_key')!=key:
                pool['configuration_key']=key
                for name in ('blocked_code','blocked_reason','retry_after'):pool.pop(name,None)
            limit=int(config.get('requests_per_ip',1 if mode=='extract' else 0))
            lifetime=float(config.get('lifetime_seconds',0));clock=time.time()
            ledger=pool.setdefault('ledger',{})
            def usable(entry):
                saved=ledger.get(ip_key(entry['proxy']),{})
                first=saved.get('first_used',clock)
                expiry=entry.get('expires_at',0)
                if mode!='extract':expiry=first+lifetime if lifetime else 0
                elif lifetime:expiry=min(expiry,entry.get('received_at',clock)+lifetime)
                return (not expiry or expiry-clock>1) and (not limit or saved.get('uses',0)<limit)
            def reserve(entry):
                ident=ip_key(entry['proxy']);saved=ledger.setdefault(ident,{'uses':0,'first_used':clock})
                saved['uses']+=1
                if mode=='extract':saved['expires_at']=entry['expires_at']
                atomic(path,pool)
                return entry['proxy']
            if mode!='extract':
                entries=config.get('endpoints',[])
                start=int(pool.get('next_endpoint',0))%max(1,len(entries))
                for offset in range(len(entries)):
                    index=(start+offset)%len(entries);entry={'proxy':entries[index]}
                    if usable(entry):
                        pool['next_endpoint']=index if limit else index+1
                        return reserve(entry)
                atomic(path,pool);raise RuntimeError('proxy_pool_exhausted')
            code=pool.get('blocked_code')
            if code is not None and (code!=429 or pool.get('retry_after',0)>clock):
                raise ProxyServiceError(code,pool.get('blocked_reason'),retry_after=pool.get('retry_after'))
            for ident in list(ledger):
                if ledger[ident].get('expires_at',0)<=clock:del ledger[ident]
            for entry in pool.get('entries',[]):
                if usable(entry):return reserve(entry)
            interval=max(MIN_EXTRACTION_INTERVAL_SECONDS,float(config.get('min_extraction_seconds',1.2)))
            retry=max(RATE_LIMIT_RETRY_SECONDS,float(config.get('rate_limit_retry_seconds',2)))
            delay=interval-(clock-pool.get('last_extraction',0))
            if delay>0:time.sleep(delay)
            pool['last_extraction']=time.time();atomic(path,pool)
            try:
                if fetch is None:
                    method=config.get('api_method','GET')
                    request=urllib.request.Request(config['extraction_url'],method=method,
                        headers=config.get('api_headers',{}),data=config.get('api_body','').encode() if method=='POST' else None)
                    opener=urllib.request.build_opener(urllib.request.ProxyHandler({}),NoProviderRedirect())
                    try:
                        with opener.open(request,timeout=15) as response:body=response.read(2*1024*1024+1)
                    except urllib.error.HTTPError as error:raise ProxyServiceError(error.code,'provider_http_error') from None
                    except (OSError,ValueError):raise RuntimeError('proxy_extraction_failed') from None
                else:body=fetch()
                if len(body)>2*1024*1024:raise ProxyServiceError(None,'response_too_large')
                entries,summary=parse_entries(body,allow_partial=True,config=config)
            except ProxyServiceError as error:
                pool.update(blocked_code=error.service_code if error.service_code is not None else -1,
                            blocked_reason=error.diagnostic_reason,
                            retry_after=time.time()+retry if error.service_code==429 else None)
                error.retry_after=pool['retry_after'];atomic(path,pool)
                if private==ROOT/'private':atomic(ROOT/'proxy_latest_extraction_failure.json',{'at':time.time(),'error_category':str(error),'parser_reason':error.diagnostic_reason})
                raise
            clock=time.time();unique={}
            for entry in entries:
                ident=ip_key(entry['proxy']);previous=ledger.get(ident)
                if previous and previous.get('expires_at',0)>clock:entry['expires_at']=min(entry['expires_at'],previous['expires_at'])
                entry['received_at']=clock
                if ident not in unique:unique[ident]=entry
                else:unique[ident]['expires_at']=min(unique[ident]['expires_at'],entry['expires_at'])
            pool['entries']=list(unique.values())
            for name in ('blocked_code','blocked_reason','retry_after'):pool.pop(name,None)
            if private==ROOT/'private':atomic(ROOT/'proxy_latest_extraction_status.json',dict(summary,checked_at=time.time(),shared_pool=True))
            for entry in pool['entries']:
                if usable(entry):return reserve(entry)
            atomic(path,pool)
            raise RuntimeError('proxy_no_usable_ip')
        finally:
            lock.seek(0);msvcrt.locking(lock.fileno(),msvcrt.LK_UNLCK,1)
