"""Ordinary visible-browser collection. No API interception or CAPTCHA solver."""
from __future__ import annotations
import argparse
import asyncio
import json
import os
import re
import sys
import time
from decimal import Decimal, InvalidOperation
from datetime import datetime, timedelta, timezone
from pathlib import Path
from urllib.parse import quote, urljoin, urlparse
from state import StateStore, StateError

from local_config import HERE, CODE
WORK = HERE
ROOT = HERE
LOCAL_TEMP=HERE/'runtime/tmp'
LOCAL_TEMP.mkdir(parents=True,exist_ok=True)
os.environ['TEMP']=os.environ['TMP']=str(LOCAL_TEMP)
REQUIRED = ('following_display','followers_display','total_likes_display',
            'official_douyin_id_display','ip_location_display','gender_display',
            'bio_display','verification_display')

def now(): return datetime.now(timezone.utc).isoformat()
def read(p): return json.loads(p.read_text(encoding='utf-8-sig'))
def atomic(p, value):
    p.parent.mkdir(parents=True, exist_ok=True)
    tmp=p.with_suffix(p.suffix+'.tmp')
    tmp.write_text(json.dumps(value,ensure_ascii=False,indent=2),encoding='utf-8')
    os.replace(tmp,p)

class AccessWait(Exception):
    def __init__(self, status): self.status=status

# Only rendered DOM is observed. This never reads storage, app state, cookies,
# network responses, or framework internals.
OBSERVE = r'''() => {
 const visible=e=>!!e&&e.getBoundingClientRect().width>0&&e.getBoundingClientRect().height>0&&getComputedStyle(e).visibility!=='hidden'&&getComputedStyle(e).display!=='none';
 const text=e=>e?(e.innerText||''):'';
 const walk=n=>n.nodeType===3?n.textContent:n.nodeType===1?(n.tagName==='IMG'?n.getAttribute('alt')||'':n.tagName==='BR'?'\n':Array.from(n.childNodes).map(walk).join('')):'';
 const h=document.querySelector('h1');const header=h?.parentElement?.parentElement;
 const body=document.body.innerText;
 const frames=Array.from(document.querySelectorAll('iframe')).filter(visible).map(f=>({title:f.title,src:f.getAttribute('src')}));
 const blockingFrames=frames.some(f=>/captcha|verify|验证码/i.test((f.title||'')+' '+(f.src||'')));
 const login=/登录后即可查看|请先登录|登录后查看|登录后查看更多作品|登录后即可搜索|登录后免费畅享高清视频/.test(body)||Array.from(document.querySelectorAll('input')).some(e=>visible(e)&&/手机号/.test(e.getAttribute('placeholder')||''));
 const challenge=/请完成下列验证|请选择所有符合|拖拽到这里|按住左边按钮|安全验证|完成拼图|拖动滑块/.test(body)||blockingFrames;
 const paras=header?Array.from(header.querySelectorAll('p')).filter(visible):[];
 const meta=paras.find(p=>/抖音号[：:]/.test(text(p)));
 const bioCandidates=meta?paras.slice(paras.indexOf(meta)+1).filter(p=>!p.closest('button,[role="button"]')&&!/^(加入TA的群聊|精彩直播回放|关注|私信|更多)$/.test(text(p).trim())).map(p=>({plain:text(p),with_alt:walk(p)})):[];
 const title=h?walk(h).trim():'';
 const raw=header?text(header):'';
 const candidates=Array.from(document.querySelectorAll('a[href]')).filter(a=>/^\/(video|note)\/\d+/.test(a.getAttribute('href')||'')&&a.querySelector('img')&&visible(a));
 const candidateLists=[...new Set(candidates.map(a=>a.closest('ul')).filter(Boolean))];
 const first=candidates.find(a=>{const alt=a.querySelector('img')?.alt||'';return title&&(alt.startsWith(title+'：')||alt.startsWith(title+'于'))})||(candidateLists.length===1?candidates[0]:null);
 const list=first?.closest('ul');
 const links=list?Array.from(list.querySelectorAll('a[href]')).filter(a=>/^\/(video|note)\/\d+/.test(a.getAttribute('href')||'')).map(a=>({url:a.getAttribute('href'),text:text(a),title:a.querySelector('img')?.alt||'',cover_url:a.querySelector('img')?.getAttribute('src')||'',pinned:Array.from((a.closest('li')||a).querySelectorAll('*')).some(e=>visible(e)&&e.children.length===0&&text(e).trim()==='置顶')})):[];
 const exactText=t=>Array.from(document.querySelectorAll('body *')).some(e=>visible(e)&&e.children.length===0&&text(e).trim()===t);
 const workTab=Array.from(document.querySelectorAll('[role="tab"],h2')).filter(visible).map(text).find(t=>/^作品\s*[0-9,]+(?:\.[0-9]+)?[万亿]?/.test(t));
 return {body,challenge,login,title,raw,meta:text(meta),genderIcon:!!meta&&Array.from(meta.querySelectorAll('svg')).some(visible),
   paragraphs:paras.map(p=>({plain:text(p),with_alt:walk(p)})),bioCandidates,
   headerImages:header?Array.from(header.querySelectorAll('img[alt]')).filter(visible).map(i=>({alt:i.alt,plain:text(i.parentElement),with_alt:walk(i.parentElement)})):[],
   headerLabels:header?Array.from(header.querySelectorAll('[aria-label],[title]')).filter(visible).map(e=>e.getAttribute('aria-label')||e.getAttribute('title')):[],
   declared:workTab?.match(/^作品\s*([0-9,]+(?:\.[0-9]+)?[万亿]?)/)?.[1]||null,links,end:exactText('暂时没有更多了'),
   empty:['暂无作品','暂无内容','该账号还未发布过作品'].find(exactText)||null};
}'''

def exact_id(meta):
    m=re.search(r'抖音号[：:]\s*([^\s]+)',meta)
    return m.group(1) if m else None

def parse_visible_works_count(value):
    """Parse only the current visible works label for the <3,000-work policy."""
    if not isinstance(value,str):return None
    match=re.fullmatch(r'\s*([0-9][0-9,]*(?:\.[0-9]+)?)\s*([万亿]?)\s*',value)
    if not match:return None
    try:number=Decimal(match.group(1).replace(',',''))
    except InvalidOperation:return None
    return number*{'':Decimal(1),'万':Decimal(10_000),'亿':Decimal(100_000_000)}[match.group(2)]

def require_profile_url(url):
    parsed=urlparse(url)
    if parsed.scheme!='https' or parsed.hostname!='www.douyin.com' or parsed.username or parsed.password or parsed.port or not re.fullmatch(r'/user/[^/]+/?',parsed.path):
        raise ValueError('Current page is not an evidenced official profile; stop this route before writing')

def profile_payload(data, identifier, url, observed_at):
    raw=data['raw']; lines=[s.strip() for s in raw.splitlines() if s.strip()]
    values={'nickname_display':data['title'],'official_douyin_id_display':exact_id(data['meta'])}
    for label,key in [('关注','following_display'),('粉丝','followers_display'),('获赞','total_likes_display')]:
        try:
            index=lines.index(label); value=lines[index+1]
        except (ValueError,IndexError): raise ValueError('Profile statistics not loaded')
        if not re.fullmatch(r'[0-9,.]+[万亿]?',value): raise ValueError('Invalid visible statistic')
        values[key]=value
    ip=re.search(r'IP属地[：:]\s*([^\n]+)',data['meta'])
    values['ip_location_display']=ip.group(1).strip() if ip else None
    g=re.search(r'(?:^|\n)(男|女)(?:\n|$)',data['meta'])
    values['gender_display']=g.group(1) if g else None
    # A visual icon must be reviewed from its saved screenshot; never equate an
    # unlabeled icon with not_displayed or infer from names, portraits or bios.
    visual_pending=bool(data['genderIcon'] and not g)
    # The same visible bio can occur in preview and popover. Rebuild once from
    # original DOM text and preserve only observed image alt strings.
    rebuilt=raw
    for p in sorted({(p['plain'],p['with_alt']) for p in data['headerImages'] if p['plain']},key=lambda x:-len(x[0])):
        rebuilt=rebuilt.replace(p[0],p[1],1)
    if '\n更多\n\n' in raw:
        bio=raw.split('\n更多\n\n',1)[1]
        for p in data['paragraphs']:
            if p['plain'] and p['plain'] in bio: bio=bio.replace(p['plain'],p['with_alt'],1)
        bio=bio.split('\n\n加入TA的群聊',1)[0].strip()
        rebuilt=raw.split('\n更多\n\n',1)[0]+'\n更多\n\n'+bio
    else:
        sections=rebuilt.split('\n\n')
        bio=sections[2] if len(sections)>2 else ''
        bio=bio.split('\n加入TA的群聊',1)[0].split('\n精彩直播回放',1)[0].strip()
    candidates=list(dict.fromkeys(p['with_alt'].strip() for p in data.get('bioCandidates',[]) if p['with_alt'].strip()))
    full_candidates=[p for p in candidates if not re.search(r'(?:\.\.\.|…)\s*(?:更多)?$',p)]
    bio_pending=False
    if full_candidates:
        # Nested paragraph duplicates may contain the same full text. Distinct
        # unrelated candidates need review instead of silently choosing one.
        longest=max(full_candidates,key=len)
        if all(p in longest for p in full_candidates):bio=longest
        else:bio_pending=True
    elif candidates:bio_pending=True
    elif bio:bio_pending=True
    values['bio_display']=bio or None
    verification=None
    if '认证徽章' in lines:
        i=lines.index('认证徽章')
        if i+1<len(lines) and lines[i+1] not in ('关注','粉丝','获赞'): verification=lines[i+1]
    values['verification_display']=verification
    verification_pending=not verification and any('认证' in (s or '') for s in data.get('headerLabels',[]))
    meta_lines=[s.strip() for s in data['meta'].splitlines() if s.strip()]
    tags=[s for s in meta_lines if not re.match(r'抖音号[：:]|IP属地[：:]',s) and s not in ('男','女')]
    statuses={k:'observed' if values.get(k) not in (None,'') else 'not_displayed' for k in REQUIRED}
    if visual_pending: statuses['gender_display']='pending_visual_review'
    if bio_pending:statuses['bio_display']='pending_layout_review'
    if verification_pending:statuses['verification_display']='pending_layout_review'
    return {'douyin_id':identifier,'profile_url':url,'observed_at':observed_at,'identity_verified':True,
            'fields':values,'field_status':statuses,'other_tags':tags,'raw_header_text':rebuilt,
            'raw_header_text_dom_original':raw,'visual_review_pending':visual_pending,
            'profile_review_pending':any(v.startswith('pending') for v in statuses.values())}

class Runner:
    def __init__(self,args):
        self.args=args; self.store=StateStore(HERE/'runtime',max_workers=args.tabs)
        self.pages={};self.page_accounts={};self.parked={};self.stop=asyncio.Event();self.started=now()
        self.pid_lock=None;self.login_rechecks=set()

    def bootstrap(self):
        rows=read(WORK/'creator_queue.json'); self.store.seed_queue(rows)
        known={d['douyin_id']:d for d in (read(p) for p in (WORK/'creator_profile_observations').glob('*.json')) if isinstance(d,dict) and d.get('fields')}
        for identifier,observation in known.items():
            p=WORK/f'profile_{identifier}.json'
            if p.exists():
                d=read(p)
                if d.get('list_end_reached'):
                    observation={**observation,'history_end_evidence':{
                        'visible':True,'marker_text':'暂时没有更多了',
                        'url':observation['profile_url'],'observed_at':d['collected_at'],
                        'source':'previously_verified_local_directory_end_flag',
                        'source_file':str(p),'directory_profile_url':d['profile_url']}}
                self.store.import_verified_profile(identifier,observation,observation['profile_url'],identifier,identifier,history_end=bool(d.get('list_end_reached')))
        # Access restrictions travel with the account. A new worker never
        # re-searches a blocked account on another tab or browser.
        checks={x['douyin_id']:x for x in read(WORK/'discovery_identity_checks.json')}
        for task in self.store.list_tasks():
            c=checks.get(task['douyin_id'],{})
            if task['status']=='pending' and c.get('status')=='waiting_user_verification':
                self.store.pause_access(task['douyin_id'],'waiting_verification',c.get('reason','existing access review pending'))
            elif task['status']=='pending' and c.get('retry_after'):
                self.store.defer_pending(task['task_id'],c['retry_after'],'existing identity cooldown')

    async def observe(self,page):
        data=await page.evaluate(OBSERVE)
        if data['challenge']: raise AccessWait('waiting_verification')
        if data['login']: raise AccessWait('waiting_login')
        return data

    @staticmethod
    def safe_resume_url(url):
        """Keep only a visible route; discard userinfo, query, and fragment."""
        parsed=urlparse(str(url or ''))
        if parsed.scheme in ('http','https') and parsed.hostname:
            return f'{parsed.scheme}://{parsed.hostname}{parsed.path}'
        if parsed.scheme=='about' and parsed.path=='blank':return 'about:blank'
        return None

    @staticmethod
    def resume_identity_candidate(data,identifier,url):
        """Accept only an exact visible ID on its official profile/search route."""
        parsed=urlparse(str(url or ''))
        if (parsed.scheme!='https' or parsed.hostname!='www.douyin.com'
                or parsed.username or parsed.password or parsed.port):return (False,None)
        if re.fullmatch(r'/user/[^/]+/?',parsed.path) and exact_id(str(data.get('meta') or ''))==identifier:
            return (True,'profile_meta_id')
        search_path='/search/'+quote(identifier,safe='')
        if parsed.path==search_path:
            pattern=r'抖音号[：:]\s*'+re.escape(identifier)+r'(?:\s|$)'
            if len(re.findall(pattern,str(data.get('body') or '')))==1:
                return (True,'search_result_exact_id')
        return (False,None)

    async def settle_resume_same_creator(self,page,identifier,seconds=8,poll_seconds=.5):
        """Boundedly sample only the current rendered DOM; never navigate or requeue."""
        seconds=min(12,max(0,float(seconds)))
        poll_seconds=min(1,max(.05,float(poll_seconds)))
        deadline=time.monotonic()+seconds
        samples=0;positive_samples=0;stable_samples=0;previous=None;last={}
        while True:
            samples+=1
            try:
                remaining=max(0,deadline-time.monotonic())
                data=await asyncio.wait_for(page.evaluate(OBSERVE),timeout=min(1,max(.05,remaining)))
                if not isinstance(data,dict):raise TypeError('visible DOM snapshot was not an object')
                gate_known=isinstance(data.get('challenge'),bool) and isinstance(data.get('login'),bool)
                challenge=bool(data.get('challenge'));login=bool(data.get('login'))
                clear=gate_known and not challenge and not login
                visible_id=exact_id(str(data.get('meta') or ''))
                current_url=self.safe_resume_url(page.url)
                candidate,kind=self.resume_identity_candidate(data,identifier,page.url) if clear else (False,None)
                key=(current_url,visible_id,kind) if candidate else None
                if candidate:
                    positive_samples+=1
                    stable_samples=stable_samples+1 if key==previous else 1
                    previous=key
                else:
                    stable_samples=0;previous=None
                confirmed=stable_samples>=2
                reason=('confirmed_stable_exact_identity' if confirmed else
                        'positive_identity_not_stable' if candidate else
                        'access_gate_still_visible' if challenge or login else
                        'access_state_not_confirmed' if not gate_known else 'exact_identity_not_confirmed')
                last={'current_url':current_url,'visible_id':visible_id,
                      'no_access_gate':clear,'challenge_gate_visible':challenge,
                      'login_gate_visible':login if gate_known else None,'identity_evidence':kind,
                      'confirmed':confirmed,'reason':reason}
            except Exception as error:
                previous=None;stable_samples=0
                last={'current_url':self.safe_resume_url(getattr(page,'url',None)),
                      'visible_id':None,'no_access_gate':None,
                      'challenge_gate_visible':None,'login_gate_visible':None,
                      'identity_evidence':None,'confirmed':False,
                      'reason':'visible_dom_observation_failed',
                      'observation_error_type':type(error).__name__}
            if last.get('confirmed') or time.monotonic()>=deadline:break
            await asyncio.sleep(min(max(0,poll_seconds),max(0,deadline-time.monotonic())))
        if not last.get('confirmed') and last.get('reason')=='positive_identity_not_stable':
            last['reason']='positive_identity_not_stable_at_timeout'
        last.update({'sample_count':samples,'positive_sample_count':positive_samples,
                     'stable_positive_sample_count':stable_samples,
                     'settle_budget_seconds':seconds,'poll_interval_seconds':poll_seconds})
        return last

    async def capture_resume_screenshot(self,page,identifier,evidence):
        """Save a masked viewport image for local review without reading form values."""
        try:
            current=await asyncio.wait_for(page.evaluate(OBSERVE),timeout=1)
        except Exception:
            return {'screenshot_path':None,'screenshot_status':'skipped_dom_unavailable'}
        if (not isinstance(current,dict)
                or not isinstance(current.get('challenge'),bool)
                or not isinstance(current.get('login'),bool)):
            return {'screenshot_path':None,'screenshot_status':'skipped_access_state_unknown'}
        if current.get('login') or evidence.get('login_gate_visible'):
            return {'screenshot_path':None,'screenshot_status':'skipped_login_gate'}
        stamp=datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%S.%fZ')
        safe_identifier=re.sub(r'[^A-Za-z0-9_-]','_',str(identifier))
        path=HERE/'runtime/screenshots'/f'resume_{safe_identifier}_{stamp}.png'
        path.parent.mkdir(parents=True,exist_ok=True)
        try:
            masks=[page.locator(selector) for selector in (
                'input:visible','textarea:visible','select:visible',
                '[contenteditable="true"]:visible','[role="textbox"]:visible')]
            await asyncio.wait_for(page.screenshot(path=str(path),full_page=False,mask=masks),timeout=3)
        except Exception:
            return {'screenshot_path':None,'screenshot_status':'capture_or_masking_failed'}
        return {'screenshot_path':str(path),'screenshot_status':'saved_with_visible_fields_masked'}

    async def settle(self,page,predicate,seconds=12):
        deadline=time.monotonic()+seconds
        while True:
            d=await self.observe(page)
            if predicate(d):return d
            if time.monotonic()>=deadline:raise TimeoutError('Visible page did not settle')
            await asyncio.sleep(.6)

    async def exact_profile(self,page,identifier):
        await page.goto('https://www.douyin.com/search/'+quote(identifier,safe='')+'?type=user',wait_until='domcontentloaded')
        await self.settle(page,lambda d: bool(re.search(r'抖音号\s*[：:]\s*'+re.escape(identifier)+r'(?:\s|$)',d['body'])))
        # Fresh visible-state access guard immediately before selecting result.
        await self.observe(page)
        matches=page.get_by_role('link').filter(has_text=re.compile(r'抖音号\s*[：:]\s*'+re.escape(identifier)+r'(?:\s|$)'))
        if await matches.count()!=1:raise ValueError('Official search did not return one exact ID')
        evidence={'observed_at':now(),'search_url':page.url,'douyin_id':identifier,'text':await matches.inner_text(),'profile_url':urljoin(page.url,await matches.get_attribute('href'))}
        atomic(HERE/'runtime/search'/f'{identifier}.json',evidence)
        await self.observe(page)
        await page.goto(evidence['profile_url'],wait_until='domcontentloaded')
        d=await self.settle(page,lambda d:exact_id(d['meta'])==identifier and all(x in d['raw'] for x in ('关注','粉丝','获赞')))
        return d

    async def profile(self,page,task,worker):
        identifier=task['douyin_id']; d=await self.exact_profile(page,identifier)
        if not self.store.confirm_identity(identifier,worker,identifier,exact_id(d['meta']),page.url):raise ValueError('Exact identity mismatch')
        more=page.get_by_text('更多',exact=True)
        if await more.count()==1 and await more.is_visible():
            before=d['raw'];await more.click()
            d=await self.settle(page,lambda x:x['raw']!=before and bool(x.get('bioCandidates')))
        await self.settle(page,lambda x:bool(re.search(r'关注\s*\n\s*[0-9]',x['raw'])))
        d=await self.observe(page); payload=profile_payload(d,identifier,page.url,now())
        shot=HERE/'runtime/screenshots'/f'{identifier}.png';shot.parent.mkdir(parents=True,exist_ok=True)
        await page.screenshot(path=str(shot),full_page=False)
        payload['screenshot_path']=str(shot)
        atomic(HERE/'runtime/observations'/f'{identifier}.json',payload)
        d=await self.settle(page,lambda x:bool(x['links'] or x['end'] or x['empty']))
        for link in d['links']:link['url']=urljoin('https://www.douyin.com',link['url'])
        self.write_directory(identifier,d,page.url)
        if payload['profile_review_pending']:
            self.store.release(task['task_id'],worker,'error',page.url,'public field requires screenshot/layout review; field remains pending')
            atomic(HERE/'runtime/review_queue'/f'{identifier}.json',payload)
        else:
            self.store.complete_profile(task['task_id'],worker,payload,page.url)
            # Compatible, validated observations only. The existing metadata/
            # comment scheduler continues to consume ordinary profile files.
            atomic(WORK/'creator_profile_observations'/f'{identifier}.json',payload)
        self.pages[identifier]=page
        self.page_accounts[id(page)]=identifier

    async def history(self,page,task,worker):
        identifier=task['douyin_id']
        if self.page_accounts.get(id(page)) != identifier:
            url=task.get('profile_url') or task.get('history_url')
            if not url:raise ValueError('No evidenced profile URL')
            await page.goto(url,wait_until='domcontentloaded')
            self.page_accounts[id(page)]=identifier
        started=time.monotonic();prior_count=-1;stagnant=0
        while time.monotonic()-started<60:
            d=await self.settle(page,lambda d:exact_id(d['meta'])==identifier and bool(d['links'] or d['end'] or d['empty']))
            require_profile_url(page.url)
            if exact_id(d['meta'])!=identifier:raise ValueError('History profile ID mismatch')
            for link in d['links']:
                link['url']=urljoin('https://www.douyin.com',link['url'])
                self.store.save_work(task['task_id'],worker,link['url'],link)
            self.write_directory(identifier,d,page.url)
            self.store.renew_lease(task['task_id'],worker)
            if d['end']:
                self.store.complete_history(task['task_id'],worker,True,'暂时没有更多了',page.url,{'observed_at':now()});return
            if d['empty'] and not d['links'] and d['declared']=='0':
                self.store.mark_history_empty(task['task_id'],worker,d['empty'],0,page.url);return
            visible_count=parse_visible_works_count(d.get('declared'))
            if visible_count is None:
                self.store.release(task['task_id'],worker,'cooldown',page.url,
                    'current visible works count missing or unparseable; no normal history scrolling',
                    datetime.now(timezone.utc)+timedelta(seconds=1200));return
            if visible_count>=3000:
                self.store.release(task['task_id'],worker,'cooldown',page.url,
                    'current visible works count is at least 3000; annual date-filter route is not yet validated',
                    datetime.now(timezone.utc)+timedelta(seconds=1200));return
            count=len(d['links']);stagnant=stagnant+1 if count==prior_count else 0;prior_count=count
            if stagnant>=3:break
            if not d['links']:break
            href=d['links'][-1]['url'].replace('https://www.douyin.com','')
            last=page.locator('a[href='+json.dumps(href)+']').last
            await last.scroll_into_view_if_needed()
            await self.observe(page)
            require_profile_url(page.url)
            bounds=await last.bounding_box()
            if bounds:
                await page.mouse.move(bounds['x']+bounds['width']/2,bounds['y']+min(bounds['height']/2,100))
                await page.mouse.wheel(0,850)
                await self.observe(page)
            await asyncio.sleep(.6)
        reason='stagnant visible list; no actual end marker' if stagnant>=3 else 'bounded history checkpoint; no actual end marker'
        self.store.release(task['task_id'],worker,'cooldown',page.url,reason,datetime.now(timezone.utc)+timedelta(seconds=1200 if stagnant>=3 else 20))
        self.pages[identifier]=page

    def write_directory(self,identifier,data,url):
        require_profile_url(url)
        path=WORK/f'profile_{identifier}.json';prior=read(path) if path.exists() else {}
        # Never reuse a stale declaration when the current public page omits it.
        declaration=data.get('declared')
        if declaration is None:raise ValueError('Missing visible works declaration')
        result={**prior,'douyin_id':identifier,'nickname':data['title'],'profile_url':url,
                'declared_works':int(declaration) if str(declaration).isdigit() else declaration,
                'collected_at':now(),'list_end_reached':bool(prior.get('list_end_reached') or data['end']),
                'latest_scan_end_reached':data['end']}
        for field,kind in [('videos','video'),('notes','note')]:
            merged={StateStore.work_identity(x['url'])[1]:x for x in prior.get(field,[])}
            for x in data['links']:
                k,i=StateStore.work_identity(x['url'])
                if k==kind:merged[i]=x
            result[field]=list(merged.values())
        atomic(path,result)

    async def search_timeout_allows_other_tasks(self,page,identifier,error):
        """Recheck a failed ordinary search without resolving its creator.

        A fresh access requirement always raises AccessWait. Only the same
        official search route and an observed search timeout/no-unique-result
        error permit this page to continue with other queued creators.
        """
        ordinary=(isinstance(error,TimeoutError) or type(error).__name__=='TimeoutError'
                  or isinstance(error,ValueError) and str(error)=='Official search did not return one exact ID')
        if not ordinary:return False
        data=await self.observe(page)
        route=urlparse(page.url)
        allowed=(route.scheme=='https' and route.netloc=='www.douyin.com'
                 and route.path=='/search/'+quote(identifier,safe='')
                 and bool(str(data.get('body') or '').strip()))
        atomic(HERE/'runtime/errors'/f'{identifier}_queue_continuation.json',{
            'at':now(),'douyin_id':identifier,'url':page.url,'error_type':type(error).__name__,
            'may_continue_other_tasks':allowed,'original_creator_resolved':False,
        })
        return allowed

    async def worker(self,number,context,page=None,skip_login_recheck=False):
        worker=f'ui-{number}'
        if page is None:page=context.pages[0] if number==0 and context.pages and context.pages[0].url=='about:blank' else await context.new_page()
        held=None
        # Only after the human explicitly reports login completion, recheck
        # previously parked login pages in the same persistent browser session.
        # Verification waits are excluded and are never reset by this option.
        if self.args.recheck_login and not skip_login_recheck:
            lane='profile' if number==0 else 'history'
            previous=next((t for t in self.store.list_tasks() if t['lane']==lane and t['status']=='waiting_login' and t.get('last_url') and t['douyin_id'] not in self.login_rechecks),None)
            if previous:
                identifier=previous['douyin_id'];self.login_rechecks.add(identifier)
                try:
                    await page.goto(previous['last_url'],wait_until='domcontentloaded')
                    data=await self.settle(page,lambda d:exact_id(d['meta'])==identifier or bool(re.search(r'抖音号\s*[：:]\s*'+re.escape(identifier)+r'(?:\s|$)',d['body'])))
                    self.store.requeue_task(previous['task_id'],resolution_confirmed=True);held=identifier
                except AccessWait as error:
                    self.store.pause_access(identifier,error.status,'Same-session recheck after explicit human login completion still requires access')
                    shot=HERE/'runtime/screenshots'/f'blocked_{identifier}.png';shot.parent.mkdir(parents=True,exist_ok=True);await page.screenshot(path=str(shot))
                    self.parked[worker]={'page':page,'task':previous,'status':error.status,'number':number,
                                        'url_at_park':self.safe_resume_url(page.url)};return
                except Exception as error:
                    atomic(HERE/'runtime/errors'/f'{identifier}_login_recheck.json',{'at':now(),'error_type':type(error).__name__,'message':str(error)[:200]})
                    # An exact-ID search timeout is not a current CAPTCHA or
                    # login observation. Keep that account unresolved, but do
                    # not park the whole worker when its last DOM is public.
                    try:may_continue=await self.search_timeout_allows_other_tasks(page,identifier,error)
                    except AccessWait as access:
                        self.store.pause_access(identifier,access.status,'Fresh access requirement after recheck timeout')
                        self.parked[worker]={'page':page,'task':previous,'status':access.status,'number':number,
                                            'url_at_park':self.safe_resume_url(page.url)};return
                    except Exception as observation_error:
                        self.parked[worker]={'page':page,'task':previous,'status':'error','number':number,
                                            'url_at_park':self.safe_resume_url(page.url),
                                            'reason':'Fresh search observation failed: '+type(observation_error).__name__};return
                    if not may_continue:
                        self.parked[worker]={'page':page,'task':previous,'status':'error','number':number,
                                            'url_at_park':self.safe_resume_url(page.url),
                                            'reason':'Search timeout continuation requires a fresh ordinary official search page'};return
                    held=None
        while not self.stop.is_set():
            # One profile worker and two history workers. History workers keep
            # their current account loaded across bounded lease checkpoints.
            order=('profile',) if number==0 else ('history',)
            task=self.store.claim_next(worker,lane_order=order,lease_seconds=180,prefer_creator=held)
            if not task:await asyncio.sleep(2);continue
            try:
                # Reuse a loaded page only on its owning worker. Never let two
                # asynchronous workers interact with one page at the same time.
                if task['lane']=='profile':await self.profile(page,task,worker)
                else:await self.history(page,task,worker)
            except AccessWait as e:
                self.store.release(task['task_id'],worker,e.status,page.url,'visible access requirement; no automated verification input')
                shot=HERE/'runtime/screenshots'/f'blocked_{task["douyin_id"]}.png';shot.parent.mkdir(parents=True,exist_ok=True)
                await page.screenshot(path=str(shot))
                self.parked[worker]={'page':page,'task':task,'status':e.status,'number':number,
                                     'url_at_park':self.safe_resume_url(page.url)}
                # Preserve the restricted page and stop this worker. No new tab
                # or alternate browser is opened to retry that account.
                break
            except Exception as e:
                atomic(HERE/'runtime/errors'/f'{task["douyin_id"]}_{task["lane"]}.json',{'at':now(),'douyin_id':task['douyin_id'],'lane':task['lane'],'url':page.url,'error_type':type(e).__name__,'message':str(e)[:300]})
                current=self.store.get_task(task['task_id'])
                # A normal timeout can race with a newly displayed access
                # prompt. Recheck before navigating this page to another task.
                try:await self.observe(page)
                except AccessWait as access:
                    if current and current['status']=='running':
                        self.store.release(task['task_id'],worker,access.status,page.url,'Fresh access requirement after ordinary page error')
                    else:self.store.pause_access(task['douyin_id'],access.status,'Fresh access requirement after ordinary page error')
                    self.parked[worker]={'page':page,'task':task,'status':access.status,'number':number,
                                         'url_at_park':self.safe_resume_url(page.url)};break
                except Exception as observation_error:
                    if current and current['status']=='running':
                        self.store.release(task['task_id'],worker,'cooldown',page.url,'Fresh observation failed: '+type(observation_error).__name__,datetime.now(timezone.utc)+timedelta(minutes=20))
                    self.parked[worker]={'page':page,'task':task,'status':'error','number':number,
                                         'url_at_park':self.safe_resume_url(page.url)};break
                if current and current['status']=='running':
                    self.store.release(task['task_id'],worker,'cooldown',page.url,type(e).__name__+': '+str(e)[:240],datetime.now(timezone.utc)+timedelta(minutes=20))
            current=self.store.get_task(task['task_id'])
            held=task['douyin_id'] if task['lane']=='history' and current and current['status']=='cooldown' and 'bounded history' in (current.get('last_error') or '') else None
            self.write_status()

    def write_status(self):
        tasks=self.store.list_tasks();counts={}
        for t in tasks:counts[(t['lane'],t['status'])]=counts.get((t['lane'],t['status']),0)+1
        atomic(HERE/'runtime/progress.json',{'updated_at':now(),'started_at':self.started,'pid':os.getpid(),
            'state':'stopped' if self.stop.is_set() else 'running' if len(self.parked)<self.args.tabs else 'waiting_user_access',
            'tabs':self.args.tabs,'parked_workers':list(self.parked),'counts':{a+':'+b:v for (a,b),v in counts.items()},
            'captcha_auto_solve':False,'existing_metadata_comments_pipeline_changed':False})

    async def continue_other_parked_worker(self,worker):
        parked=self.parked.get(worker)
        if not parked:raise ValueError('Worker is not parked; duplicate continuation refused')
        if parked['status']=='waiting_verification':
            raise ValueError('A CAPTCHA-parked page cannot be repurposed by queue continuation')
        identifier=parked['task']['douyin_id']
        if not await self.search_timeout_allows_other_tasks(parked['page'],identifier,TimeoutError('ordinary search recheck')):
            raise ValueError('No fresh ordinary official search page for queue continuation')
        # No requeue/identity update: the original creator remains unresolved.
        # Reuse the owned page and skip login bootstrap; create no browser tab.
        self.parked.pop(worker)
        asyncio.create_task(self.worker(parked['number'],self.context,parked['page'],skip_login_recheck=True))

    async def resume_same_creator(self,worker,parked,seconds=8,poll_seconds=.5):
        """Recheck a manually resolved page in place; unresolved positives stay parked."""
        task=parked['task'];identifier=task['douyin_id'];page=parked['page']
        if parked.get('status') not in ('waiting_verification','waiting_login'):
            return {'resumed':False,'original_creator_resolved':False,
                    'reason':'parked_task_is_not_waiting_for_manual_access'}
        decision=await self.settle_resume_same_creator(page,identifier,seconds,poll_seconds)
        screenshot=await self.capture_resume_screenshot(page,identifier,decision)
        final_confirmed=False;final_error_type=None
        if decision.get('confirmed'):
            try:
                final=await asyncio.wait_for(page.evaluate(OBSERVE),timeout=1)
                final_gate_known=(isinstance(final,dict)
                                  and isinstance(final.get('challenge'),bool)
                                  and isinstance(final.get('login'),bool))
                final_clear=final_gate_known and not final.get('challenge') and not final.get('login')
                final_candidate,final_kind=self.resume_identity_candidate(final,identifier,page.url) if final_clear else (False,None)
                final_id=exact_id(str(final.get('meta') or '')) if isinstance(final,dict) else None
                final_url=self.safe_resume_url(page.url)
                final_confirmed=(final_candidate and final_url==decision.get('current_url')
                                 and final_id==decision.get('visible_id')
                                 and final_kind==decision.get('identity_evidence'))
                decision['final_no_access_gate']=final_clear
                decision['final_visible_id']=final_id
                decision['final_current_url']=final_url
            except Exception as error:
                final_error_type=type(error).__name__
                decision['final_no_access_gate']=None
                decision['final_visible_id']=None
                decision['final_current_url']=self.safe_resume_url(getattr(page,'url',None))
            decision['final_observation_error_type']=final_error_type
            decision['final_confirmation']=bool(final_confirmed)
            if not final_confirmed:
                decision['confirmed']=False
                decision['reason']='identity_changed_or_unconfirmed_on_final_check'
        timestamp=datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%S.%fZ')
        diagnostic={
            'observed_at':now(),'task_id':task['task_id'],'douyin_id':identifier,
            'worker_id':worker,'parked_status':parked.get('status'),
            'url_at_park':self.safe_resume_url(parked.get('url_at_park')),
            'url_redaction_policy':'scheme, hostname, and path only; userinfo, port, query, and fragment omitted',
            'navigation_performed':False,
            **decision,**screenshot,
        }
        safe_identifier=re.sub(r'[^A-Za-z0-9_-]','_',str(identifier))
        diagnostic_path=HERE/'runtime/resume_diagnostics'/f'{safe_identifier}_{timestamp}.json'
        atomic(diagnostic_path,diagnostic)
        outcome={'resumed':False,'original_creator_resolved':False,
                 'reason':decision.get('reason'),'diagnostic_path':str(diagnostic_path)}
        if not decision.get('confirmed'):
            return outcome
        self.store.requeue_task(task['task_id'],resolution_confirmed=True)
        self.parked.pop(worker,None)
        asyncio.create_task(self.worker(parked['number'],self.context,page))
        outcome.update({'resumed':True,'original_creator_resolved':True,
                        'reason':'stable_exact_identity_confirmed'})
        return outcome

    async def run(self):
        import msvcrt
        lock=HERE/'runtime/runner.lock';lock.parent.mkdir(parents=True,exist_ok=True)
        self.pid_lock=lock.open('a+b');self.pid_lock.seek(0)
        msvcrt.locking(self.pid_lock.fileno(),msvcrt.LK_NBLCK,1)
        atomic(HERE/'runtime/process.json',{'pid':os.getpid(),'started_at':self.started})
        from playwright.async_api import async_playwright
        self.bootstrap()
        async with async_playwright() as p:
            context=await p.chromium.launch_persistent_context(str(self.args.browser_profile),channel='msedge',headless=False,viewport={'width':1280,'height':900})
            self.context=context
            monitor=asyncio.create_task(self.monitor())
            await asyncio.gather(*(self.worker(i,context) for i in range(self.args.tabs)))
            self.write_status()
            # Human access steps can be completed in the preserved normal UI.
            # Do not clear blocked tasks automatically based on a vanished frame.
            while not self.stop.is_set():await asyncio.sleep(10);self.write_status()

    async def monitor(self):
        while not self.stop.is_set():
            self.write_status()
            if (HERE/'runtime/STOP').exists():self.stop.set()
            request=HERE/'runtime/resume_request.json'
            if request.exists():
                command=read(request);request.unlink()
                identifier=command.get('douyin_id');outcome={'at':now(),'douyin_id':identifier,'resumed':False}
                for worker,parked in list(self.parked.items()):
                    if parked['task']['douyin_id']!=identifier:continue
                    try:
                        mode=command.get('mode','resume_same_creator')
                        if mode=='continue_other_unrestricted_tasks':
                            await self.continue_other_parked_worker(worker)
                            outcome['continued_other_tasks']=True
                            outcome['original_creator_resolved']=False
                            continue
                        if mode!='resume_same_creator':raise ValueError('Unknown resume action')
                        outcome.update(await self.resume_same_creator(worker,parked))
                    except Exception as e:
                        # Keep diagnostics to an error class; exception text can
                        # contain user-entered or query-string data.
                        outcome['reason']='resume_diagnostic_failed:'+type(e).__name__
                atomic(HERE/'runtime/resume_result.json',outcome)
            await asyncio.sleep(5)

def main():
    ap=argparse.ArgumentParser();ap.add_argument('--run',action='store_true');ap.add_argument('--tabs',type=int,default=3,choices=range(1,4));ap.add_argument('--preflight',action='store_true');ap.add_argument('--seed-only',action='store_true');actions=ap.add_mutually_exclusive_group();actions.add_argument('--resume');actions.add_argument('--continue-queue');ap.add_argument('--recheck-login',action='store_true');ap.add_argument('--browser-profile',type=Path,default=HERE/'runtime/browser_profile');args=ap.parse_args()
    if args.continue_queue:
        atomic(HERE/'runtime/resume_request.json',{'douyin_id':args.continue_queue,'mode':'continue_other_unrestricted_tasks','requested_at':now()});print('Other-task continuation queued; fresh unrestricted official search required; original creator remains unresolved.');return
    if args.resume:
        atomic(HERE/'runtime/resume_request.json',{'douyin_id':args.resume,'requested_at':now()});print('Manual access recheck queued; positive exact-ID evidence required.');return
    if args.seed_only:
        r=Runner(args);r.bootstrap();r.store.export_json();print(json.dumps({'seeded':True,'network_requests':0,'tasks':len(r.store.list_tasks())}));return
    if not args.run:
        print(json.dumps({'mode':'preflight','network_requests':0,'queue_exists':(WORK/'creator_queue.json').exists(),'tabs':args.tabs,'ready_for_live_validation':True,'live_validation_completed':False}));return
    asyncio.run(Runner(args).run())
