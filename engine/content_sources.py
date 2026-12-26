"""Keep list membership separate from the video's real author."""
import re,time,sqlite3
from local_config import HERE,read
LABELS={'works':'作品','recommended':'推荐','likes':'喜欢','favorites':'收藏','direct':'视频链接'}

def saved_ids(store,identifier,source,p=None):
    from app_policy import policy,video_in_range,saved_video_date
    p=p or policy();source_schema(store.db)
    return {r[0] for r in store.db.execute('SELECT work FROM member_sources WHERE author=? AND source=?',(identifier,source)) if video_in_range(saved_video_date(r[0]),p) is True}

def source_schema(db):
    db.execute('CREATE TABLE IF NOT EXISTS member_sources(author TEXT,work TEXT,source TEXT,PRIMARY KEY(author,work,source))')
    # Legacy memberships were exclusively works. Migrate once, never relabel new likes.
    db.execute('CREATE TABLE IF NOT EXISTS source_migrations(id INTEGER PRIMARY KEY)')
    if not db.execute('SELECT 1 FROM source_migrations WHERE id=1').fetchone():
        db.execute("INSERT OR IGNORE INTO member_sources SELECT author,work,'works' FROM members")
        db.execute('INSERT INTO source_migrations VALUES(1)')
    db.commit()

async def activate(page,source,identifier,runtime):
    """Require visible activation evidence before attributing any list items."""
    if source=='favorites':raise ValueError('收藏采集已移除，请选择作品、推荐或喜欢')
    name=LABELS[source]
    if await selected(page,name):return
    candidates=page.locator('[role="tab"],h2:not([role="tab"] h2)').filter(has_text=re.compile('^'+name+r'\s*(?:[\d,.万亿]+)?$'))
    visible=[]
    for i in range(await candidates.count()):
        candidate=candidates.nth(i)
        if await candidate.is_visible():visible.append(candidate)
    if len(visible)>1:
        counted=[candidate for candidate in visible if re.fullmatch(name+r'\s*[\d,.万亿]+',(await candidate.inner_text()).strip())]
        if len(counted)==1:visible=counted
    if len(visible)!=1:raise ValueError(name+'列表不可访问或入口不明确，请检查页面公开权限')
    await visible[0].click()
    import asyncio
    for _ in range(30):
        if await selected(page,name):return
        await asyncio.sleep(.25)
    raise ValueError('无法确认已切换到'+name+'列表，已保留进度')

SOURCE_SELECTED=r'''name=>{
      const visible=e=>!!(e.getBoundingClientRect().width&&e.getBoundingClientRect().height);
      let tabs=[...document.querySelectorAll('[role="tab"],h2:not([role="tab"] h2)')].filter(e=>visible(e)&&new RegExp('^'+name+'\\s*(?:[\\d,.万亿]+)?$').test((e.innerText||'').trim()));
      if(tabs.length>1){const counted=tabs.filter(e=>new RegExp('^'+name+'\\s*[\\d,.万亿]+$').test((e.innerText||'').trim()));if(counted.length===1)tabs=counted;}
      return tabs.length===1&&[tabs[0],tabs[0].parentElement].some(e=>e&&(e.getAttribute('aria-selected')==='true'||e.getAttribute('data-state')==='active'||/(^|[-_\s])(active|selected)([-_\s]|$)/i.test(e.className||'')));
    }'''

async def selected(page,name):
    return await page.evaluate(SOURCE_SELECTED,name)

def membership_ids(source):
    from local_config import lanes
    out=set()
    for lane in lanes():
        path=HERE/lane['id']/'collection.sqlite3'
        if not path.exists():continue
        with sqlite3.connect('file:'+str(path)+'?mode=ro',uri=True) as db:
            exists=db.execute("SELECT 1 FROM sqlite_master WHERE name='member_sources'").fetchone()
            if exists:out.update(r[0] for r in db.execute("SELECT m.work FROM member_sources m JOIN authors a ON a.id=m.author WHERE m.source=? AND a.state!='assigned_elsewhere'",(source,)))
            elif source=='works':out.update(r[0] for r in db.execute("SELECT m.work FROM members m JOIN authors a ON a.id=m.author WHERE a.state!='assigned_elsewhere'"))
    # Older versions may have published directories without the lane DB copy.
    from panel_operations import ownership_ids
    owned=ownership_ids()
    for path in HERE.glob('profile_*.json'):
        data=read(path)
        if data.get('douyin_id') not in owned:continue
        for item in data.get('videos',[])+data.get('notes',[]):
            if source in item.get('collection_sources',['works']):
                match=re.fullmatch(r'https://www\.douyin\.com/(?:video|note)/(\d+)/?',item.get('url',''))
                if match:out.add(match[1])
    return out

def lane_video_counts(db,source,author=None):
    table='member_sources' if db.execute("SELECT 1 FROM sqlite_master WHERE name='member_sources'").fetchone() else 'members'
    if table=='members' and source!='works':return 0,0
    clause=' AND m.source=?' if table=='member_sources' else '';params=[source] if clause else []
    query=f"SELECT count(DISTINCT m.work) FROM {table} m JOIN authors a ON a.id=m.author WHERE a.state!='assigned_elsewhere' AND selected_task(a.id)"+clause
    total=db.execute(query,params).fetchone()[0]
    current=db.execute(query+' AND m.author=?',params+[author]).fetchone()[0] if author else 0
    return total,current

LIST_OBSERVE=r'''()=>{
 const visible=e=>!!(e.getBoundingClientRect().width&&e.getBoundingClientRect().height)&&getComputedStyle(e).visibility!=='hidden';
 const lists=[...document.querySelectorAll('ul')].filter(e=>visible(e)&&[...e.querySelectorAll('a[href]')].some(a=>/^\/(video|note)\/\d+/.test(a.getAttribute('href')||'')&&visible(a)));
 const panels=[...document.querySelectorAll('[role="tabpanel"]')].filter(visible);
 const panel=panels.length===1?panels[0]:null;
 const candidates=panel?lists.filter(l=>panel.contains(l)):lists;
 const list=candidates.length===1?candidates[0]:null;
 const root=panel||list?.parentElement;
 const text=root?.innerText||'';
 const exact=t=>!!root&&[...root.querySelectorAll('*')].some(e=>visible(e)&&e.children.length===0&&(e.innerText||'').trim()===t);
 return {ambiguous:candidates.length>1,links:list?[...list.querySelectorAll('a[href]')].filter(a=>visible(a)&&/^\/(video|note)\/\d+/.test(a.getAttribute('href')||'')).map(a=>({url:a.getAttribute('href'),text:a.innerText,pinned:false})):[],
 end:exact('暂时没有更多了'),empty:!!panel&&['暂无内容','暂无喜欢的视频','暂无推荐的视频','暂无推荐作品','暂无收藏的视频'].some(exact),private:/喜欢列表.*私密|喜欢.*仅自己可见|推荐.*仅自己可见|收藏.*仅自己可见/.test(text)};
}'''

async def collect_list(page,store,job,source):
    from visible_jobs import observe,control_checkpoint,reload_due,ReloadRequested,report_page_state,atomic,R,timestamp,periodic_break
    from video_range import select_links,resolve_date
    from link_imports import identity_matches
    from runner import exact_id
    import asyncio
    identifier=job['id'];await control_checkpoint();await activate(page,source,identifier,R)
    last=None;changed=time.monotonic();saved=0
    while True:
        await control_checkpoint()
        changed+=await periodic_break(identifier)
        if reload_due():raise ReloadRequested()
        data=await observe(page)
        if not identity_matches(identifier,exact_id(data['meta']),page.url) or not await selected(page,LABELS[source]):raise ValueError('页面身份或视频来源发生变化，已停止采集')
        view=await page.evaluate(LIST_OBSERVE)
        notices={line.strip() for line in data.get('body','').splitlines()}
        unavailable=next((label for label in (LABELS[source]+'内容不可见',LABELS[source]+'列表不可见',LABELS[source]+'列表为私密') if label in notices),None)
        if view['private'] or unavailable:
            message=unavailable or LABELS[source]+'列表不可见'
            store.mark(identifier,'collection_review',message)
            report_page_state('needs_diagnostic',identifier,reason=message,**store.summary());return
        if not view['links'] and not view['empty']:
            atomic(R/'source_list_diagnostic.json',{'at':timestamp(),'author':identifier,'source':source,'url':page.url,'view':view,'visible_text':data.get('body','')[:12000]})
        if view['ambiguous']:raise ValueError(LABELS[source]+'列表无法明确识别，已保留进度')
        from app_policy import policy
        p=policy();saved=saved_ids(store,identifier,source,p)
        remaining=max(0,p['video_limit']-len(saved)) if p['video_limit'] else None
        links=[x for x in view['links'] if re.search(r'/(?:video|note)/(\d+)',x['url'])[1] not in saved]
        selected_links,_=await select_links(links,lambda item:resolve_date(page,item),ordered_by_date=False,max_items=remaining)
        store.save(identifier,{**data,'links':selected_links},page.url)
        atomic(R/'directories'/f'profile_{identifier}.json',store.snapshot(identifier))
        report_page_state('collecting',identifier,source=source,loaded=len(view['links']),**store.summary())
        if remaining is not None and len(selected_links)>=remaining:
            store.mark(identifier,'limit_complete');atomic(R/'directories'/f'profile_{identifier}.json',store.snapshot(identifier));return
        if view['end'] or view['empty']:
            store.complete(identifier,{**data,'links':view['links'],'end':True},page.url)
            atomic(R/'directories'/f'profile_{identifier}.json',store.snapshot(identifier));return
        marker=tuple(x['url'] for x in view['links'])
        if marker!=last:last=marker;changed=time.monotonic()
        if time.monotonic()-changed>45:raise TimeoutError('列表长时间没有新增内容，请检查公开权限或页面状态')
        if view['links']:
            import json
            link=page.locator('a[href='+json.dumps(view['links'][-1]['url'])+']').last
            await link.scroll_into_view_if_needed();box=await link.bounding_box()
            if box:await page.mouse.move(box['x']+box['width']/2,box['y']+min(box['height']/2,80));await page.mouse.wheel(0,1200)
        from visible_jobs import SETTINGS
        await asyncio.sleep(max(1,float(SETTINGS.get('minimum_scroll_seconds',5))))
