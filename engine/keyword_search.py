"""Visible, logged-in keyword search with durable per-keyword limits."""
import asyncio,json,re,time
from urllib.parse import quote,urlsplit,unquote,parse_qs
from local_config import read,atomic
from link_imports import keyword_target

def valid_page(identifier,url):
    keyword=keyword_target(identifier);u=urlsplit(url)
    return bool(keyword and u.scheme=='https' and u.hostname=='www.douyin.com' and not u.username and not u.password and u.port in (None,443) and unquote(u.path)=='/search/'+keyword and parse_qs(u.query).get('type')==['video'])

SEARCH_RESULTS=r'''()=>{
 const visible=e=>!!(e.getBoundingClientRect().width&&e.getBoundingClientRect().height)&&getComputedStyle(e).visibility!=='hidden';
 const links=[...document.querySelectorAll('a[href]')].filter(a=>visible(a)&&/^(?:(?:https:)?\/\/www\.douyin\.com)?\/(video|note)\/\d+(?:[/?#]|$)/.test(a.getAttribute('href')||'')&&a.querySelector('img'));
 const roots=[...new Set(links.map(a=>a.closest('ul')).filter(Boolean))];
 const list=roots.length===1?roots[0]:null;
 const root=list?.parentElement;
 const exact=t=>!!root&&[...root.querySelectorAll('*')].some(e=>visible(e)&&e.children.length===0&&(e.innerText||'').trim()===t);
 const diagnostics=!list?[...document.querySelectorAll('a[href]')].filter(a=>visible(a)&&(/video|note/.test(a.getAttribute('href')||'')||a.querySelector('img'))).slice(0,24).map(a=>({href:a.getAttribute('href'),image:!!a.querySelector('img'),list:a.closest('ul')?.tagName,container:a.parentElement?.tagName})):[];
 return {diagnostics,ambiguous:roots.length>1,links:list?links.filter(a=>list.contains(a)).map(a=>({url:a.getAttribute('href'),text:a.innerText,pinned:false})):[],end:exact('暂时没有更多了'),empty:!links.length&&[...document.querySelectorAll('body *')].some(e=>visible(e)&&e.children.length===0&&/^(暂无搜索结果|没有找到相关结果)$/.test((e.innerText||'').trim()))};
}'''

async def collect(page,store,job):
    from visible_jobs import R,Gate,ReloadRequested,observe,control_checkpoint,reload_due,report_page_state,SETTINGS,periodic_break
    from account_identity import status
    from app_policy import policy
    from video_range import select_links,resolve_date
    identifier=job['id'];keyword=keyword_target(identifier)
    if status(R,True).get('state')!='confirmed':raise Gate('waiting_login')
    await control_checkpoint();url='https://www.douyin.com/search/'+quote(keyword,safe='')+'?type=video'
    if not valid_page(identifier,page.url):await page.goto(url,wait_until='domcontentloaded')
    store.source='keyword';store.mark(identifier,'collecting')
    with store.db:store.db.execute('UPDATE authors SET url=? WHERE id=?',(url,identifier))
    from content_sources import source_schema
    source_schema(store.db)
    last=None;changed=time.monotonic()
    while True:
        await control_checkpoint()
        changed+=await periodic_break(identifier)
        if reload_due():raise ReloadRequested()
        data=await observe(page)
        if not valid_page(identifier,page.url):raise ValueError('搜索页面已变化，已保留进度')
        view=await page.evaluate(SEARCH_RESULTS)
        atomic(R/'search_observation.json',{'at':time.time(),'keyword':keyword,**view})
        if view['ambiguous']:raise ValueError('无法明确识别搜索结果列表，请检查页面')
        from content_sources import saved_ids
        saved=saved_ids(store,identifier,'keyword')
        remaining=max(0,policy()['video_limit']-len(saved)) if policy()['video_limit'] else 10**12;eligible=[]
        for item in view['links']:
            if not remaining:break
            vid=re.search(r'/(?:video|note)/(\d+)',item['url'])[1]
            if vid in saved:continue
            selected,_=await select_links([item],lambda x:resolve_date(page,x),ordered_by_date=False)
            if selected:eligible+=selected;remaining-=1;saved.add(vid)
        store.save(identifier,{**data,'links':eligible},page.url)
        atomic(R/'directories'/f'profile_{identifier}.json',store.snapshot(identifier))
        report_page_state('collecting',identifier,keyword=keyword,limit=policy()['video_limit'],**store.summary())
        if remaining==0 or view['end'] or view['empty']:
            store.mark(identifier,'limit_complete' if remaining==0 else 'complete')
            atomic(R/'directories'/f'profile_{identifier}.json',store.snapshot(identifier));return
        marker=tuple(x['url'] for x in view['links'])
        if marker!=last:last=marker;changed=time.monotonic()
        if time.monotonic()-changed>45:raise TimeoutError('搜索结果长时间无变化，请检查登录或验证状态')
        if view['links']:
            link=page.locator('a[href='+json.dumps(view['links'][-1]['url'])+']').last
            await link.scroll_into_view_if_needed();box=await link.bounding_box()
            if box:await page.mouse.move(box['x']+box['width']/2,box['y']+min(80,box['height']/2));await page.mouse.wheel(0,1200)
        await asyncio.sleep(max(1,float(SETTINGS.get('minimum_scroll_seconds',5))))
