"""Resolve a roster row using its link, exact account ID, then exact name."""
import asyncio,time
from link_imports import profile_target,expected_id,bind_resolved_profile,canonical

def queries(identifier,nickname=None):
    target=profile_target(identifier);account=expected_id(identifier);name=target.get('lookup_name') or nickname
    out=[]
    if account:out.append((account,'id'))
    if name and name!=account:out.append((name,'name'))
    return out

def select(candidates,identifier,query,kind):
    from visible_jobs import select_exact_result
    account=expected_id(identifier)
    if account:
        try:return select_exact_result(candidates,account)
        except ValueError:pass
    if kind!='name':raise ValueError('exact_search_field_missing_or_ambiguous')
    matched={canonical(c['href'],'homepage'):c for c in candidates if query in [line.strip() for line in c.get('card_text','').splitlines()]}
    if len(matched)!=1:raise ValueError('exact_search_field_missing_or_ambiguous')
    return next(iter(matched.items()))

async def verify_result(page,identifier,url,candidate,query,kind):
    from visible_jobs import observe,exact_id,settled
    deadline=time.monotonic()+15
    while True:
        data=await observe(page);actual=exact_id(data.get('meta',''))
        try:correct=canonical(page.url,'homepage')==canonical(url,'homepage')
        except ValueError:correct=False
        if correct and actual==candidate.get('id') and (kind!='name' or expected_id(identifier)==actual or data.get('title','').strip()==query):
            bind_resolved_profile(identifier,actual,url,via=kind)
            return await settled(page,identifier)
        if time.monotonic()>=deadline:raise ValueError('exact_search_field_missing_or_ambiguous')
        await asyncio.sleep(.4)

async def open_with_fallback(page,identifier,nickname=None,reuse=False):
    from visible_jobs import settled,search,Gate,ReloadRequested,R,timestamp,atomic,observe
    target=profile_target(identifier)
    if target.get('url'):
        try:
            await page.goto(target['url'],wait_until='domcontentloaded')
            return await settled(page,identifier)
        except (Gate,ReloadRequested):raise
        except Exception as error:
            if str(error)=='stop_requested':raise
            atomic(R/'lookup_fallback'/f'{identifier}.json',{'at':timestamp(),'stage':'homepage','error':type(error).__name__})
            await observe(page)  # Login and verification must never be mistaken for a dead link.
    if not queries(identifier,nickname):raise ValueError('exact_search_field_missing_or_ambiguous')
    return await search(page,identifier,reuse,nickname)
