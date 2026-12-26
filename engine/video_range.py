"""Scan the visible newest-first list; pinned works never end the scan."""
import asyncio,datetime,re
from app_policy import policy,needs_dates,video_in_range,saved_video_date,create_session
from local_config import HERE,atomic

class DateUnavailable(RuntimeError):pass

async def select_links(links,resolve,p=None,ordered_by_date=True,max_items=None):
    p=p or policy()
    selected=[];boundary=None
    # Pinned entries are independent of the ordinary descending sequence.
    # Process them first, even if the site's DOM places a pin after a normal card.
    ordered=[x for x in links if x.get('pinned') is True]+[x for x in links if x.get('pinned') is not True]
    unique=[];seen=set()
    for item in ordered:
        match=re.search(r'/(?:video|note)/(\d+)',item['url']);key=match[1] if match else item['url']
        if key not in seen:unique.append(item);seen.add(key)
    if not needs_dates(p):return unique[:max_items],None
    for item in unique:
        if max_items is not None and len(selected)>=max_items:break
        stamp=await resolve(item)
        result=video_in_range(stamp,p)
        if result is None:raise DateUnavailable('无法确认视频发布日期，已停止本轮翻页，请稍后重试')
        day=datetime.datetime.fromtimestamp(stamp,datetime.timezone(datetime.timedelta(hours=8))).date().isoformat()
        if result:selected.append(item)
        if ordered_by_date and item.get('pinned') is not True and p['video_dates']['start'] and day<p['video_dates']['start']:
            boundary={'url':item['url'],'create_time':stamp,'date':day,'pinned':False,'range':p['video_dates']}
            break
    return selected,boundary

async def resolve_date(page,item):
    vid=re.search(r'/(?:video|note)/(\d+)',item['url']).group(1)
    evidence=getattr(page,'_video_date_evidence',{}).get(vid,{})
    stamp=evidence.get('create_time') or saved_video_date(vid)
    if stamp:
        if evidence:atomic(HERE/'video_dates'/(vid+'.json'),evidence)
        return stamp
    # Only a visible card lacking date evidence needs one fallback request.
    # Never enumerate the creator's older catalogue through the share endpoint.
    from collect_guest_metadata import MetadataCollector
    from shared_proxy_pool import acquire_proxy
    from probe_share_metadata import extract
    adapter=MetadataCollector.__new__(MetadataCollector)
    session=await create_session(adapter,'metadata',acquire_proxy)
    try:
        response=await session.get('https://www.iesdouyin.com/share/video/'+vid+'/')
        if response.status_code!=200:raise DateUnavailable('发布时间请求失败，已保留进度，等待重试')
        stamp=extract(response.text,vid).get('create_time')
        if video_in_range(stamp) is None:raise DateUnavailable('视频未返回有效发布时间，等待核对')
        atomic(HERE/'video_dates'/(vid+'.json'),{'create_time':stamp,'source':'official_share','video_id':vid})
        return stamp
    except __import__('source_mode').AccessPaused:
        from source_mode import pause_for_review
        pause_for_review()
        raise DateUnavailable('日期查询被拒绝，等待人工检查') from None
    except DateUnavailable:raise
    except Exception as error:raise DateUnavailable('暂时无法确认视频发布日期，请检查网络后重试') from error
    finally:await session.close()
