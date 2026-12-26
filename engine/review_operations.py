"""Bounded review pages and server-side batch requeue, preserving review evidence."""
from local_config import HERE,read,lanes
import collector_control as ctl
import panel_operations as po
from link_imports import bind_mode_filter,display_target

LABELS={'identity_review':'身份待核对','collection_review':'采集中断待检查','annual_route_pending':'历史任务待继续','works_pending_service':'作品待服务恢复'}

def guidance(error):
    text=str(error or '')
    if text in {'推荐内容不可见','推荐列表不可见','推荐列表为私密','喜欢内容不可见','喜欢列表不可见','喜欢列表为私密'}:return text
    if '收藏仅支持当前登录账号' in text:return '收藏采集已移除，请选择作品、推荐或喜欢。'
    if '列表不公开' in text or '列表不可访问' in text:return '该列表暂不可访问，请检查主页公开权限。'
    if '无法确认已切换' in text or '来源发生变化' in text:return '请在账号窗口确认所选视频列表，再继续采集。'
    if '发布日期' in text or '发布时间' in text:return '部分视频的发布日期暂时无法确认，请检查网络后重试。'
    if '搜索结果长时间' in text:return '搜索暂未取得新结果，请检查账号窗口的登录或验证状态。'
    return ''

def selection(values):
    state=values.get('state','');lane=values.get('lane','');query=str(values.get('query','')).strip().casefold()[:100]
    if state and state not in po.REVIEW_STATES:raise ValueError('待处理分类无效')
    items=[ctl.get_lane(lane)] if lane else lanes()
    states=[state] if state else list(po.REVIEW_STATES)
    where='selected_task(id) AND state IN ('+','.join('?' for _ in states)+')';params=list(states)
    if query:where+=" AND instr(lower(id||' '||coalesce(nickname,'')),?)>0";params.append(query)
    return items,where,params

def page(values):
    items,where,params=selection(values);offset=int(values.get('offset',0));limit=50
    if not 0<=offset<=10000000:raise ValueError('页码无效')
    total=0;remaining=offset;rows=[];counts={k:0 for k in po.REVIEW_STATES}
    for lane in items:
        r=HERE/lane['id'];active=read(r/'progress.json').get('author') if ctl.alive(read(r/'process.json').get('pid')) else None
        with ctl.database('file:'+str(r/'collection.sqlite3')+'?mode=ro',uri=True) as db:
            bind_mode_filter(db)
            db.row_factory=__import__('sqlite3').Row
            for state,count in db.execute('SELECT state,count(*) FROM authors WHERE '+where+' GROUP BY state',params):counts[state]+=count
            count=db.execute('SELECT count(*) FROM authors WHERE '+where,params).fetchone()[0];total+=count
            if remaining>=count:remaining-=count;continue
            if len(rows)<limit:
                for row in db.execute('SELECT id,nickname,state,error,end_at FROM authors WHERE '+where+' ORDER BY rank,id LIMIT ? OFFSET ?',params+[limit-len(rows),remaining]):
                    rows.append({**dict(row),'display':display_target(row['id']),'lane_id':lane['id'],'lane_name':lane['name'],'label':guidance(row['error']) or LABELS[row['state']],'can_retry':row['id']!=active and not row['end_at']})
                remaining=0
    return {'rows':rows,'total':total,'offset':offset,'limit':limit,'counts':counts}

def retry_batch(values):
    scope=values.get('scope','filtered')
    if scope not in ('all','filtered'):raise ValueError('批量范围无效')
    items,_,_=selection({} if scope=='all' else values)
    import uuid
    with po.author_boundary([x['id'] for x in items],uuid.uuid4().hex):return _retry_batch(values)

def _retry_batch(values):
    scope=values.get('scope','filtered')
    if scope not in ('all','filtered'):raise ValueError('批量范围无效')
    items,where,params=selection({} if scope=='all' else values);queued=skipped=0
    for lane in items:
        cursor=''
        while True:
            with ctl.database(HERE/lane['id']/'collection.sqlite3') as db:
                bind_mode_filter(db)
                ids=[x[0] for x in db.execute('SELECT id FROM authors WHERE '+where+' AND id>? ORDER BY id LIMIT 1000',params+[cursor])]
            if not ids:break
            result=po.retry_authors({'lane':lane['id'],'ids':ids});queued+=result['queued'];skipped+=result['skipped'];cursor=ids[-1]
    return {'queued':queued,'skipped':skipped,'message':f'已重新排队 {queued} 位，跳过 {skipped} 位当前或已完成博主。回补任务继续遵守原等待时间。'}
