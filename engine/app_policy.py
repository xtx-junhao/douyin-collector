"""Live policy shared by queue admission, request pacing and exports."""
import asyncio, datetime, math, sqlite3, time
from local_config import settings, read, HERE

METRICS={'digg_count':'点赞数','comment_count':'评论数','share_count':'转发数','collect_count':'收藏数'}
DETAILS={'desc':'标题','create_time':'发布时间',**METRICS,'music':'音乐信息','video':'时长与封面','cha_list':'话题','images':'图文信息','author':'视频作者'}
PROFILE_FIELDS={'following_display':'关注数','followers_display':'粉丝数','total_likes_display':'获赞数','bio_display':'简介','ip_location_display':'属地','gender_display':'性别','verification_display':'认证'}
DIRECTORY_FIELDS={'kind':'类型','url':'链接','text':'目录文字','publish_time':'发布日期','pinned':'是否置顶'}
COMMENT_FIELDS={'text':'内容','create_time':'时间','likes':'点赞','nickname':'昵称','douyin_id':'抖音号','reply_count':'回复数','ip_label':'属地','image_list':'评论图片'}
DEFAULT={'input_mode':'authors','video_source':'works','video_limit':0,'profile':True,'directory':True,'metadata':False,'comments':False,'video_files':False,'download':{'folder':'','workers':2},'details':['desc','create_time',*METRICS],
         'profile_fields':list(PROFILE_FIELDS),'directory_fields':['kind','url','text'],'comment_fields':['text','create_time','likes','nickname'],'video_dates':{'start':'','end':''},
         'network':'direct','workers':{'metadata':4,'comments':1},'requests_per_second':2.0}

def validate(value):
    if not isinstance(value,dict) or set(value)-set(DEFAULT):raise ValueError('采集设置格式无效')
    out=DEFAULT|value
    if isinstance(out.get('details'),list):out['details']=list(dict.fromkeys(k for x in out['details'] for k in (METRICS if x=='statistics' else [x])))
    if out['input_mode'] not in ('authors','videos','keywords'):raise ValueError('采集对象无效')
    if type(out['video_limit']) is not int or not 0<=out['video_limit']<=100000:raise ValueError('视频条数上限为1至100000，0表示不限')
    if out['video_source'] not in ('works','recommended','likes','favorites'):raise ValueError('视频来源无效')
    if out['input_mode']!='authors' and out['profile']:raise ValueError('视频链接和关键词模式只能采集视频相关内容')
    for k in ('profile','directory','metadata','comments','video_files'):
        if type(out[k]) is not bool:raise ValueError('采集项目必须为开关')
    if not any(out[k] for k in ('profile','directory','metadata','comments','video_files')):raise ValueError('至少选择一个采集项目')
    if (out['metadata'] or out['comments'] or out['video_files']) and not out['directory']:raise ValueError('视频详情、评论和文件下载需要先采集视频目录，请同时选择视频目录')
    download=out['download']
    if not isinstance(download,dict) or set(download)!={'folder','workers'}:raise ValueError('视频下载设置无效')
    if type(download['workers']) is not int or not 1<=download['workers']<=4:raise ValueError('同时下载数量为1至4')
    if not isinstance(download['folder'],str) or '\x00' in download['folder']:raise ValueError('视频保存位置无效')
    if download['folder']:
        from source_mode import output_path
        output_path(download['folder'])
    if out['network'] not in ('direct','proxy'):raise ValueError('请选择直接连接或代理池')
    if not isinstance(out['details'],list) or any(x not in DETAILS for x in out['details']):raise ValueError('视频详情字段无效')
    if out['metadata'] and not out['details']:raise ValueError('至少选择一种视频详情')
    if not isinstance(out['profile_fields'],list) or any(k not in PROFILE_FIELDS for k in out['profile_fields']):raise ValueError('博主资料字段无效')
    if out['profile'] and not out['profile_fields']:raise ValueError('至少选择一种博主资料字段')
    for key,allowed,label in [('directory_fields',DIRECTORY_FIELDS,'视频目录'),('comment_fields',COMMENT_FIELDS,'评论')]:
        if not isinstance(out[key],list) or any(x not in allowed for x in out[key]):raise ValueError(label+'字段无效')
        out[key]=list(dict.fromkeys(out[key]))
    dates=out['video_dates']
    if not isinstance(dates,dict) or set(dates)!={'start','end'}:raise ValueError('视频日期范围格式无效')
    for value in dates.values():
        if not isinstance(value,str):raise ValueError('日期请使用年-月-日格式')
        if value:
            try:datetime.date.fromisoformat(value)
            except ValueError:raise ValueError('视频日期无效') from None
    if dates['start'] and dates['end'] and dates['start']>dates['end']:raise ValueError('开始日期不能晚于结束日期')
    if not isinstance(out['workers'],dict) or set(out['workers'])!={'metadata','comments'}:raise ValueError('并发设置无效')
    if any(type(n) is not int or not 1<=n<=64 for n in out['workers'].values()):raise ValueError('每类并发为1至64的整数')
    if out['workers']['comments'] != 1:raise ValueError('网页评论只使用一个可见窗口')
    n=out['requests_per_second']
    if type(n) not in (int,float) or not math.isfinite(n) or not .1<=n<=100:raise ValueError('每秒请求上限为0.1至100')
    return out

def policy():return validate(settings().get('collection',{}))
def selected_source(p=None):
    p=p or policy();return 'keyword' if p['input_mode']=='keywords' else 'direct' if p['input_mode']=='videos' else p['video_source']
def allowed_worker(kind,index):
    c=settings();p=policy()
    enabled=p[kind] or kind=='metadata' and (needs_dates(p) or p['input_mode']=='videos')
    return c.get('running',False) and enabled and index<p['workers'][kind]

def needs_dates(p=None):
    p=p or policy();return p['directory'] and any(p['video_dates'].values())

def video_in_range(timestamp,p=None):
    p=p or policy()
    if not needs_dates(p):return True
    if type(timestamp) not in (int,float) or not math.isfinite(timestamp) or timestamp<=0:return None
    try:day=datetime.datetime.fromtimestamp(timestamp,datetime.timezone(datetime.timedelta(hours=8))).date().isoformat()
    except (ValueError,OverflowError,OSError):return None
    start,end=p['video_dates']['start'],p['video_dates']['end']
    return (not start or day>=start) and (not end or day<=end)

def saved_video_date(vid):
    return read(HERE/'video_dates'/(str(vid)+'.json')).get('create_time') or read(HERE/'guest_metadata'/(str(vid)+'.json')).get('metadata',{}).get('create_time')
def filter_metadata(data):
    p=policy();out={k:v for k,v in data.items() if k in set(p['details'])|{'aweme_id'}}
    if isinstance(out.get('video'),dict):
        out['video']={k:v for k,v in out['video'].items() if k in {
            'duration','width','height','ratio','cover','origin_cover','dynamic_cover'}}
    selected=set(p['details'])&METRICS.keys()
    if selected:out['statistics']={k:(data.get('statistics') or {}).get(k) for k in selected}
    return out

def detail_value(meta,key):return (meta.get('statistics') or {}).get(key) if key in METRICS else meta.get(key)

def metadata_covers(record,p=None):
    p=p or policy()
    if not p['metadata']:return bool(record)
    saved=record.get('requested_fields')
    if saved is not None:return set(p['details'])<=set(saved)
    data=record.get('metadata') or {}
    return all(k in (data.get('statistics') or {}) if k in METRICS else k in data for k in p['details'])

_lock=None;_next=0
async def request_slot():
    global _lock,_next
    if _lock is None:_lock=asyncio.Lock()
    # Shared by the backend and date lookups in all browser lanes. Reserve only
    # immediately available slots, so stopped workers never hold a long queue.
    def reserve():
        with sqlite3.connect(HERE/'request_pacing.sqlite3',timeout=10) as db:
            db.execute('CREATE TABLE IF NOT EXISTS pacing(id INTEGER PRIMARY KEY,ready REAL)')
            db.execute('BEGIN IMMEDIATE')
            row=db.execute('SELECT ready FROM pacing WHERE id=1').fetchone();now=time.time()
            delay=max(0,(row[0] if row else 0)-now)
            if not delay:db.execute('INSERT OR REPLACE INTO pacing VALUES(1,?)',(now+1/policy()['requests_per_second'],))
            return delay
    async with _lock:
        await asyncio.sleep(max(0,_next-time.monotonic()))
        while True:
            delay=await asyncio.to_thread(reserve)
            if not delay:
                _next=time.monotonic()+1/policy()['requests_per_second']
                return
            await asyncio.sleep(min(delay,1))

async def create_session(adapter,kind,acquire):
    from source_mode import require_online
    require_online()
    p=policy()
    if kind=='comments':
        from public_comments import VisibleComments
        return VisibleComments()
    from proxy_options import configured,identity
    proxy_key=identity(read(HERE/'private/proxy_config.json'))
    if p['network']=='proxy':
        if not configured(read(HERE/'private/proxy_config.json')):raise RuntimeError('proxy_configuration_required')
    session=adapter.make_session(None)
    # Explicit direct route: ignore inherited HTTP_PROXY environment variables.
    session.trust_env=False
    original=session.request;network=p['network']
    async def request(*args,**kwargs):
        if policy()['network']!=network or network=='proxy' and identity(read(HERE/'private/proxy_config.json'))!=proxy_key:raise RuntimeError('network_policy_changed')
        await request_slot()
        if network=='proxy':
            selected=await asyncio.to_thread(acquire)
            if policy()['network']!=network or identity(read(HERE/'private/proxy_config.json'))!=proxy_key:raise RuntimeError('network_policy_changed')
            kwargs.pop('proxies',None);kwargs['proxy']=selected
        kwargs.setdefault('allow_redirects',False)
        result=await original(*args,**kwargs)
        if result.status_code in {401,403,429}:
            from source_mode import AccessPaused
            if kwargs.get('stream'):await result.aclose()
            raise AccessPaused('access_review')
        return result
    session.request=request
    return session
