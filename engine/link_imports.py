"""Explicit public-link imports; stable source keys never impersonate account IDs."""
import asyncio,hashlib,re,sqlite3,time
from urllib.parse import urlsplit,urljoin
from local_config import HERE,read,atomic

def canonical(text,kind):
    found=re.findall(r'https?://[^\s<>"，。]+',str(text))
    if len(found)!=1:raise ValueError('请每行填写一个完整的抖音链接')
    u=urlsplit(found[0].rstrip('.,;；)）'))
    if u.scheme!='https' or u.username or u.password or u.port not in (None,443):raise ValueError('请使用抖音官方 HTTPS 链接')
    pattern=r'/user/([A-Za-z0-9_-]{6,200})/?' if kind=='homepage' else r'/(?:video|share/video)/(\d{10,25})/?'
    match=re.fullmatch(pattern,u.path)
    if u.hostname not in ('www.douyin.com','douyin.com','www.iesdouyin.com','iesdouyin.com') or not match:
        raise ValueError('请填写主页长链接（/user/…）' if kind=='homepage' else '请填写视频长链接（/video/…）；短链接请先在浏览器打开后复制地址')
    return 'https://www.douyin.com/'+('user/' if kind=='homepage' else 'video/')+match[1]

def profile_key(url):return 'link_'+hashlib.sha256(url.encode()).hexdigest()[:24]
def keyword_key(text):return 'keyword_'+hashlib.sha256(text.encode()).hexdigest()[:24]
def keyword_target(identifier):return read(HERE/'imported_keywords'/(identifier+'.json')).get('keyword')
def profile_target(identifier):return read(HERE/'imported_homepages'/(identifier+'.json'))
def save_target(row):
    if row.get('keyword'):atomic(HERE/'imported_keywords'/(row['douyin_id']+'.json'),{'keyword':row['keyword']})
    if row.get('homepage') or row.get('lookup_name') or row.get('lookup_id'):
        previous=profile_target(row['douyin_id'])
        atomic(HERE/'imported_homepages'/(row['douyin_id']+'.json'),{**previous,'url':previous.get('url') or row.get('homepage'),'input_url':row.get('homepage'),'lookup_id':row.get('lookup_id',''),'lookup_name':row.get('lookup_name',row.get('nickname','')),'key':row['douyin_id']})

def expected_id(identifier):
    target=profile_target(identifier)
    return target.get('actual_id') or target.get('lookup_id') or (None if identifier.startswith(('link_','name_')) else identifier)

def bind_resolved_profile(identifier,actual,url,via='id'):
    target=profile_target(identifier);url=canonical(url,'homepage')
    if not actual or target.get('actual_id') and target['actual_id']!=actual:raise ValueError('exact_search_field_missing_or_ambiguous')
    expected=expected_id(identifier)
    if via!='name' and expected and expected!=actual:raise ValueError('exact_search_field_missing_or_ambiguous')
    atomic(HERE/'imported_homepages'/(identifier+'.json'),{**target,'url':url,'actual_id':actual,'verified_at':time.time(),'resolved_via':via})

def identity_matches(identifier,actual,url,bind=False):
    target=profile_target(identifier)
    if not target:return bool(actual and identifier==actual)
    try:matching=not target.get('url') or canonical(url,'homepage')==target['url']
    except ValueError:return False
    if not matching or not actual:return False
    expected=expected_id(identifier)
    if not target.get('url') and not expected:return False
    if expected and expected!=actual:return False
    if bind and not target.get('actual_id'):
        bind_resolved_profile(identifier,actual,url)
    return True

def display_id(identifier):return expected_id(identifier) or ''

def display_target(identifier):return keyword_target(identifier) or display_id(identifier) or profile_target(identifier).get('lookup_name') or profile_target(identifier).get('url') or identifier

def mode_matches(identifier,mode):return bool(keyword_target(identifier))==(mode=='keywords') and mode!='videos'

def bind_mode_filter(db):
    from app_policy import policy
    mode=policy()['input_mode'];keywords={p.stem for p in (HERE/'imported_keywords').glob('*.json')}
    db.create_function('selected_task',1,lambda identifier:int(mode!='videos' and ((identifier in keywords)==(mode=='keywords'))))

def direct_rows():
    path=HERE/'direct_videos.sqlite3'
    if not path.exists():return []
    with sqlite3.connect(path,timeout=10) as db:
        db.row_factory=sqlite3.Row
        return [dict(r) for r in db.execute('SELECT * FROM videos ORDER BY imported_at,id')]

def commit_videos(rows):
    with sqlite3.connect(HERE/'direct_videos.sqlite3',timeout=10) as db:
        db.execute('CREATE TABLE IF NOT EXISTS videos(id TEXT PRIMARY KEY,url TEXT,title TEXT,imported_at REAL)')
        before=db.total_changes
        db.executemany('INSERT OR IGNORE INTO videos VALUES(?,?,?,?)',[(r['video_id'],r['url'],r.get('nickname',''),time.time()) for r in rows])
        return db.total_changes-before
