"""Validated comment policy; saving requests a graceful backend handover."""
import hashlib,json,time
from local_config import HERE,ROOT,read,atomic,settings
DEFAULT={'enabled':True,'top_limit':20,'include_replies':False,'replies_per_parent':20,'replies_per_video':200,'request_interval_seconds':1.0}
PATH=HERE/'pipeline_runtime/comment_settings.json'
def validate(value):
    if set(value)-set(DEFAULT):raise ValueError('存在未知评论设置')
    out=DEFAULT|value
    for k in ('enabled','include_replies'):
        if not isinstance(out[k],bool):raise ValueError('评论开关格式错误')
    if out['include_replies']:raise ValueError('当前版本仅支持一级评论采集，请刷新界面后重新保存')
    out['replies_per_parent']=out['replies_per_video']=0
    if type(out['top_limit']) is not int or not 1<=out['top_limit']<=10000:raise ValueError('每个视频的一级评论数量须为1至10000的整数')
    x=out['request_interval_seconds']
    if isinstance(x,bool) or not isinstance(x,(int,float)) or not 1<=x<=300:raise ValueError('评论分页间隔为1至300秒')
    return out
def options():
    # Old settings remain readable, but can never reactivate retired requests.
    value=dict(settings().get('comment_settings',read(PATH)));value['include_replies']=False
    return validate(value)
def digest(value):return hashlib.sha256(json.dumps(value,sort_keys=True).encode()).hexdigest()
def save(value):
    out=validate(value)
    pending=read(ROOT/'backend_reconfigure.json')
    if pending.get('state') in ('pending_drain','draining','awaiting_load'):raise ValueError('上一次评论设置正在加载，请完成后再保存')
    flag=HERE/'pipeline_runtime/STOP'
    if flag.exists() and pending.get('state')!='draining':raise ValueError('后台已有停止标记，请先处理原停止原因')
    atomic(PATH,out)
    atomic(ROOT/'backend_reconfigure.json',{'state':'pending_drain','at':time.time(),'settings_sha256':digest(out)})
    return {'message':'评论设置已保存：后台完成在途请求后自动加载。浏览器继续运行；新规则只用于后续未完成的视频，旧结果不覆盖。'}
def status():
    configured=options();loaded=read(HERE/'pipeline_runtime/loaded_code.json')
    return {'configured':configured,'loaded':loaded.get('comment_settings',DEFAULT),'loaded_verified':loaded.get('comment_settings_sha256')==digest(configured),'application':read(ROOT/'backend_reconfigure.json'),'reply_probe':read(HERE/'comment_feature_probe/result.json')}
