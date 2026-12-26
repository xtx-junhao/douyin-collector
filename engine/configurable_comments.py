"""Public comment sampling with durable partials and explicit reply relationships."""
import asyncio,json,time,uuid
from pathlib import Path
import collect_guest_comments as base
from comment_options import options,digest
from local_config import atomic,read,HERE
from comment_identity import CommentVideoMismatch,defer_identity_review

class CommentPolicyReload(Exception):pass

def envelope(data):
    if data.get('status_code')==0 and data.get('comments') is None and data.get('total')==0 and data.get('has_more') in (0,False):data=dict(data,comments=[])
    if data.get('status_code')!=0 or not isinstance(data.get('comments'),list):raise RuntimeError('comment_invalid_envelope')
    return data

def normalize(item,vid,order,level=1,parent=None):
    user=item.get('user') or {}
    return {'comment_id':str(item['cid']),'video_id':vid,'sample_order':order,'nickname':user.get('nickname'),
            'douyin_id':user.get('unique_id') or None,
            'text':item.get('text'),'create_time':item.get('create_time'),'likes':item.get('digg_count'),
            'reply_count':item.get('reply_comment_total'),'ip_label':item.get('ip_label'),'image_list':item.get('image_list'),
            'decorated_emoji_info':item.get('decorated_emoji_info'),'content_type':item.get('content_type'),
            'returned_video_id':str(item.get('aweme_id')),'comment_level':level,'parent_comment_id':parent,
            'reply_to_comment_id':str(item['reply_to_reply_id']) if item.get('reply_to_reply_id') not in (None,0,'0','') else parent}

class ConfigurableCollector:
    async def get_comments(self,session,video):
        cfg=options();vid=str(video['video_id']);dest=base.DEST/(vid+'.json')
        if dest.exists():return 0
        key=digest(cfg)[:16];folder=base.ROOT/'comment_checkpoints'/vid;path=folder/(key+'.json')
        p=read(path) or {'comments':[],'replies':[],'cursor':0,'top_done':False,'reply_progress':{},'pages':0,'visited':[]}
        last=0
        async def next_page():
            nonlocal last
            from app_policy import policy,video_in_range,saved_video_date
            if (HERE/'pipeline_runtime/STOP').exists() or not policy()['comments'] or digest(options())!=digest(cfg) or video_in_range(saved_video_date(vid)) is not True:
                raise CommentPolicyReload()
            delay=last+cfg['request_interval_seconds']-time.monotonic()
            if delay>0:await asyncio.sleep(delay)
            last=time.monotonic()
            data=envelope(await session.page_for(vid,p['cursor']))
            if data.get('has_more') not in (0,1,False,True):raise RuntimeError('missing_page_boundary')
            p['pages']+=1
            return data
        while not p['top_done']:
            data=await next_page()
            allowed={vid};seen={c['comment_id'] for c in p['comments']}
            for item in data['comments']:
                if item.get('reply_id') not in (None,'0',0):continue
                if str(item.get('aweme_id')) not in allowed:raise CommentVideoMismatch({'requested_video_id':vid,'returned_video_id':str(item.get('aweme_id'))})
                cid=str(item.get('cid') or '')
                if not cid:raise RuntimeError('comment_id_missing')
                if cid and cid not in seen:p['comments'].append(normalize(item,vid,len(p['comments'])+1));seen.add(cid)
                if len(p['comments'])>=cfg['top_limit']:break
            p['end']=data.get('has_more') in (0,False)
            p['top_done']=p['end'] or len(p['comments'])>=cfg['top_limit']
            nxt=data.get('cursor')
            if not p['top_done'] and (nxt is None or nxt==p['cursor']):raise RuntimeError('comment_cursor_stalled')
            if not p['top_done'] and str(nxt) in p['visited']:raise RuntimeError('comment_cursor_cycle')
            p['visited'].append(str(p['cursor']))
            p['cursor']=nxt;atomic(path,p)
        result={'video_id':vid,'douyin_id':video['douyin_id'],'source_url':'https://www.douyin.com/video/'+vid,
                'collected_at':base.now(),'login_used':False,'comments_target':cfg['top_limit'],'comments_saved':len(p['comments']),
                'status':'target_reached' if len(p['comments'])>=cfg['top_limit'] else 'end_reached_below_target',
                'pages':p['pages'],'next_cursor':p['cursor'],'has_more':not p['end'],'comments':p['comments'],
                'replies':[],'replies_saved':0,'comment_settings':cfg,
                'video_identity_method':'exact_id',
                'method':'visible_page'}
        # Single durable owner per video. Publishing cannot replace an existing result.
        temp=dest.with_name(dest.name+'.'+uuid.uuid4().hex+'.tmp');atomic(temp,result)
        dest.parent.mkdir(parents=True,exist_ok=True)
        try:temp.rename(dest)
        except FileExistsError:temp.unlink(missing_ok=True)
        return len(p['comments'])
