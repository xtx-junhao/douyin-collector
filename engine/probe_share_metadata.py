"""Public-request parsing helpers; inspection scripts excluded."""
import json,re

def extract(text,vid):
    match=re.search(r'window\._ROUTER_DATA\s*=\s*',text)
    if not match:raise ValueError('share_data_missing')
    data,_=json.JSONDecoder().raw_decode(text[match.end():])
    for loader in data.get('loaderData',{}).values():
        if not isinstance(loader,dict):continue
        for item in (loader.get('videoInfoRes') or {}).get('item_list',[]) or []:
            if str(item.get('aweme_id'))==vid:return item
    raise ValueError('share_video_missing')
