"""Public share-page metadata. No imported sessions or browser identity requests."""
from local_config import HERE as ROOT, atomic as write_json
from collect_guest_comments import now
from probe_share_metadata import extract
DEST = ROOT/'guest_metadata'
DEST.mkdir(exist_ok=True)
class MetadataCollector:
    def make_session(self,proxy):
        from curl_cffi.requests import AsyncSession
        return AsyncSession(timeout=16, proxy=proxy, trust_env=False,
                            headers={'User-Agent':'DouyinCollector/1.3.1 (public-page research)'})
    
    async def get_comments(self,session,video):
        vid=video['video_id'];url='https://www.iesdouyin.com/share/video/'+vid+'/'
        response=await session.get(url,allow_redirects=False)
        if response.status_code!=200:raise RuntimeError('share_http_'+str(response.status_code))
        try:item=extract(response.text,vid)
        except ValueError as e:raise RuntimeError(str(e)) from e
        from app_policy import policy,needs_dates,video_in_range
        from local_config import atomic
        p=policy();stamp=item.get('create_time')
        if video_in_range(stamp,p) is None:raise RuntimeError('video_publish_date_unknown')
        if type(stamp) in (int,float) and stamp>0:
            atomic(ROOT/'video_dates'/(vid+'.json'),{'create_time':stamp,'source_url':url,'observed_at':now()})
        if p['video_files']:
            from video_downloads import remember_media
            remember_media(item)
        if not video_in_range(stamp,p):return 0
        if not p['metadata'] and not video.get('direct_video'):return 0
        # Keep public metadata only; a full user profile or download is unnecessary.
        author=item.get('author') or {}
        music=item.get('music') or {}
        media=item.get('video') or {}
        fields=['aweme_id','desc','create_time','statistics','cha_list','text_extra','video_labels','aweme_type','image_infos','risk_infos','video_text','label_top_text','promotions','long_video','images','group_id_str','chapter_list','common_labels','aweme_poi_info']
        metadata={k:item.get(k) for k in fields if k in item}
        metadata['author']={k:author.get(k) for k in ['uid','sec_uid','nickname','unique_id','short_id']}
        metadata['music']={k:music.get(k) for k in ['id','title','author','duration','is_original']}
        metadata['video']={k:media.get(k) for k in ['duration','width','height','ratio','cover','origin_cover','dynamic_cover','play_addr','download_addr'] if k in media}
        from app_policy import filter_metadata
        metadata=filter_metadata(metadata)
        from local_config import read
        old=read(DEST/(vid+'.json'));previous=old.get('metadata') or {}
        if 'statistics' in metadata:metadata['statistics']={**(previous.get('statistics') or {}),**metadata['statistics']}
        write_json(DEST/(vid+'.json'),{'video_id':vid,'source_url':url,'source_douyin_id':(None if video.get('direct_video') else video['douyin_id']),'collected_at':now(),'login_used':False,'method':'official_mobile_share','requested_fields':list(set(old.get('requested_fields',[]))|set(p['details'])),'metadata':{**previous,**metadata}})
        return 0
