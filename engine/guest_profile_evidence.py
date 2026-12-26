"""Explicit API evidence, kept separate from rendered-page observations."""
import json,re
from urllib.parse import urlparse

PUBLIC_KEYS=('uid','sec_uid','unique_id','short_id','nickname','signature','follower_count','following_count','total_favorited','aweme_count','gender','ip_location','custom_verify','enterprise_verify_reason','verification_type','account_cert_info','personal_tag_list','country','province','city','district','school_name','secret','avatar_larger','share_info')
METHOD='official_guest_profile_api'
ENDPOINT='https://www.douyin.com/aweme/v1/web/user/profile/other/'

def fields_from_user(user,identifier,profile_url):
    route=urlparse(profile_url)
    if route.hostname!='www.douyin.com' or not route.path.startswith('/user/'):
        raise ValueError('invalid_profile_url')
    if user.get('sec_uid')!=route.path.split('/')[2]:raise ValueError('api_profile_sec_uid_mismatch')
    actual=str(user.get('unique_id') or user.get('short_id') or '')
    if actual!=identifier:raise ValueError('api_profile_handle_mismatch')
    fields={'official_douyin_id_display':actual,'nickname_display':user.get('nickname')}
    if not isinstance(fields['nickname_display'],str) or not fields['nickname_display']:raise ValueError('api_profile_missing_nickname')
    for raw,key in [('following_count','following_display'),('follower_count','followers_display'),('total_favorited','total_likes_display')]:
        value=user.get(raw)
        if not isinstance(value,int) or isinstance(value,bool) or value<0:raise ValueError('api_profile_missing_statistic')
        fields[key]=str(value)
    fields.update(bio_display=user.get('signature') or None,
                  gender_display={1:'男',2:'女'}.get(user.get('gender')),
                  ip_location_display=re.sub(r'^IP(?:属地)?[：:]\s*','',user.get('ip_location') or '') or None,
                  verification_display='；'.join(dict.fromkeys(x for x in [user.get('custom_verify'),user.get('enterprise_verify_reason')] if x)) or None)
    tags=[]
    for tag in user.get('personal_tag_list') or []:
        if isinstance(tag,dict) and isinstance(tag.get('text'),str) and tag['text'] not in tags:tags.append(tag['text'])
    return fields,tags

def observation(user,identifier,profile_url,observed_at,raw_path,raw_sha256):
    public={k:user[k] for k in PUBLIC_KEYS if k in user}
    fields,tags=fields_from_user(public,identifier,profile_url)
    return {'douyin_id':identifier,'profile_url':profile_url,'observed_at':observed_at,'identity_verified':True,
            'collection_method':METHOD,'login_used':False,'source_endpoint':ENDPOINT,
            'fields':fields,'field_status':{k:'observed' if v is not None else 'not_returned' for k,v in fields.items()},
            'other_tags':tags,'api_user_public':public,'raw_header_text':json.dumps(public,ensure_ascii=False),
            'raw_header_evidence_type':'official_api_json_not_rendered_dom',
            'raw_response_path':str(raw_path),'raw_response_sha256':raw_sha256,
            'profile_review_pending':False,'visual_review_pending':False,
            'profile_visibility':'private' if public.get('secret')==1 else 'public',
            'works_count_current':None if public.get('secret')==1 else public.get('aweme_count')}

def validate_api_observation(data):
    if data.get('collection_method')!=METHOD or data.get('login_used') is not False or data.get('source_endpoint')!=ENDPOINT:
        raise ValueError('api_evidence_provenance_missing')
    fields,tags=fields_from_user(data.get('api_user_public') or {},data['douyin_id'],data['profile_url'])
    expected={k:'observed' if v is not None else 'not_returned' for k,v in fields.items()}
    if data.get('fields')!=fields or data.get('other_tags')!=tags or data.get('field_status')!=expected:
        raise ValueError('api_fields_do_not_match_response')
    if not data.get('identity_verified') or not data.get('observed_at') or not data.get('raw_response_path') or not re.fullmatch('[0-9a-f]{64}',data.get('raw_response_sha256','')):
        raise ValueError('api_evidence_receipt_missing')
    if json.loads(data.get('raw_header_text','{}'))!=data['api_user_public']:raise ValueError('api_evidence_text_mismatch')
    return data
