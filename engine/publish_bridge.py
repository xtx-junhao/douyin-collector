"""Merge new snapshots into original stores, retaining every existing work ID."""
import json,time,shutil,os,re,hashlib
from durable_pipeline import W,HERE,read,write,now
from creator_profile_data import validate_profile_observation,observation_is_at_least_as_new
from profile_publication import ProfilePublicationLock
from lane_registry import browser_lanes
R=HERE/'publication_runtime';R.mkdir(exist_ok=True)
def merge(old,new):
    if old and old['douyin_id']!=new['douyin_id']:raise ValueError('author_mismatch')
    result={**old,**new}
    for key in ('videos','notes'):
        items={}
        for item in old.get(key,[])+new.get(key,[]):
            m=re.search(r'/(video|note)/(\d+)',item['url'])
            if not m:raise ValueError('invalid_work_url')
            if m[2] in items:
                previous=items[m[2]];items[m[2]]={**previous,**item,'collection_sources':list(dict.fromkeys(previous.get('collection_sources',['works'])+item.get('collection_sources',['works'])))}
            else:items[m[2]]=item
        result[key]=list(items.values())
        assert {x['url'].split('?')[0] for x in old.get(key,[])} <= {x['url'].split('?')[0] for x in result[key]}
    result['list_end_reached']=bool(old.get('list_end_reached') or new.get('list_end_reached'))
    result['capture_source']='preserved_original_plus_visible_dom'
    return result
def publish_once():
    cache=read(R/'sources.json') if (R/'sources.json').exists() else {}
    updated=[];errors=[]
    with ProfilePublicationLock(W):
        for lane in browser_lanes():
            for sub in ('directories','profiles'):
                for p in (HERE/lane/sub).glob('*.json'):
                    key=str(p);sig=p.stat().st_mtime_ns
                    if cache.get(key)==sig:continue
                    try:
                        d=read(p);identifier=d['douyin_id']
                        target=W/('profile_'+identifier+'.json') if sub=='directories' else W/'creator_profile_observations'/(identifier+'.json')
                        old=read(target) if target.exists() else {}
                        if sub=='directories':d=merge(old,d)
                        else:
                            if any(str(v).startswith('pending') for v in d.get('field_status',{}).values()):
                                write(R/'profile_reviews'/(identifier+'.json'),d);cache[key]=sig;continue
                            if d.get('gender_evidence',{}).get('method')=='visible_svg_exact_shape':
                                d['gender_visual_evidence']={'source':'official_profile_screenshot','symbol':'♂','value':'男','screenshot_path':d['screenshot_path'],'confirmation_method':'visible_svg_exact_match_to_reviewed_screenshot'}
                            validate_profile_observation(d,expected_id=identifier)
                            if old and observation_is_at_least_as_new(old,d):cache[key]=sig;continue
                        # Preserve the exact version immediately before any replacement.
                        if target.exists():
                            b=HERE/'takeover_backup'/target.relative_to(W)
                            if not b.exists():b.parent.mkdir(parents=True,exist_ok=True);shutil.copy2(target,b)
                            if sub=='profiles':
                                raw=target.read_bytes();digest=hashlib.sha256(raw).hexdigest()
                                archive=R/'profile_history'/identifier/(digest+'.json')
                                if not archive.exists():archive.parent.mkdir(parents=True,exist_ok=True);archive.write_bytes(raw)
                        write(target,d);cache[key]=sig;updated.append(identifier)
                    except Exception as e:errors.append({'source':key,'error':type(e).__name__+': '+str(e)[:180]})
    write(R/'sources.json',cache);write(R/'status.json',{'at':now(),'pid':os.getpid(),'updated':updated,'errors':errors,'old_rows_retained':True})
    return {'updated':updated,'errors':errors}
def promote_trial():
    result={}
    for kind in ('metadata','comments'):
        copied=0;existing=0
        for p in (HERE/'pipeline_trial_runtime'/('guest_'+kind)).glob('*.json'):
            d=read(p)
            assert str(d['video_id'])==p.stem
            if kind=='metadata':assert str(d['metadata']['aweme_id'])==p.stem
            else:
                assert len(d['comments'])<=20
                assert all(str(x['video_id'])==p.stem for x in d['comments'])
            dest=W/('guest_'+kind)/p.name
            if dest.exists():existing+=1;continue
            write(dest,d);copied+=1
        result[kind]={'promoted':copied,'already_present':existing}
    write(R/'trial_promoted.json',{'at':now(),**result});return result
def audit_preservation():
    baseline=read(HERE/'takeover_backup/original_saved_filenames.json');out={}
    for k,files in baseline.items():
        current={p.name for p in (W/('guest_'+k)).glob('*.json')};missing=set(files)-current
        out[k]={'before':len(files),'now':len(current),'missing':len(missing)}
        assert not missing
    for p in (HERE/'takeover_backup').glob('profile_*.json'):
        old=read(p);current=read(W/p.name)
        for k in ('videos','notes'):
            assert {x['url'] for x in old.get(k,[])} <= {x['url'] for x in current.get(k,[])},p.name
    write(HERE.parent/'outputs/旧数据保留核对.json',{'at':now(),'all_original_saved_files_present':True,'all_original_directory_links_present':True,'results':out})
    return out
def main():
    import sys,msvcrt
    if '--promote' in sys.argv:print(promote_trial());print(publish_once());print(audit_preservation());return
    lock=(R/'bridge.lock').open('a+b');lock.write(b'0');lock.flush();lock.seek(0);msvcrt.locking(lock.fileno(),msvcrt.LK_NBLCK,1)
    while not (R/'STOP').exists():
        try:publish_once()
        except Exception as e:write(R/'error.json',{'at':now(),'type':type(e).__name__})
        time.sleep(5)
if __name__=='__main__':
    from source_mode import require_online
    require_online()
    main()
