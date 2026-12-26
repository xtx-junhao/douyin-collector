"""Current-selection counters, independent of previous task modes."""
import sqlite3,time
from local_config import HERE,lanes
from app_policy import policy,selected_source,video_in_range,saved_video_date
from link_imports import direct_rows,mode_matches

def summary():
    p=policy();direct=p['input_mode']=='videos';total=done=0
    from content_sources import membership_ids
    ids={r['id'] for r in direct_rows()} if direct else membership_ids(selected_source(p))
    eligible={v for v in ids if video_in_range(saved_video_date(v),p) is True}
    for lane in lanes():
        with sqlite3.connect('file:'+str(HERE/lane['id']/'collection.sqlite3')+'?mode=ro',uri=True) as db:
            for identifier,state in db.execute("SELECT id,state FROM authors WHERE state!='assigned_elsewhere'"):
                if mode_matches(identifier,p['input_mode']):total+=1;done+=state in ('complete','range_complete','profile_complete','limit_complete')
    counts={'metadata':{},'comments':{}};downloads={};failures=[];activity=[];saved_bytes=0;current=[]
    path=HERE/'pipeline_runtime/queue.sqlite3'
    if path.exists():
        with sqlite3.connect('file:'+str(path)+'?mode=ro',uri=True,timeout=2) as db:
            for kind,vid,state,error,retry in db.execute('SELECT kind,id,state,error,retry FROM jobs'):
                if vid not in ids:continue
                counts[kind][state]=counts[kind].get(state,0)+1
                if state=='pending' and error:failures.append((kind,error,retry))
            if direct:
                for at,vid in db.execute("SELECT min(at),id FROM events WHERE kind='metadata' AND ok=1 GROUP BY id HAVING min(at)>=?",(time.time()-3600,)):
                    if vid in ids:activity.append((at,'saved',1))
    path=HERE/'download_runtime/queue.sqlite3'
    if path.exists():
        with sqlite3.connect('file:'+str(path)+'?mode=ro',uri=True,timeout=2) as db:
            for vid,state,size,total_bytes,error in db.execute('SELECT id,state,bytes,total,error FROM jobs ORDER BY state=\'running\' DESC'):
                if vid not in ids:continue
                downloads[state]=downloads.get(state,0)+1
                if state=='done':saved_bytes+=size
                if len(current)<8 and (state=='running' or error):current.append({'id':vid,'bytes':size,'total':total_bytes,'error':error})
    grouped={}
    for kind,error,retry in failures:
        row=grouped.setdefault((kind,error),{'kind':kind,'error':error,'count':0,'retry_at':retry});row['count']+=1;row['retry_at']=min(row['retry_at'],retry)
    if direct:total=len(ids);done=counts['metadata'].get('done',0)+counts['metadata'].get('excluded',0)
    return {'total':total,'done':done,'videos':len(eligible),'counts':counts,'downloads':downloads,'download_status':{'saved_bytes':saved_bytes,'current':current},'activity':activity,'failures':sorted(grouped.values(),key=lambda r:-r['count'])[:10]}
