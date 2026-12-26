"""Consistent lane snapshots and selected, timestamped local deliveries."""
import csv,datetime,json,os,sqlite3,time,uuid
from pathlib import Path
from local_config import HERE,ROOT,settings,read,atomic
from app_policy import policy,DETAILS,PROFILE_FIELDS,DIRECTORY_FIELDS,COMMENT_FIELDS,video_in_range,saved_video_date,detail_value

def cell(value):
    if isinstance(value,(dict,list)):value=json.dumps(value,ensure_ascii=False)
    text='' if value is None else str(value)
    # Prevent spreadsheet formula execution from public text or imported names.
    return "'"+text if text.lstrip().startswith(('=','+','-','@')) or text.startswith(('\t','\r','\n')) else text

def export_now():
    from source_mode import output_path
    c=settings();p=policy();options=c['export'];base=output_path(options['folder'])
    name=datetime.datetime.now(datetime.timezone(datetime.timedelta(hours=8))).strftime('%Y%m%d_%H%M%S')+'_'+uuid.uuid4().hex[:6];stage=base/('.pending_'+name)
    atomic(ROOT/'export_status.json',{'state':'running','at':time.time()})
    creators={};works={};members=set()
    from app_policy import selected_source
    from link_imports import direct_rows,mode_matches,display_target,display_id
    from content_sources import LABELS
    source=selected_source(p)
    try:
        base.mkdir(parents=True,exist_ok=True);stage.mkdir()
        # Archived lanes contribute only to historical delivery, not live counters.
        for lane in c['lanes']+c.get('archived_lanes',[]):
            path=HERE/lane['id']/'collection.sqlite3'
            if not path.exists():continue
            db=sqlite3.connect('file:'+str(path)+'?mode=ro',uri=True);db.row_factory=sqlite3.Row
            try:
                db.execute('BEGIN')
                for row in db.execute("SELECT * FROM authors WHERE state!='assigned_elsewhere'"):
                    row=dict(row);row['线路']=lane['name'];creators[row['id']]=row
                for row in db.execute('SELECT * FROM works'):works[row['id']]=dict(row)
                if db.execute("SELECT 1 FROM sqlite_master WHERE name='member_sources'").fetchone():
                    members.update((r[0],r[1]) for r in db.execute('SELECT author,work FROM member_sources WHERE source=?',(source,)))
                elif source=='works':members.update((r[0],r[1]) for r in db.execute('SELECT author,work FROM members'))
            finally:db.close()
        roster=sqlite3.connect('file:'+str(HERE/'collection.sqlite')+'?mode=ro',uri=True)
        try:
            for rank,nickname,identifier in roster.execute('SELECT source_rank,nickname,douyin_id FROM creators'):
                creators.setdefault(identifier,{'id':identifier,'nickname':nickname,'rank':rank,'state':'pending'})
        finally:roster.close()
        creators={k:v for k,v in creators.items() if mode_matches(k,p['input_mode'])}
        members={(a,v) for a,v in members if a in creators}
        selected_ids={v for a,v in members}
        works={k:v for k,v in works.items() if k in selected_ids}
        if p['input_mode']=='videos':
            works={r['id']:{'id':r['id'],'kind':'video','raw':json.dumps({'url':r['url']})} for r in direct_rows()}
        works={vid:row for vid,row in works.items() if video_in_range(saved_video_date(vid),p) is True}
        members={(a,v) for a,v in members if v in works}
        totals={};files=[]
        def output(title,headers,rows):
            count=0;parts=[];csvfile=(stage/(title+'.csv')).open('w',encoding='utf-8-sig',newline='');writer=csv.DictWriter(csvfile,fieldnames=headers);writer.writeheader()
            jf=(stage/(title+'.jsonl')).open('w',encoding='utf-8') if 'jsonl' in options['formats'] else None
            wb=None;sheet=None;part=1;part_rows=0
            if 'xlsx' in options['formats']:
                from openpyxl import Workbook
                wb=Workbook(write_only=True);sheet=wb.create_sheet(title);sheet.append(headers)
            try:
                for row in rows:
                    row={k:row.get(k) for k in headers}
                    clean={k:cell(row.get(k)) for k in headers};writer.writerow(clean);count+=1
                    if jf:jf.write(json.dumps(row,ensure_ascii=False)+'\n')
                    if wb:
                        if part_rows>=1000000:
                            filename=title+f'_{part}.xlsx';wb.save(stage/filename);parts.append((filename,part_rows));part+=1;wb=Workbook(write_only=True);sheet=wb.create_sheet(title);sheet.append(headers);part_rows=0
                        sheet.append([clean[k] for k in headers]);part_rows+=1
                if wb:
                    filename=title+f'_{part}.xlsx';wb.save(stage/filename);parts.append((filename,part_rows))
            finally:csvfile.close();jf and jf.close()
            totals[title]=count
            parts.append((title+'.csv',count))
            if jf:parts.append((title+'.jsonl',count))
            for filename,rows_count in parts:
                path=stage/filename
                files.append({'name':filename,'rows':rows_count,'fields':len(headers),'bytes':path.stat().st_size,'at':path.stat().st_mtime})
        ordered=sorted(creators.values(),key=lambda x:x.get('rank',0))
        if p['input_mode']!='videos':output('搜索进度' if p['input_mode']=='keywords' else '博主进度',['来源对象','昵称','状态','原因','线路'],({'来源对象':display_target(r['id']),'昵称':r.get('nickname'),'状态':r['state'],'原因':__import__('review_operations').guidance(r.get('error')),'线路':r.get('线路')} for r in ordered))
        if p['profile']:
            def profiles():
                for r in ordered:
                    data=json.loads(r.get('profile_json') or '{}');f=data.get('fields',{})
                    yield {'抖音号':f.get('official_douyin_id_display') or display_id(r['id']) or None,'昵称':f.get('nickname_display') or r.get('nickname'),'关注数':f.get('following_display'),'粉丝数':f.get('followers_display'),'获赞数':f.get('total_likes_display'),'简介':f.get('bio_display'),'属地':f.get('ip_location_display'),'性别':f.get('gender_display'),'认证':f.get('verification_display'),'来源':data.get('profile_url'),'字段状态':data.get('field_status'),'采集时间':data.get('observed_at') or data.get('captured_at')}
            output('博主资料',['抖音号','昵称']+[PROFILE_FIELDS[k] for k in p['profile_fields']]+['来源','字段状态','采集时间'],profiles())
        if p['directory']:
            def videos():
                for vid,row in works.items():
                    raw=json.loads(row['raw']);meta=read(HERE/'guest_metadata'/(vid+'.json')).get('metadata',{}) if p['metadata'] else {}
                    stamp=saved_video_date(vid) or raw.get('create_time')
                    day=datetime.datetime.fromtimestamp(stamp,datetime.timezone(datetime.timedelta(hours=8))).isoformat() if stamp else None
                    yield {'视频编号':vid,'采集来源':LABELS.get(source,'关键词搜索'),'类型':row['kind'],'链接':raw.get('url'),'目录文字':raw.get('text'),'发布日期':day[:10] if day else None,'是否置顶':raw.get('pinned'),**{DETAILS[k]:(day[:19].replace('T',' ') if day else None) if k=='create_time' else detail_value(meta,k) for k in p['details'] if p['metadata']}}
            output('视频记录',['视频编号','采集来源']+[DIRECTORY_FIELDS[k] for k in p['directory_fields'] if k!='publish_time' or not (p['metadata'] and 'create_time' in p['details'])]+([DETAILS[k] for k in p['details']] if p['metadata'] else []),videos())
            if p['input_mode']!='videos':output('来源视频对应',['来源对象','视频编号','采集来源'],({'来源对象':display_target(a),'视频编号':v,'采集来源':LABELS.get(source,'关键词搜索')} for a,v in sorted(members)))
        if p['comments']:
            def comments():
                for path in (HERE/'guest_comments').glob('*.json'):
                    if path.stem not in works or video_in_range(saved_video_date(path.stem),p) is not True:continue
                    data=read(path)
                    for r in data.get('comments',[])+data.get('replies',[]):
                        yield {'视频编号':path.stem,'评论编号':r.get('comment_id') or r.get('cid'),'父评论编号':r.get('parent_comment_id'),'层级':r.get('comment_level',1),**{label:r.get(key) for key,label in COMMENT_FIELDS.items()},'昵称':r.get('nickname') or (r.get('user') or {}).get('nickname')}
            output('评论样本',['视频编号','评论编号','父评论编号','层级']+[COMMENT_FIELDS[k] for k in p['comment_fields']],comments())
        output('采集进度',['项目','记录数'],({'项目':k,'记录数':v} for k,v in list(totals.items())))
        (stage/'使用说明.txt').write_text(('合成演示数据，请勿用于真实研究。\n' if (HERE.parent/'.synthetic').exists() else '')+'本目录仅包含本次选择的采集项目。历史原始数据保留在用户数据目录。\n空值表示未取得，不代表零。目录结束必须有真实末页证据。各表不可直接相加。\nCSV供大批量使用，XLSX每100万行分卷。评论包含实际取得的样本，数量不保证达到上限。\n资料仅采集官网公开可见内容；登录与验证由使用者完成。\n时间按北京时间导出。评论时间保留网页原值。长编号在电子表格中请以文本导入。导出文件可能含个人信息，仅限获准用途。\n',encoding='utf-8')
        final=base/name;stage.rename(final)
        info=final/'使用说明.txt';files.append({'name':info.name,'rows':None,'fields':None,'bytes':info.stat().st_size,'at':info.stat().st_mtime})
        receipt={'state':'complete','at':time.time(),'folder':str(final),'tables':totals,'files':files,'selection':p}
        atomic(ROOT/'export_status.json',receipt);atomic(ROOT/'last_export.json',receipt)
        return {'message':'导出完成：'+str(final),'receipt':receipt}
    except Exception as e:
        atomic(ROOT/'export_status.json',{'state':'error','at':time.time(),'error':type(e).__name__,'message':'导出未完成，已保留暂存及以前成功的导出'})
        raise

if __name__=='__main__':
    import msvcrt
    lock=(ROOT/'export.lock').open('a+b')
    try:
        lock.seek(0);msvcrt.locking(lock.fileno(),msvcrt.LK_NBLCK,1)
        export_now()
    finally:lock.close()
