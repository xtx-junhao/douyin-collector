"""Header-driven roster imports; keep lookup alternatives attached to one person."""
import hashlib,re
from link_imports import canonical,profile_key,profile_target

ID_HEADERS={'抖音号','douyin_id','抖音id','抖音ID','账号'}
NAME_HEADERS={'名称','昵称','nickname','name','博主昵称','博主名称','作者名称'}
URL_HEADERS={'主页链接','homepage','profile_url'}

def aliases(row):
    out={('key',row['douyin_id'])}
    if row.get('lookup_id'):out.add(('id',row['lookup_id']))
    elif not row['douyin_id'].startswith(('link_','name_','keyword_')):out.add(('id',row['douyin_id']))
    if row.get('homepage'):out.add(('url',row['homepage']))
    if not row.get('homepage') and not row.get('lookup_id') and row['douyin_id'].startswith('name_'):out.add(('name',row.get('lookup_name')))
    return out

def known_aliases(identifiers):
    out=set()
    for identifier in identifiers:
        target=profile_target(identifier)
        out.update(aliases({'douyin_id':identifier,'lookup_id':target.get('lookup_id') or target.get('actual_id'),'lookup_name':target.get('lookup_name'),'homepage':target.get('url')}))
    return out

def parse(rows,kind):
    header=[str(x or '').strip() for x in rows[0]]
    groups={'lookup_id':ID_HEADERS,'lookup_name':NAME_HEADERS,'homepage':URL_HEADERS}
    columns={key:[i for i,x in enumerate(header) if x in values] for key,values in groups.items()}
    if any(len(v)>1 for v in columns.values()):raise ValueError('表头存在重复列，请每种信息只保留一列')
    has_header=any(columns.values())
    if kind=='roster' and not has_header:raise ValueError('文件第一行请填写列名：抖音号、名称、主页链接；可只保留有数据的列')
    if not has_header:columns={key:[0] if key=={'authors':'lookup_id','homepage':'homepage','names':'lookup_name'}[kind] else [] for key in groups}
    start=1 if has_header else 0;valid=[];invalid=[];duplicates=0;seen={}
    for n,row in enumerate(rows[start:],start+1):
        if not row or all(x is None or str(x).strip()=='' for x in row):continue
        values={key:(row[index[0]] if index and index[0]<len(row) else '') for key,index in columns.items()}
        account=values['lookup_id']
        if isinstance(account,(float,bool)) or isinstance(account,int) and len(str(account))>15:
            invalid.append({'line':n,'reason':'数字账号可能被Excel改变精度，请将抖音号列设为文本'});continue
        account=str(account or '').strip();name=str(values['lookup_name'] or '').strip();url=str(values['homepage'] or '').strip()
        if not has_header and kind=='authors' and '://' in account:url=account;account=''
        try:
            if account and not re.fullmatch(r'[A-Za-z0-9_.-]{1,64}',account):raise ValueError('抖音号格式无效')
            if len(name)>150:raise ValueError('名称最多150个字符')
            if url:url=canonical(url,'homepage')
            if not (account or name or url):raise ValueError('至少填写抖音号、名称、主页链接中的一项')
        except ValueError as error:invalid.append({'line':n,'reason':str(error)});continue
        identifier=account or (profile_key(url) if url else 'name_'+hashlib.sha256(name.encode()).hexdigest()[:24])
        entry={'douyin_id':identifier,'nickname':name,'lookup_id':account,'lookup_name':name,'homepage':url}
        keys=aliases(entry);matches={seen[key] for key in keys if key in seen}
        if matches:
            if len(matches)>1 or any(previous.get(key) and entry.get(key) and previous[key]!=entry[key] for index in matches for previous in [valid[index]] for key in ('lookup_id','homepage')):
                invalid.append({'line':n,'reason':'该行与已有行的抖音号或主页链接冲突，请核对后重新导入'});continue
            duplicates+=1
            if len(matches)==1:
                index=next(iter(matches));previous=valid[index]
                for key in ('nickname','lookup_id','lookup_name','homepage'):
                    if not previous.get(key):previous[key]=entry[key]
                for key in aliases(previous)|keys:seen[key]=index
            continue
        index=len(valid);valid.append(entry)
        for key in keys:seen[key]=index
    return valid,invalid,duplicates
