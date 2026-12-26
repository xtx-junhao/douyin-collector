"""Validate user-owned proxy endpoints without exposing credentials in status."""
import hashlib,json,math,uuid,time,re,ipaddress
from urllib.parse import urlsplit,urlunsplit,quote

def configured(c):
    return bool(c.get('extraction_url')) if c.get('mode','extract')=='extract' else bool(c.get('endpoints'))

def identity(c):return hashlib.sha256(json.dumps(c,sort_keys=True).encode()).hexdigest()

def endpoint(value,username='',password='',protocol='http'):
    value=value.strip()
    if '://' not in value:
        parts=value.split(':')
        if '@' not in value and not value.startswith('[') and len(parts)>=4:
            host,port,user=parts[:3];secret=':'.join(parts[3:])
            if not user or not secret:raise ValueError('代理用户名和密码不能为空。')
            value=quote(user,safe='')+':'+quote(secret,safe='')+'@'+host+':'+port
        value=protocol+'://'+value
    try:
        u=urlsplit(value);port=u.port
        if u.scheme not in ('http','https','socks5','socks5h') or not u.hostname or not port or u.path not in ('','/') or u.query or u.fragment:raise ValueError()
        if any(c.isspace() for c in value):raise ValueError()
        if re.fullmatch(r'[0-9.]+',u.hostname):ipaddress.IPv4Address(u.hostname)
    except ValueError:raise ValueError('代理地址格式有误，请填写 协议://地址:端口。') from None
    if username or password:
        if not username:raise ValueError('填写代理密码时，请同时填写用户名。')
        host=('['+u.hostname+']') if ':' in u.hostname else u.hostname
        value=urlunsplit((u.scheme,quote(username,safe='')+':'+quote(password,safe='')+'@'+host+':'+str(port),'','',''))
    return value.rstrip('/')

def number(values,old,key,default,low,high,integer=False):
    value=values.get(key,old.get(key,default))
    try:
        if isinstance(value,bool):raise ValueError()
        value=float(value)
        if not math.isfinite(value) or not low<=value<=high or integer and not value.is_integer():raise ValueError()
    except (ValueError,TypeError):raise ValueError('代理次数、有效期或间隔设置超出范围。') from None
    return int(value) if integer else value

def public_settings(c,pool=None):
    """Only non-secret configuration is allowed in the status response."""
    return {'configured':configured(c),'mode':c.get('mode','extract'),'endpoint_count':len(c.get('endpoints',[])),
            'requests_per_ip':c.get('requests_per_ip',1 if c.get('mode','extract')=='extract' else 0),
            'lifetime_seconds':c.get('lifetime_seconds',0),'protocol':c.get('protocol','http'),
            'api_method':c.get('api_method','GET'),'list_path':c.get('list_path',''),
            'headers_configured':bool(c.get('api_headers')),'body_configured':bool(c.get('api_body')),
            'min_extraction_seconds':c.get('min_extraction_seconds',1.2),'rate_limit_retry_seconds':c.get('rate_limit_retry_seconds',2),
            'blocked_code':(pool or {}).get('blocked_code'),'retry_after':(pool or {}).get('retry_after')}

def validate(values,old):
    mode=values.get('mode',old.get('mode','extract'))
    if mode not in ('extract','fixed','list','gateway'):raise ValueError('代理类型无效')
    same=old.get('mode','extract')==mode
    result={'mode':mode,'revision':uuid.uuid4().hex}
    baseline=old if same else {}
    result['requests_per_ip']=number(values,baseline,'requests_per_ip',1 if mode=='extract' else 0,0,100000,True)
    result['lifetime_seconds']=number(values,baseline,'lifetime_seconds',0,0,604800,True)
    protocol=values.get('protocol',baseline.get('protocol','http'))
    if protocol not in ('http','https','socks5','socks5h'):raise ValueError('代理协议无效')
    result['protocol']=protocol
    if mode=='extract':
        address=str(values.get('extraction_url','')).strip() or (old.get('extraction_url','') if same else '')
        u=urlsplit(address)
        if u.scheme not in ('http','https') or not u.hostname:raise ValueError('请输入有效的代理提取链接')
        interval=number(values,baseline,'min_extraction_seconds',1.2,1.2,300);retry=number(values,baseline,'rate_limit_retry_seconds',2,2,3600)
        result.update(extraction_url=address,min_extraction_seconds=interval,rate_limit_retry_seconds=retry)
        method=values.get('api_method',baseline.get('api_method','GET'))
        if method not in ('GET','POST'):raise ValueError('提取请求请选择 GET 或 POST')
        result['api_method']=method
        headers=values.get('api_headers') or baseline.get('api_headers',{})
        if isinstance(headers,str):
            try:headers=json.loads(headers)
            except ValueError:raise ValueError('请求头请填写 JSON 对象，例如 {"Authorization":"Bearer …"}') from None
        if not isinstance(headers,dict) or len(headers)>20:raise ValueError('请求头格式有误')
        if any(not isinstance(k,str) or not re.fullmatch(r'[A-Za-z0-9-]+',k) or not isinstance(v,str) or len(v)>4096 or '\r' in v or '\n' in v or k.lower() in ('host','content-length','connection','transfer-encoding') for k,v in headers.items()):raise ValueError('请求头名称或内容无效')
        result['api_headers']={} if values.get('clear_api_auth') else headers
        body=values.get('api_body') or baseline.get('api_body','')
        if not isinstance(body,str) or len(body)>32768:raise ValueError('请求内容过长')
        result['api_body']='' if values.get('clear_api_auth') else body
        path=str(values.get('list_path',baseline.get('list_path',''))).strip()
        if len(path)>150 or path and not re.fullmatch(r'[A-Za-z0-9_]+(?:\.[A-Za-z0-9_]+)*',path):raise ValueError('列表路径使用 data.list 这样的点分隔格式')
        result['list_path']=path
        for k in ('username','password'):
            result[k]='' if values.get('clear_proxy_auth') else str(values.get(k) or baseline.get(k,''))
        if result['password'] and not result['username']:raise ValueError('填写代理密码时，请同时填写用户名。')
    else:
        raw=str(values.get('addresses' if mode=='list' else 'address','')).strip()
        if not raw:
            if not same or not old.get('endpoints'):raise ValueError('请填写代理地址')
            if protocol!=old.get('protocol','http'):raise ValueError('更换代理协议时，请一并填写代理地址。')
            if values.get('username') or values.get('password'):raise ValueError('修改账号密码时，请一并填写代理地址。')
            result['endpoints']=old['endpoints']
        else:
            lines=[x.strip() for x in raw.splitlines() if x.strip()]
            if len(lines)>500 or mode!='list' and len(lines)!=1:raise ValueError('固定代理和网关填写一个地址；代理列表最多500个。')
            result['endpoints']=list(dict.fromkeys(endpoint(x,str(values.get('username','')),str(values.get('password','')),protocol) for x in lines))
    # Editing timing settings must not renew an exhausted/expired endpoint.
    result['lease_id']=baseline.get('lease_id',baseline.get('revision',uuid.uuid4().hex))
    source_changed=mode=='extract' and any(result.get(k)!=baseline.get(k,{} if k=='api_headers' else 'GET' if k=='api_method' else 'http' if k=='protocol' else '') for k in ('extraction_url','api_method','api_headers','api_body','username','password','list_path','protocol'))
    if not same or values.get('reset_usage') or source_changed or mode!='extract' and result.get('endpoints')!=old.get('endpoints'):
        result['lease_id']=uuid.uuid4().hex
    return result
