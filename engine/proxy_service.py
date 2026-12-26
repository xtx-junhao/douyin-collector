"""Parse authorized provider responses without logging endpoints or credentials."""
import ipaddress
import json
import time
import math
from datetime import datetime,timezone
from urllib.parse import quote


class ProxyServiceError(RuntimeError):
    def __init__(self, code, diagnostic_reason=None, diagnostic_details=None, retry_after=None):
        self.service_code = code if isinstance(code, int) else None
        self.diagnostic_reason = diagnostic_reason
        self.diagnostic_details = diagnostic_details
        self.retry_after = retry_after
        super().__init__('proxy_service_' + str(code) if isinstance(code, int) else 'proxy_service_invalid_response')


def safe_entry_diagnostics(entries):
    """Classify only structure; never return entry text, endpoints or auth values."""
    reasons = {}
    for entry in entries:
        reason = None
        if not isinstance(entry, str):
            reason = 'entry_not_string'
        else:
            endpoint, separator, lifetime = entry.strip().partition(',')
            parts = endpoint.split(':')
            if len(parts) not in (2, 4):
                reason = 'endpoint_shape'
            else:
                try:
                    ipaddress.IPv4Address(parts[0])
                except ValueError:
                    reason = 'address_not_ipv4'
                if reason is None:
                    try:
                        if not parts[1].isdigit() or not 1 <= int(parts[1]) <= 65535:
                            reason = 'invalid_port'
                    except ValueError:
                        reason = 'invalid_port'
                if reason is None:
                    try:
                        ttl = float(lifetime.strip()) if separator else 100.0
                        if not 0 < ttl < 86400:
                            reason = 'ttl_out_of_range'
                    except (ValueError, OverflowError):
                        reason = 'ttl_not_numeric'
                if reason is None and len(parts) == 4 and not all(parts[2:]):
                    reason = 'auth_field_empty'
        if reason:
            reasons[reason] = reasons.get(reason, 0) + 1
    return {'entry_count': len(entries), 'invalid_reason_counts': reasons,
            'invalid_entry_count': sum(reasons.values())}


def parse_entries(body, allow_partial=False, config=None):
    config=config or {}
    from proxy_options import endpoint
    text = body.decode('utf-8-sig') if isinstance(body, bytes) else body.lstrip('\ufeff')
    entries = None
    code = None
    response_format = 'text'
    if text.lstrip().startswith(('{','[')):
        try:
            payload = json.loads(text)
        except (ValueError, TypeError):
            raise ProxyServiceError(None, 'invalid_json') from None
        if isinstance(payload,dict):
            code=payload.get('code',payload.get('status'))
            if payload.get('success') is False or code is not None and str(code).lower() not in ('0','200','success','ok','true'):
                raise ProxyServiceError(int(code) if str(code).isdigit() else None,'provider_error')
        if config.get('list_path'):
            entries=payload
            try:
                for key in config['list_path'].split('.'):entries=entries[int(key)] if isinstance(entries,list) else entries[key]
            except (TypeError,KeyError,ValueError,IndexError):raise ProxyServiceError(None,'missing_configured_list') from None
        else:
            def find(value,depth=0):
                if isinstance(value,list):return value
                if isinstance(value,str):return value.splitlines()
                if isinstance(value,dict) and depth<4:
                    if any(k in value for k in ('ip','host','server','proxy','url')):return [value]
                    for key in ('proxy_list','ip_list','proxies','list','data','result','rows'):
                        if key in value:
                            found=find(value[key],depth+1)
                            if found is not None:return found
                return None
            entries=find(payload)
        if isinstance(entries,dict):entries=[entries]
        if isinstance(entries,str):entries=entries.splitlines()
        if not isinstance(entries,list):raise ProxyServiceError(None,'missing_proxy_list')
        response_format = 'json'
    else:
        entries = [line.strip() for line in text.splitlines() if line.strip()]
    if not entries:
        raise ProxyServiceError(None, 'empty_response_or_proxy_list')
    result = []
    for entry in entries[:5000]:
        try:
            observed=time.time();ttl=None
            user=config.get('username','');password=config.get('password','');protocol=config.get('protocol','http')
            if isinstance(entry,dict):
                user=entry.get('username',entry.get('user',user));password=entry.get('password',entry.get('pwd',password))
                address=entry.get('proxy') or entry.get('url')
                if not address:
                    host=entry.get('ip',entry.get('host',entry.get('server')));port=entry.get('port')
                    if not host:raise ValueError()
                    host=str(host)
                    if port:address=('['+host+']' if ':' in host and not host.startswith('[') else host)+':'+str(port)
                    else:address=host
                protocol=entry.get('protocol') or protocol
                raw_ttl=entry.get('ttl',entry.get('expire_seconds',entry.get('lifetime')))
                expiry=entry.get('expires_at',entry.get('expire_time',entry.get('expire')))
                if raw_ttl not in (None,''):ttl=float(raw_ttl)
                elif expiry not in (None,''):
                    try:
                        stamp=float(expiry)
                        if stamp>1e12:stamp/=1000
                    except (ValueError,TypeError):
                        date=datetime.fromisoformat(str(expiry).replace('Z','+00:00'))
                        stamp=date.timestamp()  # Provider's naive date uses local timezone.
                    ttl=stamp-observed
            else:
                address,separator,lifetime=entry.strip().partition(',')
                if separator:ttl=float(lifetime)
            cap=float(config.get('lifetime_seconds',0))
            if ttl is None:ttl=cap or 100.0
            if cap:ttl=min(ttl,cap)
            if not math.isfinite(ttl) or not 0<ttl<=604800:raise ValueError()
            proxy=endpoint(address,str(user if user is not None else ''),str(password if password is not None else ''),protocol)
            result.append({'proxy':proxy,'expires_at':observed+ttl,'ttl':ttl,'uses':0})
        except (ValueError, TypeError, AttributeError,OverflowError):
            if allow_partial:
                continue
            raise ProxyServiceError(None, 'invalid_proxy_entry',
                                    safe_entry_diagnostics(entries)) from None
    if not result:
        raise ProxyServiceError(None, 'invalid_proxy_entry',
                                safe_entry_diagnostics(entries)) from None
    summary = {'response_format':response_format,'service_code':code,
               'proxy_entries_returned':len(result),'minimum_ttl_seconds':min(row['ttl'] for row in result)}
    if len(result) != len(entries):
        summary['rejected_entries'] = safe_entry_diagnostics(entries)
    return result, summary
