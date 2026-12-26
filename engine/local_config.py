"""Local configuration shared by the collectors and the independent manager."""
import json, os, re, uuid, shutil, time
from pathlib import Path

CODE = Path(__file__).resolve().parent
from source_mode import data_work
HERE = data_work()
ROOT = HERE / 'standalone_runtime'
CONFIG = ROOT / 'settings.json'
DEFAULT_LANES = [('browser_runtime','edge','第1路'),('sidebar_runtime','sidebar','第2路'),('third_runtime','third','第3路')]

def worker_command(script, *args):
    import sys
    entry = CODE.parent / 'worker.py'
    return [sys.executable, '-I', '-B', '-X', 'utf8', str(entry), '--data-work', str(HERE), str(CODE / script), *args]
TIMING = {'minimum_scroll_seconds':(1,300), 'between_authors_seconds':(1,3600),
          'site_retry_seconds':(30,86400),'works_retry_seconds':(30,86400),
          'author_long_pause_interval_seconds':(60,86400),'author_long_pause_seconds':(1,3600)}

def read(path, default=None):
    # On Windows an atomic rename can transiently deny a concurrent reader.
    # Only retry sharing/access conflicts. A persistent failure must surface.
    path = Path(path)
    for delay in (.01,.02,.04,.08,.16,None):
        try:
            return json.loads(path.read_text(encoding='utf-8-sig'))
        except FileNotFoundError:
            return {} if default is None else default
        except PermissionError:
            if delay is None:
                raise
            time.sleep(delay)

def atomic(path, value):
    path=Path(path);path.parent.mkdir(parents=True,exist_ok=True)
    temp=path.with_name(path.name+'.'+uuid.uuid4().hex+'.tmp')
    try:
        temp.write_text(json.dumps(value,ensure_ascii=False,indent=2),encoding='utf-8')
        if path==CONFIG and path.exists():
            # Only back up a parseable previous configuration. Keep the good copy
            # if an interrupted external edit left settings.json malformed.
            try:json.loads(path.read_text(encoding='utf-8-sig'))
            except (ValueError,OSError):pass
            else:shutil.copy2(path,path.with_suffix('.json.bak'))
        for attempt in range(40):
            try:
                os.replace(temp,path);break
            except PermissionError:
                if attempt==39:raise
                time.sleep(.05)
    finally:temp.unlink(missing_ok=True)

def settings():
    try:return read(CONFIG)
    except (ValueError,UnicodeError):
        backup=CONFIG.with_suffix('.json.bak')
        if not backup.exists():raise ValueError('设置文件损坏且无可用备份，请保留数据目录后联系维护人员')
        recovered=read(backup)
        shutil.copy2(CONFIG,CONFIG.with_name('settings.damaged.'+uuid.uuid4().hex+'.json'))
        atomic(CONFIG,recovered)
        atomic(ROOT/'configuration_recovery.json',{'restored':True,'reason':'invalid_settings_json','previous_file_retained':True})
        return recovered

def lanes():
    configured=settings().get('lanes')
    if configured is not None:return configured
    return [dict(id=f,owner_key=k,name=n,desired='running') for f,k,n in DEFAULT_LANES if (HERE/f/'collection.sqlite3').exists()]

def lane_id(value):
    if not isinstance(value,str) or not re.fullmatch(r'(browser_runtime|sidebar_runtime|third_runtime|lane_[a-z0-9]{8}_runtime)',value):
        raise ValueError('线路标识无效')
    return value

def validate_timing(values):
    if set(values)-set(TIMING):raise ValueError('存在不支持的间隔字段')
    result={}
    for key,value in values.items():
        low,high=TIMING[key]
        if isinstance(value,bool) or not isinstance(value,(int,float)) or not low<=value<=high:
            raise ValueError(f'{key} 应为 {low} 至 {high} 秒')
        result[key]=float(value)
    return result

def export_options():
    return {'interval_seconds':18000,'folder':str(HERE.parent/'exports'),
            'formats':['csv'],'xlsx_max_data_rows':1000000,
            **settings().get('export',{})}

def export_interval():return int(export_options()['interval_seconds'])
