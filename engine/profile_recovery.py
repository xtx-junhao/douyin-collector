"""User-requested session replacement, preserving every profile and data file."""
import time,uuid
from pathlib import Path
from local_config import HERE,ROOT,CONFIG,read,atomic,settings
import collector_control as ctl

def stop_for_switch(item,generation):
    r=HERE/item['id'];ctl.set_desired(item['id'],'stopped');(r/'STOP').touch()
    deadline=time.monotonic()+120
    while ctl.alive(read(r/'process.json').get('pid')):
        if time.monotonic()>deadline:raise ValueError('本路仍在保存数据，请稍后再试。')
        if settings().get('stop_generation',0)!=generation:raise ValueError('已按你的停止操作取消重新登录。')
        time.sleep(.25)
    if settings().get('stop_generation',0)!=generation:raise ValueError('已按你的停止操作取消重新登录。')

def switch(identifier,restore=False,generation=None):
    if generation is None:generation=settings().get('stop_generation',0)
    if settings().get('stop_generation',0)!=generation:raise ValueError('已按停止操作取消重新登录。')
    item=ctl.get_lane(identifier);r=HERE/identifier
    if read(r/'progress.json').get('state')=='waiting_verification' and ctl.alive(read(r/'process.json').get('pid')):
        raise ValueError('请先在原窗口完成验证，再重新登录。')
    if (r/'PAUSE_SCHEDULER').exists():raise ValueError('本路正在计划暂停，请结束暂停后再试。')
    state=read(r/'profile_recovery.json');before=read(r/'browser_settings.json')
    rollback_circuit=read(r/'service_circuit.json');rollback_flags={f:(r/f).exists() for f in ('WAIT_ACCOUNT_LOGIN','CONTROL_PAUSE')}
    if restore:
        if not state.get('old_profile') or not Path(state['old_profile']).is_dir():raise ValueError('没有可恢复的旧登录资料。')
        if state.get('stage')=='restored':raise ValueError('已恢复旧登录资料。')
        target=state['before_settings'];state.update(stage='restoring',rollback_settings=before)
    else:
        if state.get('stage') in ('switching','waiting_login'):raise ValueError('请先完成新窗口中的登录，也可以恢复旧登录资料。')
        old=before.get('browser_profile_path') or str(r/'browser_profile');new=r/('recovery_profile_'+uuid.uuid4().hex[:12])
        state={'stage':'switching','at':time.time(),'old_profile':old,'new_profile':str(new),'before_settings':before,'rollback_settings':before,'before_circuit':read(r/'service_circuit.json')}
        target=dict(before,browser_profile_path=str(new))
    state.update(rollback_circuit=rollback_circuit,rollback_flags=rollback_flags)
    token=uuid.uuid4().hex;atomic(ROOT/'profile_recovery'/identifier/(token+'.json'),state);atomic(r/'profile_recovery.json',state)
    try:
        stop_for_switch(item,generation)
        Path(target.get('browser_profile_path',str(r/'browser_profile'))).mkdir(parents=True,exist_ok=True)
        atomic(r/'browser_settings.json',target)
        if restore:
            atomic(r/'service_circuit.json',state.get('before_circuit',{}))
            (r/'WAIT_ACCOUNT_LOGIN').unlink(missing_ok=True);atomic(r/'CONTROL_PAUSE',{'at':time.time(),'owner':'local_manager'});desired='paused';stage='restored'
        else:
            atomic(r/'service_circuit.json',{'version':2,'active':False,'failures':0})
            (r/'WAIT_ACCOUNT_LOGIN').touch();(r/'CONTROL_PAUSE').unlink(missing_ok=True);desired='login';stage='waiting_login'
        with ctl.LOCK:
            if settings().get('stop_generation',0)!=generation:raise ValueError('重新登录已取消，本路保持停止。')
            (r/'STOP').unlink(missing_ok=True);ctl.set_desired(identifier,desired);ctl.launch_lane(ctl.get_lane(identifier))
            state.update(stage=stage,switched_at=time.time());atomic(r/'profile_recovery.json',state)
    except Exception:
        atomic(r/'browser_settings.json',before);state.update(stage='switch_failed');atomic(r/'profile_recovery.json',state)
        restore_flags(r,state)
        (r/'STOP').touch();ctl.set_desired(identifier,'stopped');raise
    return {'message':'旧登录资料已恢复。本路已暂停，准备好后可继续。' if restore else '已打开全新浏览器窗口，不沿用旧登录信息。请扫码登录，再点击“登录完成，继续”。名单和采集进度已保留。'}

def restore_flags(r,state):
    atomic(r/'service_circuit.json',state.get('rollback_circuit',{}))
    for name,exists in state.get('rollback_flags',{}).items():
        if exists:
            if name=='CONTROL_PAUSE':atomic(r/name,{'at':time.time(),'owner':'local_manager'})
            else:(r/name).touch()
        else:(r/name).unlink(missing_ok=True)

def recover_interrupted():
    for item in ctl.lanes():
        r=HERE/item['id'];state=read(r/'profile_recovery.json')
        if state.get('stage') not in ('switching','restoring'):continue
        atomic(r/'browser_settings.json',state['rollback_settings']);(r/'STOP').touch();ctl.set_desired(item['id'],'stopped')
        restore_flags(r,state)
        state.update(stage='switch_failed');atomic(r/'profile_recovery.json',state)

def status(identifier,last=None):
    r=HERE/identifier;state=read(r/'profile_recovery.json')
    if not state:return {}
    stage=state['stage']
    if stage=='waiting_login' and not (r/'WAIT_ACCOUNT_LOGIN').exists():state['stage']='awaiting_save'
    loaded=read(r/'loaded_settings.json').get('settings',{}).get('browser_profile_path')
    if state['stage']=='awaiting_save' and loaded==state['new_profile'] and (last or {}).get('saved',0)>state['switched_at']:
        state.update(stage='verified_saved',verified_at=time.time())
    if state['stage']!=stage:atomic(r/'profile_recovery.json',state)
    return {'stage':state['stage'],'old_profile_available':Path(state['old_profile']).is_dir()}
