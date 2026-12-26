"""Window actions are performed by the owning lane, never by global Edge title."""
import asyncio,ctypes,os,time,uuid
from ctypes import wintypes as w
from local_config import HERE,read,atomic

def descendant_pids(root,parents):
    owned={root}
    while True:
        found={pid for pid,parent in parents.items() if parent in owned}
        if found<=owned:return owned
        owned|=found

def owned_windows():
    k=ctypes.WinDLL('kernel32',use_last_error=True);u=ctypes.WinDLL('user32',use_last_error=True)
    class Entry(ctypes.Structure):
        _fields_=[('size',w.DWORD),('usage',w.DWORD),('pid',w.DWORD),('heap',ctypes.c_size_t),('module',w.DWORD),('threads',w.DWORD),('parent',w.DWORD),('priority',w.LONG),('flags',w.DWORD),('exe',w.WCHAR*260)]
    k.CreateToolhelp32Snapshot.argtypes=[w.DWORD,w.DWORD];k.CreateToolhelp32Snapshot.restype=w.HANDLE
    k.Process32FirstW.argtypes=[w.HANDLE,ctypes.POINTER(Entry)];k.Process32NextW.argtypes=k.Process32FirstW.argtypes;k.CloseHandle.argtypes=[w.HANDLE]
    handle=k.CreateToolhelp32Snapshot(2,0);parents={}
    try:
        entry=Entry();entry.size=ctypes.sizeof(entry);ok=k.Process32FirstW(handle,ctypes.byref(entry))
        while ok:parents[entry.pid]=entry.parent;ok=k.Process32NextW(handle,ctypes.byref(entry))
    finally:k.CloseHandle(handle)
    pids=descendant_pids(os.getpid(),parents);windows=[]
    u.GetWindowThreadProcessId.argtypes=[w.HWND,ctypes.POINTER(w.DWORD)];u.IsWindowVisible.argtypes=[w.HWND];u.GetClassNameW.argtypes=[w.HWND,w.LPWSTR,ctypes.c_int]
    callback_type=ctypes.WINFUNCTYPE(w.BOOL,w.HWND,w.LPARAM)
    @callback_type
    def visit(hwnd,_):
        pid=w.DWORD();u.GetWindowThreadProcessId(hwnd,ctypes.byref(pid));name=ctypes.create_unicode_buffer(256);u.GetClassNameW(hwnd,name,256)
        if pid.value in pids and u.IsWindowVisible(hwnd) and name.value.startswith('Chrome_WidgetWin'):windows.append(hwnd)
        return True
    u.EnumWindows.argtypes=[callback_type,w.LPARAM];u.EnumWindows(visit,0)
    return windows

def operate(action):
    windows=owned_windows()
    if not windows:return 'not_found'
    u=ctypes.WinDLL('user32',use_last_error=True);u.ShowWindow.argtypes=[w.HWND,ctypes.c_int];u.SetForegroundWindow.argtypes=[w.HWND];u.GetForegroundWindow.restype=w.HWND
    if action=='minimize':
        for hwnd in windows:u.ShowWindow(hwnd,6)
        return 'minimized'
    hwnd=windows[0];u.ShowWindow(hwnd,9);u.SetForegroundWindow(hwnd)
    if u.GetForegroundWindow()==hwnd:return 'focused'
    u.FlashWindow.argtypes=[w.HWND,w.BOOL];u.FlashWindow(hwnd,True);return 'flashed'

async def manage(context,get_page,runtime,lane_name):
    prefix='【'+lane_name+' · 抖音采集助手】'
    while not (runtime/'STOP').exists():
        try:
            progress=read(runtime/'progress.json');state=progress.get('state','')
            label='需要验证' if state in ('waiting_verification','waiting_manual_access') else '等待登录' if (runtime/'WAIT_ACCOUNT_LOGIN').exists() or state=='waiting_login' else '已暂停' if (runtime/'CONTROL_PAUSE').exists() else {'waiting_site_recovery':'稍后重试','author_cooldown':'休息中','queue_finished':'已完成'}.get(state,'采集中')
            from account_identity import status as account_status
            account=account_status(runtime,True)
            account_label=(' · '+account['nickname']) if account.get('nickname') else ''
            title=prefix+account_label+' '+label+' | '
            for page in context.pages:
                if page.is_closed():continue
                await page.evaluate("({prefix,title})=>{let v=document.title;if(!v.startsWith(prefix))window.__collectorOriginalTitle=v;document.title=title+(window.__collectorOriginalTitle||'抖音');}",{'prefix':prefix,'title':title})
            for path in sorted((runtime/'window_commands').glob('*.json')):
                cmd=read(path);path.unlink(missing_ok=True)
                if time.time()-cmd.get('at',0)>15:continue
                if cmd['action']=='focus':await get_page().bring_to_front()
                result=await asyncio.to_thread(operate,cmd['action'])
                atomic(runtime/'window_results'/(cmd['id']+'.json'),{'result':result,'at':time.time()})
        except Exception as error:atomic(runtime/'window_error.json',{'at':time.time(),'error':type(error).__name__})
        await asyncio.sleep(1)

def request(identifier,action):
    import collector_control as ctl
    ctl.get_lane(identifier);r=HERE/identifier
    if action not in ('focus','minimize'):raise ValueError('窗口操作无效')
    if not ctl.alive(read(r/'process.json').get('pid')):raise ValueError('本路窗口尚未打开，请先点击“打开账号”。')
    token=uuid.uuid4().hex;atomic(r/'window_commands'/(token+'.json'),{'id':token,'action':action,'at':time.time()})
    deadline=time.monotonic()+5
    while time.monotonic()<deadline:
        result=read(r/'window_results'/(token+'.json'))
        if result:
            messages={'focused':'已显示对应账号窗口。','flashed':'对应窗口已在任务栏闪烁，请点击它。','minimized':'账号窗口已收起，采集会继续。','not_found':'窗口正在准备，请稍后再点显示窗口。'}
            return {'message':messages[result['result']],'window_result':result['result']}
        time.sleep(.1)
    return {'message':'窗口正在准备，请稍后再点显示窗口。','window_result':'pending'}
