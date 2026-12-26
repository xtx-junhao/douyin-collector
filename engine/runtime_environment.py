"""Resolve the user's installed browser without developer-machine paths."""
import os, sysconfig, shutil
from pathlib import Path

def find_edge():
    candidates=[]
    try:
        import winreg
        for hive in (winreg.HKEY_CURRENT_USER,winreg.HKEY_LOCAL_MACHINE):
            for view in (winreg.KEY_WOW64_64KEY,winreg.KEY_WOW64_32KEY):
                try:
                    with winreg.OpenKey(hive,r'Software\Microsoft\Windows\CurrentVersion\App Paths\msedge.exe',0,winreg.KEY_READ|view) as key:
                        candidates.append(Path(winreg.QueryValue(key,None).strip('"')))
                except OSError:pass
    except ImportError:pass
    for variable in ('PROGRAMFILES(X86)','PROGRAMFILES','LOCALAPPDATA'):
        folder=os.environ.get(variable)
        if folder:candidates.append(Path(folder)/'Microsoft/Edge/Application/msedge.exe')
    return next((p for p in candidates if p.is_file()),None)

def summary(folder):
    return {'edge_installed':find_edge() is not None,
            'system_supported':os.name=='nt' and sysconfig.get_platform().lower()=='win-amd64',
            'free_mb':shutil.disk_usage(folder).free//(1024*1024)}
