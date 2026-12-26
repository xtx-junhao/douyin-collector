"""Start only the named tasks in this independent source tree."""
import os
from pathlib import Path
import runpy
import sys

ENGINE = Path(__file__).resolve().parent / "engine"
TASKS = {"desktop_export.py", "browser_session.py", "publish_bridge.py",
         "durable_pipeline.py", "video_downloads.py"}


def main():
    if len(sys.argv) < 4 or sys.argv[1] != "--data-work":
        raise SystemExit("请从本地面板启动")
    script = Path(sys.argv[3]).resolve()
    if script.parent != ENGINE or script.name not in TASKS:
        raise SystemExit("不支持此任务")
    sys.path.insert(0, str(ENGINE))
    from source_mode import data_work, require_online
    if Path(sys.argv[2]).resolve() != data_work():
        raise SystemExit("数据目录不匹配")
    if script.name != "desktop_export.py":
        require_online()
    sys.argv = sys.argv[3:]
    runpy.run_path(str(script), run_name="__main__")


if __name__ == "__main__":
    main()
