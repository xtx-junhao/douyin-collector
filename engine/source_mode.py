"""Runtime policy for the independent source edition."""
import importlib.util
import os
from pathlib import Path


class AccessPaused(RuntimeError):
    """A permission, verification or rate-limit response requires review."""


def online():
    return os.environ.get("DOUYIN_SOURCE_MODE") == "online"


def output_path(value):
    path = Path(value).expanduser()
    if not path.is_absolute() or str(path).startswith(("\\\\", "//")):
        raise ValueError("请使用本地完整路径")
    path = path.resolve()
    if str(path).startswith(("\\\\", "//")) or path.is_relative_to(Path(__file__).resolve().parents[1]):
        raise ValueError("请选择源码目录之外的本地路径")
    return path


def data_work():
    root = Path(os.environ["DOUYIN_DATA_WORK"]).resolve()
    if root.is_relative_to(Path(__file__).resolve().parents[1]):
        raise ValueError("数据目录不能放在源码目录中")
    if not (root.parent / ".collector-source").is_file() or root.name != "work":
        raise ValueError("请从源码版入口启动，使用独立数据目录")
    return root


def pause_for_review():
    root = data_work()
    (root / "ACCESS_REVIEW").touch()
    for part in ("pipeline_runtime", "download_runtime"):
        if (root / part).is_dir():
            (root / part / "STOP").touch()


def require_online():
    if not online() or (data_work().parent / ".synthetic").exists():
        raise ValueError("当前为离线模式。仅在有权采集时用 --online 启动。")


def check_requirements(browser):
    from app_policy import policy, needs_dates
    from runtime_environment import find_edge
    p = policy()
    if browser or p["comments"]:
        if not find_edge() or not importlib.util.find_spec("playwright"):
            raise ValueError("可见网页采集需要 Edge 和 Python Playwright")
    if p["metadata"] or p["video_files"] or needs_dates(p) or p["input_mode"] == "videos":
        if not importlib.util.find_spec("curl_cffi"):
            raise ValueError("详情、日期查询和文件下载需要 curl_cffi")

