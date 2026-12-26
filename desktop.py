"""Windows desktop entry point for the independent source edition."""
import argparse
import json
import os
from pathlib import Path
import sys
import subprocess
from urllib.parse import urlsplit

CODE = Path(__file__).resolve().parent
sys.path.insert(0, str(CODE / "engine"))


def prepare(root, *, online=False):
    root = Path(root).expanduser().resolve()
    if root.is_relative_to(CODE) or str(root).startswith("\\\\"):
        raise ValueError("请选择源码目录之外的本地空目录")
    root.mkdir(parents=True, exist_ok=True)
    marker = root / ".collector-source"
    if not marker.is_file():
        if any(root.iterdir()):
            raise ValueError("请选择空目录，请勿使用旧版、生产或浏览器数据目录")
        marker.write_text("douyin-collector / source.1\n", encoding="utf-8")
    if online and (root / ".synthetic").exists():
        raise ValueError("合成演示目录只允许离线使用")
    work = root / "work"
    if work.resolve().parent != root:
        raise ValueError("不能使用重定向的工作目录")
    work.mkdir(exist_ok=True)
    os.environ["DOUYIN_DATA_WORK"] = str(work)
    os.environ["DOUYIN_SOURCE_MODE"] = "online" if online else "offline"
    for var in ("DOUYIN_FIRST_AUTHOR", "DOUYIN_VISIBLE_LANE"):
        os.environ.pop(var, None)
    return root


def open_panel(url, root):
    from runtime_environment import find_edge
    if urlsplit(url).hostname != "127.0.0.1":
        raise ValueError("面板必须位于本机")
    edge = find_edge()
    if edge:
        subprocess.Popen([str(edge), "--app=" + url, "--no-first-run",
                          "--user-data-dir=" + str(root / "panel_profile")],
                         creationflags=0x08000000)
    else:
        import webbrowser
        webbrowser.open(url)


def main():
    import msvcrt
    ap = argparse.ArgumentParser(description="抖音采集助手 · 开源版")
    ap.add_argument("--data-dir", type=Path, help="独立空目录或本源码版自己的数据目录")
    ap.add_argument("--port", type=int, default=0, help="本机面板端口，默认自动选择")
    ap.add_argument("--no-open", action="store_true", help="只打印面板地址")
    ap.add_argument("--online", action="store_true", help="启用联网入口，仍需手动开始")
    args = ap.parse_args()
    if not 0 <= args.port <= 65535:
        ap.error("端口不在有效范围")
    parent = Path(os.getenv("LOCALAPPDATA", str(Path.home()))) / "DouyinCollectorSource"
    root = prepare(args.data_dir or parent / ("online" if args.online else "offline"),
                   online=args.online)
    with (root / "application.lock").open("a+b") as lock:
        if lock.tell() == 0:
            lock.write(b"0")
            lock.flush()
        lock.seek(0)
        try:
            msvcrt.locking(lock.fileno(), msvcrt.LK_NBLCK, 1)
        except OSError:
            print("该目录已有运行实例，请在原窗口操作。")
            return
        import desktop_server

        def show(url):
            print(url, flush=True)
            if not args.no_open:
                open_panel(url, root)

        desktop_server.main(root, args.port, show)


if __name__ == "__main__":
    main()

