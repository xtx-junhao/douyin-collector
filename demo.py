"""Offline, synthetic end-to-end exercise of the desktop collector and exporter."""
import argparse
import asyncio
import base64
from datetime import datetime
import json
from pathlib import Path
import sys
import tempfile

from desktop import CODE, prepare


def deny_network(event, args):
    # Windows asyncio creates a local socket pair for its event loop.
    if event == "socket.connect" and args[1][0] in ("127.0.0.1", "::1"):
        return
    if event in {"socket.connect", "socket.getaddrinfo", "socket.sendto", "subprocess.Popen"}:
        raise RuntimeError("合成示例禁止联网和启动外部进程")


def identifier(number):
    return f"{number:019d}"


def load_examples():
    return json.loads((CODE/"examples/fixtures.json").read_text(encoding="utf-8"))


def import_example():
    from panel_operations import preview_import, commit_import, allocate_unassigned
    payload = (CODE / "examples/roster.csv").read_bytes()
    preview = preview_import(dict(kind="roster", filename="roster.csv",
                                  base64=base64.b64encode(payload).decode()))["preview"]
    commit_import({"token":preview["token"]})
    allocate_unassigned({"lanes":["browser_runtime"]})
    return preview


def write_directories():
    from local_config import HERE, read, atomic
    from visible_jobs import Store
    lane = HERE/"browser_runtime"
    store = Store(lane/"collection.sqlite3")
    try:
        for n,entry in enumerate(read(lane/"creator_queue.json")):
            author = entry["douyin_id"]
            url = "https://www.douyin.com/user/" + author
            fields = {"official_douyin_id_display":author, "nickname_display":entry["nickname"],
                      "followers_display":str((n+1)*100), "bio_display":"演示用合成资料"}
            store.save_profile(author, {"fields":fields,"profile_url":url}, 2)
            data = {"meta":"抖音号："+author,"declared":"2","end":True,"links":[]}
            for index in (n+1, n+2):
                data["links"].append({"url":"/video/"+identifier(index),
                                      "text":"模拟目录 "+str(index), "pinned":False})
            store.save(author, data, url)
            store.complete(author, data, url)
            atomic(HERE/("profile_"+author+".json"), store.snapshot(author))
    finally:
        store.db.close()


class SyntheticPage:
    def __init__(self, rows):
        self.items = {identifier(r["number"]):r for r in rows}

    async def get(self, url, **kwargs):
        vid = url.rstrip("/").rsplit("/",1)[-1]
        row = self.items[vid]
        item = {"aweme_id":vid, "desc":row["title"],
                "create_time":int(datetime.fromisoformat(row["date"]+"T12:00:00+08:00").timestamp()),
                "statistics":{"digg_count":row["likes"], "share_count":row["shares"],
                              "comment_count":row["total"], "collect_count":row["favorites"]}}
        data = {"loaderData":{"demo":{"videoInfoRes":{"item_list":[item]}}}}
        from types import SimpleNamespace
        return SimpleNamespace(status_code=200, text="window._ROUTER_DATA = "+json.dumps(data))

    async def page_for(self, vid, cursor):
        item = self.items[vid]
        rows = [{"cid":f"demo-{item['number']}-{i}", "aweme_id":vid, "text":text,
                 "user":{"nickname":"模拟读者"}, "digg_count":i, "reply_comment_total":0}
                for i,text in enumerate(item["comments"])]
        return {"status_code":0,"comments":rows,"has_more":0,"cursor":len(rows)}


async def drain():
    from durable_pipeline import Queue
    from local_config import HERE
    from collect_guest_metadata import MetadataCollector
    from configurable_comments import ConfigurableCollector
    page = SyntheticPage(load_examples())
    queue = Queue(HERE/"pipeline_runtime/queue.sqlite3")
    try:
        queue.bootstrap()
        for kind,adapter in [("metadata", MetadataCollector()), ("comments", ConfigurableCollector())]:
            while job := queue.claim(kind):
                n = await adapter.get_comments(page, json.loads(job["raw"]))
                queue.finish(kind,job,n)
        return queue.counts()
    finally:
        queue.db.close()


def run(root, xlsx=False):
    prepare(root)
    (Path(root) / ".synthetic").touch()
    import desktop_server as server
    import desktop_export
    from local_config import HERE, CONFIG, settings, atomic
    from comment_options import DEFAULT
    server.initialize()
    flags = settings()
    flags["export"]["formats"] = ["csv","jsonl"] + (["xlsx"] if xlsx else [])
    atomic(CONFIG,flags)
    preview = import_example()
    server.save_collection({"collection":{"metadata":True,"comments":True},
                            "comments":DEFAULT | {"top_limit":2}})
    write_directories()
    queue = asyncio.run(drain())
    if queue != {"metadata":{"done":3},"comments":{"done":3}}:
        raise AssertionError("模拟队列不完整")
    result = desktop_export.export_now()["receipt"]
    return {"synthetic":True,"new":preview["new_count"],"duplicates":preview["duplicates"],
            "queue":queue, "tables":result["tables"],"folder":result["folder"]}


if __name__=="__main__":
    ap=argparse.ArgumentParser(description="运行纯合成的本地采集流程")
    ap.add_argument("--out",type=Path,help="选择源码树外的全新空目录")
    ap.add_argument("--xlsx",action="store_true")
    args=ap.parse_args()
    out=args.out or Path(tempfile.mkdtemp(prefix="collector-demo-"))
    if out.exists() and any(out.iterdir()):
        ap.error("示例只写入空目录")
    sys.addaudithook(deny_network)
    print(json.dumps(run(out,args.xlsx),ensure_ascii=False,indent=2))

