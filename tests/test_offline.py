"""Run from a fresh Windows Python process with unittest discover -s tests."""
import asyncio
import csv
from datetime import datetime
import importlib.util
import json
import os
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import patch, AsyncMock
from types import SimpleNamespace

BASE = Path(__file__).resolve().parents[1]
sys.path.insert(0,str(BASE))
import demo
import desktop

BOX = tempfile.TemporaryDirectory(prefix="collector-check-")
ROOT = Path(BOX.name)
desktop.prepare(ROOT)
sys.addaudithook(demo.deny_network)
import desktop_server as server
server.initialize()
import desktop_export
import app_policy
import comment_options
import configurable_comments as comments
import comment_identity
import content_sources
import public_comments
import video_range
import video_downloads as media
import roster_import
import panel_operations
import link_imports
import login_refresh
import local_config
import source_mode
import durable_pipeline
from local_config import HERE, atomic, read
from datetime import timezone


def teardown():
    import gc
    gc.collect()
    BOX.cleanup()


def tearDownModule():
    teardown()


class Imports(unittest.TestCase):
    def test_template_headers_deduplicate(self):
        rows=[["名称","抖音号"],["合成","demo_a"],["合成","demo_a"],["","空 格"]]
        good,bad,dups=roster_import.parse(rows,"roster")
        self.assertEqual((len(good),len(bad),dups),(1,1,1))

    def test_identity_collision(self):
        h="https://www.douyin.com/user/"
        rows=[["主页链接","抖音号"],[h+"example_one","demo_a"],[h+"example_two","demo_a"]]
        self.assertEqual(len(roster_import.parse(rows,"roster")[1]),1)

    def test_bad_spreadsheet_precision(self):
        self.assertTrue(roster_import.parse([["抖音号"],[10**18]],"roster")[1])

    def test_gb_encoding_and_tsv(self):
        v="抖音号\t名称\nstudy_x\t合成资料\n".encode("gb18030")
        self.assertEqual(panel_operations.parse_rows(v,"demo.tsv","roster")[0][0]["nickname"],"合成资料")

    def test_keywords(self):
        good,bad,n=panel_operations.parse_rows("关键词\n示例\n示例\n".encode(),"k.csv","keywords")
        self.assertEqual((good[0]["keyword"],n,len(bad)),("示例",1,0))

    def test_long_links(self):
        vid=demo.identifier(99)
        clean=link_imports.canonical("https://www.iesdouyin.com/share/video/"+vid+"/?demo=1","videos")
        self.assertEqual(clean,"https://www.douyin.com/video/"+vid)

    def test_untrusted_urls(self):
        for text in ["http://douyin.com/video/"+demo.identifier(1),"https://example.invalid/video/"+demo.identifier(2),"https://v.douyin.com/demo/"]:
            with self.assertRaises(ValueError):
                link_imports.canonical(text,"videos")

    def test_file_limit(self):
        with self.assertRaises(ValueError):
            panel_operations.parse_rows(b"x"*(8*1024**2+1),"x.csv","roster")

    @unittest.skipUnless(importlib.util.find_spec("openpyxl"),"optional Excel support")
    def test_xlsx(self):
        import openpyxl,io
        wb=openpyxl.Workbook()
        wb.active.append(["抖音号"])
        wb.active.append(["demo_x"])
        stream=io.BytesIO()
        wb.save(stream)
        self.assertEqual(panel_operations.parse_rows(stream.getvalue(),"x.xlsx","roster")[0][0]["douyin_id"],"demo_x")


class Guardrails(unittest.TestCase):
    def test_local_only(self):
        for action in ("start","renew_session","recover_lane","pool_proxy"):
            with self.assertRaisesRegex(ValueError,"离线"):
                server.action(action,{})

    def test_data_isolation(self):
        with self.assertRaises(ValueError):
            desktop.prepare(BASE)
        p=ROOT/"reserved"
        p.mkdir()
        (p/"fixture").touch()
        with self.assertRaises(ValueError):
            desktop.prepare(p)

    def test_no_automatic_start(self):
        state=server.status()
        self.assertFalse(state["running"])
        self.assertFalse(state["online"])

    def test_disabled_features(self):
        with self.assertRaises(ValueError):
            server.require_supported_source(app_policy.DEFAULT | {"video_source":"favorites"})
        with self.assertRaises(ValueError):
            comment_options.validate({"include_replies":True})

    def test_worker_bounds(self):
        for delta in [{"video_limit":100001},{"workers":{"metadata":65,"comments":1}},
                     {"workers":{"metadata":1,"comments":2}},{"download":{"workers":5,"folder":""}}]:
            with self.assertRaises(ValueError):
                app_policy.validate(delta)

    def test_settings_retry_during_file_replace(self):
        with patch.object(Path,"read_text",side_effect=[PermissionError(), '{"ok":true}']):
            self.assertEqual(local_config.read(local_config.CONFIG),{"ok":True})

    def test_persistent_read_failure_is_not_empty(self):
        with patch.object(Path,"read_text",side_effect=PermissionError()) as attempt, \
             patch.object(local_config.time,"sleep"):
            with self.assertRaises(PermissionError):
                local_config.read(local_config.CONFIG)
            self.assertEqual(attempt.call_count,6)

    def test_prevent_output_in_source(self):
        with self.assertRaises(ValueError):
            server.basic_values({"export":{"hours":5,"folder":str(BASE/"examples")}})
        with self.assertRaises(ValueError):
            app_policy.validate({"download":{"folder":str(BASE),"workers":1}})
        self.assertEqual(source_mode.output_path(ROOT/"local"),(ROOT/"local").resolve())

    def test_cover_field_omits_media_streams(self):
        data={"video":{"duration":7,"cover":{},"play_addr":{"url_list":["demo"]},
                       "download_addr":{"url_list":["demo"]}}}
        with patch.object(app_policy,"policy",return_value={"details":["video"]}):
            self.assertEqual(app_policy.filter_metadata(data),{"video":{"duration":7,"cover":{}}})

    def test_direct_has_no_creator_profile(self):
        with self.assertRaises(ValueError):
            app_policy.validate({"input_mode":"videos","profile":True})

    def test_spreadsheet_prefixes(self):
        for s in ["=2+3","@demo","  +1","\tword"]:
            self.assertTrue(desktop_export.cell(s).startswith("'"))
        self.assertEqual(desktop_export.cell(0),"0")
        self.assertEqual(desktop_export.cell(None),"")

    def test_restore_queue(self):
        path=HERE/"q-test.sqlite3"
        queue=durable_pipeline.Queue(path)
        try:
            row={"douyin_id":"synthetic","video_id":demo.identifier(99)}
            queue.seed([row,row])
            job=queue.claim("metadata")
            self.assertEqual(queue.recover_claim("metadata",job,clock=0),1)
            queue.finish("metadata",queue.claim("metadata"))
            self.assertEqual(queue.recover_claim("metadata",job),0)
            self.assertEqual(queue.counts()["metadata"],{"done":1})
        finally:
            queue.db.close()

    def test_new_fields_requeue(self):
        p=app_policy.DEFAULT | {"metadata":True,"details":["desc","music"]}
        self.assertFalse(app_policy.metadata_covers({"requested_fields":["desc"]},p))
        self.assertTrue(app_policy.metadata_covers({"requested_fields":["desc","music"]},p))

    def test_direct_import_enqueues_only_selected_links(self):
        queue=durable_pipeline.Queue(HERE/"q-direct.sqlite3")
        config=local_config.settings()
        try:
            vid=demo.identifier(74)
            server.action("method",{"method":"videos"})
            link_imports.commit_videos([{"video_id":vid,"url":"https://www.douyin.com/video/"+vid}])
            queue.seed([{"video_id":demo.identifier(100),"douyin_id":"synthetic"}])
            queue.bootstrap()
            self.assertEqual(queue.claim("metadata")["id"],vid)
            self.assertIsNone(queue.claim("metadata"))
            self.assertEqual(queue.claim("comments")["id"],vid)
            receipt=desktop_export.export_now()["receipt"]
            self.assertEqual(receipt["tables"],{"视频记录":1,"采集进度":1})
        finally:
            queue.db.close()
            atomic(local_config.CONFIG,config)

    def test_keyword_mode_export_and_profile_restriction(self):
        config=local_config.settings()
        try:
            server.action("method",{"method":"keywords"})
            self.assertFalse(app_policy.policy()["profile"])
            self.assertEqual(app_policy.selected_source(),"keyword")
            result=desktop_export.export_now()["receipt"]
            self.assertEqual(set(result["tables"]),{"搜索进度","视频记录","来源视频对应","采集进度"})
        finally:
            atomic(local_config.CONFIG,config)

    def test_restore_from_interrupted_claim(self):
        path=HERE/"q-checkpoint.sqlite3"
        job={"video_id":demo.identifier(301),"douyin_id":"demo"}
        queue=durable_pipeline.Queue(path)
        queue.seed([job])
        self.assertTrue(queue.claim("metadata"))
        queue.db.close()
        reopened=durable_pipeline.Queue(path)
        try:
            reopened.bootstrap()
            self.assertEqual(reopened.counts()["metadata"],{"pending":1})
        finally:
            reopened.db.close()

    def test_source_memberships_stay_separate(self):
        import sqlite3
        with sqlite3.connect(":memory:") as db:
            db.executescript((BASE/"engine/lane_schema.sql").read_text(encoding="utf8"))
            db.execute("INSERT INTO members VALUES('a','1')")
            content_sources.source_schema(db)
            db.execute("INSERT INTO member_sources VALUES('a','2','likes')")
            content_sources.source_schema(db)
            self.assertEqual(content_sources.saved_ids(SimpleNamespace(db=db),"a","works"),{"1"})
            self.assertEqual(content_sources.saved_ids(SimpleNamespace(db=db),"a","likes"),{"2"})

    def test_browser_response_cannot_supply_another_video(self):
        from probe_share_metadata import extract
        payload={"loaderData":{"mock":{"videoInfoRes":{"item_list":[{"aweme_id":"wrong"}]}}}}
        with self.assertRaisesRegex(ValueError,"share_video_missing"):
            extract("window._ROUTER_DATA = "+json.dumps(payload),"wanted")

    def test_damaged_config_recovers_previous_copy(self):
        config=local_config.settings()
        atomic(local_config.CONFIG,config)
        local_config.CONFIG.write_text("{",encoding="utf8")
        self.assertEqual(local_config.settings(),config)

    def test_paused_access_preserves_data(self):
        source_mode.pause_for_review()
        self.assertTrue((HERE/"ACCESS_REVIEW").exists())
        self.assertTrue(local_config.CONFIG.is_file())
        (HERE/"ACCESS_REVIEW").unlink()
        for subdir in ("pipeline_runtime","download_runtime"):
            (HERE/subdir/"STOP").unlink(missing_ok=True)


class Ranges(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.p=app_policy.DEFAULT | {"video_dates":{"start":"2025-03-01","end":"2025-03-31"}}
        self.rows=[{"url":"/video/"+str(i),"pinned":i==0} for i in range(5)]
        self.stamps=[int(datetime.fromisoformat(date+"T00:00:00+08:00").timestamp())
                     for date in ["2024-01-02","2025-04-01","2025-03-31","2025-02-28","2025-03-01"]]

    async def date(self,row):
        return self.stamps[self.rows.index(row)]

    async def test_early_stop_only_on_unpinned(self):
        items,edge=await video_range.select_links(self.rows,self.date,self.p)
        self.assertEqual(items,[self.rows[2]])
        self.assertEqual(edge["date"],"2025-02-28")

    async def test_unordered_and_inclusive(self):
        items,edge=await video_range.select_links(self.rows,self.date,self.p,ordered_by_date=False)
        self.assertEqual(items,[self.rows[2],self.rows[4]])
        self.assertIsNone(edge)

    async def test_unknown_date_is_not_end(self):
        with self.assertRaises(video_range.DateUnavailable):
            await video_range.select_links(self.rows,AsyncMock(return_value=None),self.p)

    async def test_login_refresh_never_challenge(self):
        page=SimpleNamespace(reload=AsyncMock())
        out=await login_refresh.LoginRefresh().check(page,{"challenge":True,"login":True},None)
        self.assertTrue(out["challenge"])
        page.reload.assert_not_called()


class Comments(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.vid=demo.identifier(51+sorted(k for k in dir(self) if k.startswith("test_")).index(self._testMethodName))
        self.video={"video_id":self.vid,"douyin_id":"synthetic"}
        self.reader=comments.ConfigurableCollector()
        self.patch=patch("app_policy.policy",return_value=app_policy.DEFAULT | {"comments":True})
        self.patch.start()
        self.addCleanup(self.patch.stop)
        self.opt=patch("configurable_comments.options",return_value=comment_options.DEFAULT | {"request_interval_seconds":0})
        self.opt.start()
        self.addCleanup(self.opt.stop)

    def page(self, *ids, more=False, cursor=0):
        return {"status_code":0,"has_more":int(more),"cursor":cursor,"comments":[
            {"cid":cid,"aweme_id":self.vid,"text":"合成文本"} for cid in ids]}

    async def test_sample_dedup_and_resume(self):
        session=SimpleNamespace(page_for=AsyncMock(side_effect=[
            self.page("a",more=True,cursor=1),comments.CommentPolicyReload(),self.page("a","b")]))
        with self.assertRaises(comments.CommentPolicyReload):
            await self.reader.get_comments(session,self.video)
        self.assertEqual(await self.reader.get_comments(session,self.video),2)
        self.assertEqual(session.page_for.await_args.args[1],1)
        self.assertEqual(await self.reader.get_comments(session,self.video),0)

    async def test_reject_wrong_video(self):
        data=self.page("a")
        data["comments"][0]["aweme_id"]="different"
        with self.assertRaises(comment_identity.CommentVideoMismatch):
            await self.reader.get_comments(SimpleNamespace(page_for=AsyncMock(return_value=data)),self.video)

    async def test_no_false_empty(self):
        with self.assertRaises(RuntimeError):
            comments.envelope({"status_code":0,"comments":None})
        with self.assertRaises(RuntimeError):
            await self.reader.get_comments(SimpleNamespace(page_for=AsyncMock(return_value={"status_code":0,"comments":[]})),self.video)

    async def test_cursor_stalled(self):
        with self.assertRaisesRegex(RuntimeError,"cursor_stalled"):
            await self.reader.get_comments(SimpleNamespace(page_for=AsyncMock(return_value=self.page("c",more=True))),self.video)

    async def test_skip_reply(self):
        page=self.page("a","b")
        page["comments"][1]["reply_id"]="a"
        self.assertEqual(await self.reader.get_comments(SimpleNamespace(page_for=AsyncMock(return_value=page)),self.video),1)

    async def test_public_page_match(self):
        url="https://www.douyin.com/aweme/v1/web/comment/list/?aweme_id="+self.vid+"&cursor=12"
        self.assertEqual(public_comments.page_key(url,self.vid),"12")
        self.assertIsNone(public_comments.page_key(url.replace("www.douyin.com","example.invalid"),self.vid))
        self.assertIsNone(public_comments.page_key(url,"wrong"))

    async def test_visible_response(self):
        obj=public_comments.VisibleComments()
        obj.vid=self.vid
        obj.page=SimpleNamespace(is_closed=lambda:False,evaluate=AsyncMock(return_value=False))
        obj.pending.put_nowait(("0",SimpleNamespace(status=200,json=AsyncMock(return_value=self.page("a")))))
        with patch("public_comments.require_online"):
            result=await obj.page_for(self.vid,0)
        self.assertEqual(result["comments"][0]["cid"],"a")

    async def test_visible_denial(self):
        obj=public_comments.VisibleComments()
        obj.vid=self.vid
        obj.page=SimpleNamespace(is_closed=lambda:False,evaluate=AsyncMock(return_value=True))
        with patch("public_comments.require_online"),self.assertRaises(source_mode.AccessPaused):
            await obj.page_for(self.vid,0)


class Downloads(unittest.IsolatedAsyncioTestCase):
    async def test_media_identity_and_format(self):
        self.assertEqual(media.media_urls({"images":[{}]}),[])
        self.assertFalse(media.valid_url("https://example.invalid/clip.mp4"))
        self.assertFalse(media.valid_url("http://www.douyin.com/demo"))

    async def test_range_resume(self):
        part=b"\0\0\0\x18ftyp"
        tail=b"demo"*12
        dest=ROOT/"fake.mp4"
        Path(str(dest)+".part").write_bytes(part)
        atomic(Path(str(dest)+".part.json"),dict(validator='"demo"',video_id="demo",total=len(part+tail)))
        async def chunks():
            yield tail
        size=len(part+tail)
        response=SimpleNamespace(status_code=206,headers={"Content-Type":"video/mp4","ETag":'"demo"',
            "Content-Range":f"bytes {len(part)}-{size-1}/{size}"},aiter_content=chunks,aclose=AsyncMock())
        client=SimpleNamespace(get=AsyncMock(return_value=response))
        self.assertEqual(await media.transfer(client,"https://www.douyin.com/synthetic",dest,"demo"),size)
        self.assertEqual(dest.read_bytes(),part+tail)
        self.assertEqual(client.get.await_args.kwargs["headers"]["Range"],"bytes=8-")

    async def test_existing_file_protected(self):
        p=ROOT/"unrelated.mp4"
        p.write_bytes(b"fixture")
        with self.assertRaisesRegex(RuntimeError,"existing_file_conflict"):
            await media.transfer(None,"",p,"demo")
        self.assertEqual(p.read_bytes(),b"fixture")


class PipelineWorkers(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.queue = durable_pipeline.Queue(":memory:")
        self.addCleanup(self.queue.db.close)
        self.pipe = durable_pipeline.Pipeline(self.queue, 1)
        self.options = app_policy.DEFAULT | {"metadata":True,"comments":True}

    async def exercise(self, kind, number, deny=False):
        vid = demo.identifier(number)
        self.queue.seed([{"video_id":vid, "douyin_id":"demo_pipeline"}])
        page = demo.SyntheticPage([demo.load_examples()[0] | {"number":number}])
        page.close = AsyncMock()
        if deny:
            page.page_for = AsyncMock(side_effect=source_mode.AccessPaused("test"))
        original_finish = self.queue.finish

        def finish(*args):
            original_finish(*args)
            if not deny:
                self.pipe.stop.set()

        with patch.object(self.queue,"finish",side_effect=finish), \
             patch.object(app_policy,"policy",return_value=self.options), \
             patch.object(app_policy,"allowed_worker",return_value=True), \
             patch.object(app_policy,"create_session",AsyncMock(return_value=page)), \
             patch.object(comment_options,"options",return_value=comment_options.DEFAULT), \
             patch.object(source_mode,"pause_for_review") as pause:
            await asyncio.wait_for(self.pipe.worker(kind,0),timeout=5)
            self.assertEqual(pause.call_count,int(deny))
        page.close.assert_awaited_once()
        self.assertEqual(self.pipe.active[kind],0)
        return HERE/("guest_"+kind)/(vid+".json")

    @unittest.skipUnless(sys.platform=="win32","Windows file locking")
    async def test_backend_start_and_stop(self):
        # Already stopped, so no network task can start during boot.
        self.pipe.stop.set()
        with patch.object(app_policy,"create_session",AsyncMock()) as factory:
            await asyncio.wait_for(self.pipe.run(),timeout=5)
            factory.assert_not_awaited()
        record = read(durable_pipeline.R/"loaded_code.json")
        self.assertIn("public_comments.py",record["proxy_modules_sha256"])
        self.assertEqual(read(durable_pipeline.R/"stopped.json")["counts"],self.queue.counts())

    async def test_real_worker_dispatch(self):
        path = await self.exercise("metadata",71)
        self.assertEqual(read(path)["metadata"]["statistics"]["digg_count"],64)
        self.pipe.stop.clear()
        path = await self.exercise("comments",71)
        self.assertEqual(len(read(path)["comments"]),2)
        self.assertEqual(self.queue.counts(),{"metadata":{"done":1},"comments":{"done":1}})

    async def test_access_pause_keeps_pending_claim(self):
        path = await self.exercise("comments",72,deny=True)
        self.assertFalse(path.exists())
        self.assertTrue(self.pipe.stop.is_set())
        self.assertEqual(self.queue.counts()["comments"],{"pending":1})
        self.assertEqual(self.queue.db.execute(
            "SELECT error FROM jobs WHERE kind='comments'").fetchone()[0],"access_review")


class Workflow(unittest.TestCase):
    def test_full_example(self):
        result=demo.run(ROOT,xlsx=bool(importlib.util.find_spec("openpyxl")))
        self.assertEqual(result["tables"],{"博主进度":2,"博主资料":2,"视频记录":3,"来源视频对应":4,"评论样本":3,"采集进度":5})
        folder=Path(result["folder"])
        with (folder/"视频记录.csv").open(encoding="utf-8-sig",newline="") as f:
            rows=list(csv.DictReader(f))
        self.assertEqual(sum(int(r["点赞数"]) for r in rows),103)
        self.assertEqual({r["收藏数"] for r in rows},{"","6","8"})
        self.assertEqual(sum(int(r["评论数"]) for r in rows),10)
        self.assertEqual(len((folder/"评论样本.jsonl").read_text(encoding="utf8").splitlines()),3)
        if importlib.util.find_spec("openpyxl"):
            import openpyxl
            for name,count in result["tables"].items():
                wb=openpyxl.load_workbook(folder/(name+"_1.xlsx"),read_only=True)
                try:self.assertEqual(len(list(wb.active.values)),count+1)
                finally:wb.close()

