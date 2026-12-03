#!/usr/bin/env python3
"""交接回归实测：强停后在心跳超时前用原名快速重启。

覆盖值班场景的全部新语义（基线 tests/run_e2e.py 只覆盖“等心跳超时后
回收再重启”的慢路径）：

  1. 正常归档 + 另一进程不受影响；
  2. 压缩中途 SIGKILL archiver-1，**不等心跳超时**立即用同名重启；
  3. 新进程注册即完成交接：旧在途任务标 INTERRUPTED、tmp/未发布 gzip
     清理、/metrics 在途数立即扣除、新进程能领排队单并发布、累计只计一次；
  4. 旧纪元（旧进程）迟到的心跳 / 领单 / 完工请求全部 409 且不改状态；
     不带纪元的迟到完工也被任务状态机以 409 拒绝；
  5. Web 在“标记中断后、清理前”重启时，启动对账补清残留；且不会误删
     仍在压缩的 tmp；web 重启期间 worker 的完工上报经重试最终成功；
  6. 页面可派单 / 查状态 / 下载。

默认借助 tests/shim/flask.py（仅标准库）运行真实 app 代码；设置
HANDOVER_FLAVOR=real 并把真 Flask 放入 FLASK_PYTHONPATH（默认 /tmp/pylibs）
时改用真 Flask 3.x。

用法：
    python3 tests/run_handover_e2e.py
    HANDOVER_FLAVOR=real python3 tests/run_handover_e2e.py
"""
from __future__ import annotations

import gzip
import json
import os
import shutil
import signal
import sqlite3
import subprocess
import sys
import time
import urllib.error
import urllib.request

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
SHIM = os.path.join(ROOT, "tests", "shim")
DATA = os.path.join(ROOT, "tests", "localdata_handover")
LOGDIR = os.path.join(DATA, "logs")
PORT = int(os.environ.get("HANDOVER_PORT", "8018"))
BASE = f"http://127.0.0.1:{PORT}"

FLAVOR = os.environ.get("HANDOVER_FLAVOR", "shim")
if FLAVOR == "real":
    flask_path = os.environ.get("FLASK_PYTHONPATH", "/tmp/pylibs")
    PYTHONPATH = flask_path + os.pathsep + ROOT
else:
    sys.path.insert(0, SHIM)
    PYTHONPATH = SHIM + os.pathsep + ROOT

ENV = dict(os.environ)
ENV.update(
    PYTHONPATH=PYTHONPATH,
    ARCHIVER_DATA=DATA,
    WEB_URL=BASE,
    PORT=str(PORT),
    HEARTBEAT_TIMEOUT="30",   # 关键：心跳超时远大于交接耗时，模拟“超时前重启”
    HEARTBEAT_INTERVAL="1",
    POLL_INTERVAL="0.5",
    CHUNK_PAUSE="0.1",        # 大日志压缩约 10s，留出 web 重启窗口
)

PASS = 0
FAIL = 0


def check(name: str, cond: bool, detail: str = "") -> None:
    global PASS, FAIL
    if cond:
        PASS += 1
        print(f"  [PASS] {name}")
    else:
        FAIL += 1
        print(f"  [FAIL] {name} {detail}")


def http(method: str, path: str, payload=None, timeout=15, headers=None, raw=False):
    data = json.dumps(payload).encode() if payload is not None else None
    hdrs = {"Content-Type": "application/json"}
    if headers:
        hdrs.update(headers)
    req = urllib.request.Request(BASE + path, data=data, method=method, headers=hdrs)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            body = resp.read()
            if raw:
                return resp.status, body, dict(resp.headers)
            try:
                return resp.status, json.loads(body) if body else {}
            except (json.JSONDecodeError, UnicodeDecodeError):
                return resp.status, {"error": body.decode(errors="replace")}
    except urllib.error.HTTPError as e:
        body = e.read()
        if raw:
            return e.code, body, dict(e.headers)
        try:
            return e.code, json.loads(body)
        except (json.JSONDecodeError, UnicodeDecodeError):
            return e.code, {"error": body.decode(errors="replace")}


def wait_until(desc, predicate, timeout=30, interval=0.4):
    deadline = time.time() + timeout
    last = None
    while time.time() < deadline:
        try:
            last = predicate()
            if last:
                return True
        except Exception as exc:  # noqa: BLE001 - 轮询期间的瞬时错误
            last = exc
        time.sleep(interval)
    raise AssertionError(f"超时未满足：{desc}（最后状态={last!r}）")


def start_web(logf):
    return subprocess.Popen(
        [sys.executable, "-m", "app.web"], cwd=ROOT, env=ENV,
        stdout=logf, stderr=subprocess.STDOUT, text=True,
    )


def start_worker(wid, logf):
    env = dict(ENV, WORKER_ID=wid)
    return subprocess.Popen(
        [sys.executable, "-m", "app.worker"], cwd=ROOT, env=env,
        stdout=logf, stderr=subprocess.STDOUT, text=True,
    )


def snapshot():
    return http("GET", "/api/snapshot")[1]


def task_of(tid):
    return next(t for t in http("GET", "/api/tasks")[1] if t["id"] == tid)


def db_epoch(wid):
    conn = sqlite3.connect(os.path.join(DATA, "state", "archiver.db"), timeout=10)
    try:
        row = conn.execute("SELECT epoch FROM workers WHERE worker_id=?", (wid,)).fetchone()
        return row[0] if row else None
    finally:
        conn.close()


def tail_log(path, n=30):
    try:
        with open(path, encoding="utf-8", errors="replace") as f:
            return "".join(f.readlines()[-n:])
    except OSError:
        return f"(no log {path})"


def main():
    if os.path.exists(DATA):
        shutil.rmtree(DATA)
    os.makedirs(LOGDIR, exist_ok=True)
    web_log = open(os.path.join(LOGDIR, "web.log"), "w", encoding="utf-8")
    w1_log = open(os.path.join(LOGDIR, "archiver-1.log"), "w", encoding="utf-8")
    w2_log = open(os.path.join(LOGDIR, "archiver-2.log"), "w", encoding="utf-8")

    web = start_web(web_log)
    w1 = w2 = None
    try:
        print(f"== 0. 启动 web + 两个归档进程（flavor={FLAVOR}, timeout=30s） ==")
        wait_until("web 就绪", lambda: http("GET", "/api/snapshot")[0] == 200)
        w1 = start_worker("archiver-1", w1_log)
        w2 = start_worker("archiver-2", w2_log)
        wait_until(
            "两 worker 上线",
            lambda: {w["worker_id"] for w in snapshot()["workers"] if w["alive"]}
            == {"archiver-1", "archiver-2"},
            timeout=20,
        )
        check("样例日志已生成",
              sorted(os.listdir(os.path.join(DATA, "samples")))
              == ["app.log.1", "app.log.2", "app.log.3"])

        print("== 1. 正常归档：archiver-2 压缩小日志，计数/下载正确 ==")
        code, h1 = http("POST", "/api/tasks",
                        {"source_file": "app.log.1", "worker_id": "archiver-2"})
        tid_h1 = h1["id"]
        check("创建任务 H1 返回 200", code == 200)
        wait_until("H1 DONE", lambda: task_of(tid_h1)["status"] == "DONE", timeout=30)
        snap = snapshot()
        check("累计归档数=1", snap["archived_total"] == 1, str(snap))
        check("在途数=0", snap["inflight"] == 0)
        st, body, headers = http("GET", f"/download/{tid_h1}", raw=True)
        src1 = open(os.path.join(DATA, "samples", "app.log.1"), "rb").read()
        check("H1 下载 200 且 gzip 内容一致",
              st == 200 and gzip.decompress(body) == src1, f"status={st}")
        check("H1 下载文件名", 'filename="app.log.1.gz"' in headers.get("Content-Disposition", ""))

        print("== 2. 压缩大日志中途 SIGKILL archiver-1，超时前同名快速重启 ==")
        code, h2 = http("POST", "/api/tasks",
                        {"source_file": "app.log.3", "worker_id": "archiver-1"})
        tid_old = h2["id"]
        check("创建旧任务 H2 返回 200", code == 200)
        wait_until("H2 COMPRESSING",
                   lambda: task_of(tid_old)["status"] == "COMPRESSING")
        tmp_old = os.path.join(DATA, "tmp", f"{tid_old}.gz.tmp")
        wait_until("旧任务 tmp 半成品出现", lambda: os.path.exists(tmp_old))
        time.sleep(0.6)  # 让它写入若干块，确有半成品
        epoch_old = db_epoch("archiver-1")
        check("旧进程已拿到纪元令牌", bool(epoch_old), f"epoch={epoch_old}")
        check("交接前在途数=1", snapshot()["inflight"] == 1)

        w1.send_signal(signal.SIGKILL)
        w1.wait()
        print("    archiver-1 旧进程已 SIGKILL")

        t_kill = time.time()
        w1 = start_worker("archiver-1", w1_log)  # 原名、同卷、超时未到
        # 不能只等 alive：旧进程的心跳行在 30s 超时内仍显示“在线”。
        # 必须等到库中纪元从 E1 轮换为新令牌，才说明新进程完成了注册交接。
        wait_until("新 archiver-1 注册并轮换纪元",
                   lambda: bool(db_epoch("archiver-1"))
                   and db_epoch("archiver-1") != epoch_old,
                   timeout=15)
        epoch_new = db_epoch("archiver-1")
        wait_until("新 archiver-1 心跳在线",
                   lambda: any(w["worker_id"] == "archiver-1" and w["alive"]
                               for w in snapshot()["workers"]),
                   timeout=10)
        handover_dt = time.time() - t_kill
        print(f"    快速重启完成，距 SIGKILL {handover_dt:.1f}s；"
              f"epoch {epoch_old[:8]} -> {epoch_new[:8]}")
        check("重启发生在心跳超时(30s)之前", handover_dt < 30)
        check("注册轮换了纪元", bool(epoch_new) and epoch_new != epoch_old)

        wait_until("旧任务 H2 被交接标为 INTERRUPTED",
                   lambda: task_of(tid_old)["status"] == "INTERRUPTED", timeout=10)
        check("旧任务状态=INTERRUPTED", task_of(tid_old)["status"] == "INTERRUPTED")
        wait_until("旧任务 tmp 半成品已清理", lambda: not os.path.exists(tmp_old), timeout=5)
        check("旧任务 tmp 已删除", not os.path.exists(tmp_old))
        check("旧任务无 artifacts 残留",
              not [n for n in os.listdir(os.path.join(DATA, "artifacts"))
                   if n.startswith(f"{tid_old}_")])

        snap = snapshot()
        check("交接后在途数立即扣除（inflight=0）", snap["inflight"] == 0, str(snap))
        check("中断计数=1", snap["interrupted"] == 1, str(snap))
        check("旧任务未计入累计（仍=1）", snap["archived_total"] == 1, str(snap))
        st, metrics, _ = http("GET", "/metrics", raw=True)
        mtext = metrics.decode()
        check("/metrics 200", st == 200)
        check("metrics 在途=0", "archiver_inflight_tasks 0" in mtext, mtext[:200])
        check("metrics 中断=1", "archiver_interrupted_tasks 1" in mtext)
        check("metrics 累计仍=1", "archiver_archived_total 1" in mtext)
        check("metrics 新 archiver-1 存活位=1",
              'archiver_worker_up{worker_id="archiver-1"} 1' in mtext)

        print("== 3. 旧纪元迟到请求（心跳/领单/完工）不得改动交接后状态 ==")
        stale_hdr = {"X-Worker-Epoch": epoch_old}
        code, body = http("POST", "/api/workers/archiver-1/heartbeat", headers=stale_hdr)
        check("旧纪元迟到心跳被 409 拒绝", code == 409, f"code={code} body={body}")

        code, body = http("POST", "/api/tasks/claim",
                          {"worker_id": "archiver-1"}, headers=stale_hdr)
        check("旧纪元迟到领单被 409 拒绝", code == 409, f"code={code} body={body}")

        # 模拟“gzip 已改名落盘但完工上报迟到”的未发布成品
        fake_art = f"{tid_old}_app.log.3.gz"
        with open(os.path.join(DATA, "artifacts", fake_art), "wb") as f:
            f.write(b"this is not a real gzip stream - stale unpublished artifact")
        code, body = http(
            "POST", f"/api/tasks/{tid_old}/finish",
            {"worker_id": "archiver-1", "artifact": fake_art, "epoch": epoch_old},
            headers=stale_hdr,
        )
        check("旧纪元迟到完工被 409 栅栏拒绝", code == 409, f"code={code} body={body}")

        # 不带纪元的迟到完工（旧版/手工重放）：状态机必须兜住
        code, body = http(
            "POST", f"/api/tasks/{tid_old}/finish",
            {"worker_id": "archiver-1", "artifact": fake_art},
        )
        check("无纪元迟到完工被状态机 409 拒绝", code == 409, f"code={code} body={body}")
        check("迟到请求后旧任务仍 INTERRUPTED",
              task_of(tid_old)["status"] == "INTERRUPTED")
        check("迟到请求后累计仍=1", snapshot()["archived_total"] == 1)
        check("库中当前纪元仍是新进程纪元", db_epoch("archiver-1") == epoch_new)

        print("== 4. 新进程注册后领取排队单并正常发布 ==")
        code, h3 = http("POST", "/api/tasks",
                        {"source_file": "app.log.1", "worker_id": "archiver-1"})
        tid_new = h3["id"]
        check("新排队单 H3 创建 200", code == 200)
        wait_until("H3 被新进程认领并 DONE",
                   lambda: task_of(tid_new)["status"] == "DONE", timeout=30)
        t3 = task_of(tid_new)
        check("H3 由 archiver-1 完成", t3["worker_id"] == "archiver-1", str(t3))
        snap = snapshot()
        check("新单发布后累计=2（每单只计一次）", snap["archived_total"] == 2, str(snap))
        check("在途数回到 0", snap["inflight"] == 0)
        st, body, headers = http("GET", f"/download/{tid_new}", raw=True)
        check("H3 成品可下载且 gzip 合法",
              st == 200 and gzip.decompress(body) == src1, f"status={st}")
        # 重复完工幂等：不重复计数
        code, _ = http("POST", f"/api/tasks/{tid_new}/finish",
                       {"worker_id": "archiver-1", "artifact": t3["artifact"]})
        check("H3 重复完工幂等 200", code == 200)
        check("重复完工后累计仍=2", snapshot()["archived_total"] == 2)

        print("== 5. Web 清理前重启：启动对账补清；不误删在途 tmp；完工重试 ==")
        # 人为制造“DB 已 INTERRUPTED 但文件没删掉 / web 在清理前重启”的残留
        with open(tmp_old, "wb") as f:
            f.write(b"orphaned partial gzip")
        # fake_art 仍在 artifacts/ 中（上一组制造）
        check("补清前旧 tmp 与未发布 gzip 均在",
              os.path.exists(tmp_old)
              and os.path.exists(os.path.join(DATA, "artifacts", fake_art)))

        code, h4 = http("POST", "/api/tasks",
                        {"source_file": "app.log.3", "worker_id": "archiver-2"})
        tid_live = h4["id"]
        wait_until("H4 COMPRESSING",
                   lambda: task_of(tid_live)["status"] == "COMPRESSING")
        tmp_live = os.path.join(DATA, "tmp", f"{tid_live}.gz.tmp")
        wait_until("H4 在途 tmp 出现", lambda: os.path.exists(tmp_live))
        time.sleep(0.3)

        web.terminate()
        web.wait(timeout=15)
        web = start_web(web_log)
        wait_until("web 重启后恢复", lambda: http("GET", "/api/snapshot")[0] == 200,
                   timeout=30)

        check("启动补清删除旧任务 orphan tmp", not os.path.exists(tmp_old))
        check("启动补清删除旧任务未发布 gzip",
              not os.path.exists(os.path.join(DATA, "artifacts", fake_art)))
        check("在途任务 H4 的 tmp 未被误删", os.path.exists(tmp_live),
              "sweep must keep COMPRESSING tasks' tmp")

        wait_until("H4 在 web 重启后经完工重试 DONE",
                   lambda: task_of(tid_live)["status"] == "DONE", timeout=60)
        snap = snapshot()
        check("H4 发布后累计=3", snap["archived_total"] == 3, str(snap))
        check("DONE=3 / INTERRUPTED=1", snap["done"] == 3 and snap["interrupted"] == 1,
              str(snap))
        st, body, _ = http("GET", f"/download/{tid_live}", raw=True)
        src3 = open(os.path.join(DATA, "samples", "app.log.3"), "rb").read()
        check("H4 大日志成品可下载且内容一致",
              st == 200 and gzip.decompress(body) == src3, f"status={st}")
        check("历史成品 H1/H3 仍可下载",
              http("GET", f"/download/{tid_h1}", raw=True)[0] == 200
              and http("GET", f"/download/{tid_new}", raw=True)[0] == 200)
        workers_alive = {w["worker_id"]: w["alive"] for w in snapshot()["workers"]}
        check("web 重启后两个 worker 纪元仍有效、均在线",
              workers_alive == {"archiver-1": True, "archiver-2": True},
              str(workers_alive))
        for wid in ("archiver-1", "archiver-2"):
            code, _ = http(
                "POST", f"/api/workers/{wid}/heartbeat",
                headers={"X-Worker-Epoch": db_epoch(wid)},
            )
            check(f"web 重启后 {wid} 现纪元心跳被接受(200)", code == 200, f"code={code}")

        print("== 6. 值班页面可派单 / 查状态 / 下载 ==")
        st, page, _ = http("GET", "/", raw=True)
        text = page.decode()
        check("页面 200", st == 200)
        check("页面显示累计归档数=3", "累计归档数" in text and ">3<" in text)
        check("页面标注交接中断语义", "INTERRUPTED" in text and "强停时未发布" in text)
        check("页面含 H1 下载链接", f"/download/{tid_h1}" in text)
        check("页面含强停/重启命令",
              "docker compose kill archiver-1" in text
              and "docker compose start archiver-1" in text)
        check("页面含派单表单", 'action="/tasks"' in text and 'name="source_file"' in text)

    except Exception:
        print("\n[ERROR] 测试脚本异常，最近日志：")
        for label, path in (("web", web_log.name), ("archiver-1", w1_log.name),
                           ("archiver-2", w2_log.name)):
            print(f"----- {label} ({path}) -----")
            print(tail_log(path))
        raise
    finally:
        for p in (w1, w2):
            if p is not None and p.poll() is None:
                p.send_signal(signal.SIGTERM)
        for p in (w1, w2):
            if p is not None:
                try:
                    p.wait(timeout=10)
                except Exception:
                    p.kill()
        if web is not None and web.poll() is None:
            web.terminate()
            try:
                web.wait(timeout=10)
            except Exception:
                web.kill()
        web_log.close()
        w1_log.close()
        w2_log.close()

    print(f"\n结果：{PASS} 通过 / {FAIL} 失败（flavor={FLAVOR}）")
    return 1 if FAIL else 0


if __name__ == "__main__":
    sys.exit(main())
