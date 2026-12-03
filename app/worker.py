"""归档 worker：无状态压缩进程，可被独立强停（SIGKILL）或重启。

- 启动时向 web 注册并周期性发心跳；web 依据心跳超时判定死亡。
- 轮询拉取任务，分块 gzip 到 tmp/，原子 rename 到 artifacts/ 后上报发布。
- 被 SIGKILL 时 tmp 残留由 web 端在下次抓取回收时清理；在途任务由 web
  标记为 INTERRUPTED 并从在途数剔除，另一 worker 不受影响。
"""
from __future__ import annotations

import gzip
import json
import os
import shutil
import signal
import sys
import threading
import time
import urllib.error
import urllib.request

from . import config

WEB_URL = os.environ.get("WEB_URL", "http://web:8000").rstrip("/")
WORKER_ID = os.environ.get("WORKER_ID", "archiver-1")
HEARTBEAT_INTERVAL = float(os.environ.get("HEARTBEAT_INTERVAL", "2"))
POLL_INTERVAL = float(os.environ.get("POLL_INTERVAL", "1"))
CHUNK_BYTES = 64 * 1024
# 每块之间微睡，让大文件压缩持续数秒，便于演示“压缩中强停”
CHUNK_PAUSE = float(os.environ.get("CHUNK_PAUSE", "0.05"))

_shutdown = threading.Event()

# 本次进程的交接纪元：注册成功后由 web 签发，之后每个请求都带在
# X-Worker-Epoch 头里；同名重启后旧进程的纪元立即失效，其迟到请求
# 会被 web 以 409 拒绝。
_epoch = ""


def _request(method: str, path: str, payload: dict | None = None,
             timeout: float = 10, epoch: str | None = None) -> tuple[int, dict]:
    data = json.dumps(payload).encode() if payload is not None else None
    headers = {"Content-Type": "application/json"}
    if epoch:
        headers["X-Worker-Epoch"] = epoch
    req = urllib.request.Request(
        WEB_URL + path, data=data, method=method, headers=headers,
    )
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            body = resp.read().decode()
            return resp.status, json.loads(body) if body else {}
    except urllib.error.HTTPError as e:
        body = e.read().decode()
        try:
            return e.code, json.loads(body)
        except json.JSONDecodeError:
            return e.code, {"error": body}


def _heartbeat_loop() -> None:
    while not _shutdown.wait(HEARTBEAT_INTERVAL):
        try:
            _request("POST", f"/api/workers/{WORKER_ID}/heartbeat", epoch=_epoch)
        except Exception as exc:  # web 短暂不可用不应杀死 worker
            print(f"[{WORKER_ID}] heartbeat failed: {exc}", flush=True)


def _artifact_name(task: dict) -> str:
    base = os.path.basename(task["source_file"])
    return f"{task['id']}_{base}.gz"


def report_finish(task_id: str, artifact: str) -> bool:
    """上报完工；对连接失败 / 5xx 做有限退避重试。

    web 重启窗口内完工上报可能连不上；成品已原子落盘，重试不会产生
    重复计数（web 端发布是条件 UPDATE + 幂等）。409 表示任务已被交接
    回收或状态冲突，属于确定性结果，不再重试。
    """
    attempt = 0
    while not _shutdown.is_set():
        attempt += 1
        try:
            code, body = _request(
                "POST", f"/api/tasks/{task_id}/finish",
                {"worker_id": WORKER_ID, "artifact": artifact, "epoch": _epoch},
                epoch=_epoch,
            )
        except Exception as exc:  # 连接被拒 / 超时等
            code, body = 0, {"error": str(exc)}
        if code == 200:
            return True
        if code in (400, 404, 409):
            print(f"[{WORKER_ID}] finish rejected {code}: {body}", flush=True)
            return False
        print(f"[{WORKER_ID}] finish attempt {attempt} failed {code}: {body}",
              flush=True)
        if attempt >= 8:
            return False
        _shutdown.wait(min(2.0, 0.5 * attempt))
    return False


def compress(task: dict) -> str:
    """分块压缩；返回成品在 artifacts 目录中的文件名。"""
    src = os.path.join(config.SAMPLE_DIR, os.path.basename(task["source_file"]))
    artifact = _artifact_name(task)
    tmp_path = os.path.join(config.TMP_DIR, f"{task['id']}.gz.tmp")
    final_path = os.path.join(config.ARTIFACT_DIR, artifact)
    os.makedirs(config.TMP_DIR, exist_ok=True)
    os.makedirs(config.ARTIFACT_DIR, exist_ok=True)

    with open(src, "rb") as fin, gzip.open(tmp_path, "wb", compresslevel=6) as fout:
        while True:
            if _shutdown.is_set():
                raise RuntimeError("shutdown before completion")
            buf = fin.read(CHUNK_BYTES)
            if not buf:
                break
            fout.write(buf)
            time.sleep(CHUNK_PAUSE)
    # 原子发布：rename 后下载端只会看到完整 gzip
    os.replace(tmp_path, final_path)
    return artifact


def run() -> int:
    global _epoch
    signal.signal(signal.SIGTERM, lambda *_: _shutdown.set())
    signal.signal(signal.SIGINT, lambda *_: _shutdown.set())

    # 等待 web 就绪并注册；注册成功后拿到本进程专属纪元令牌。
    while not _shutdown.is_set():
        try:
            code, body = _request("POST", f"/api/workers/{WORKER_ID}/register")
            if code == 200:
                _epoch = str(body.get("epoch") or "")
                break
        except Exception as exc:
            print(f"[{WORKER_ID}] waiting for web: {exc}", flush=True)
        _shutdown.wait(POLL_INTERVAL)
    if _shutdown.is_set():
        return 0
    print(f"[{WORKER_ID}] registered with {WEB_URL} epoch={_epoch[:8]}", flush=True)

    threading.Thread(target=_heartbeat_loop, daemon=True).start()

    while not _shutdown.is_set():
        try:
            code, body = _request(
                "POST", "/api/tasks/claim",
                {"worker_id": WORKER_ID, "epoch": _epoch},
                epoch=_epoch,
            )
        except Exception as exc:  # web 重启/短暂不可用：下轮再试，worker 不退出
            print(f"[{WORKER_ID}] claim request failed: {exc}", flush=True)
            _shutdown.wait(POLL_INTERVAL)
            continue
        if code == 404:
            _shutdown.wait(POLL_INTERVAL)
            continue
        if code == 409:
            # 本进程纪元已被同名新注册取代（例如重复启动了同 id 进程）：
            # 不再领单，避免干扰交接后的状态。
            print(f"[{WORKER_ID}] claim rejected as stale incarnation: {body}",
                  flush=True)
            _shutdown.wait(POLL_INTERVAL)
            continue
        if code != 200:
            print(f"[{WORKER_ID}] claim error {code}: {body}", flush=True)
            _shutdown.wait(POLL_INTERVAL)
            continue

        task = body
        print(f"[{WORKER_ID}] start task {task['id']} <- {task['source_file']}",
              flush=True)
        try:
            artifact = compress(task)
        except Exception as exc:
            print(f"[{WORKER_ID}] task {task['id']} aborted: {exc}", flush=True)
            if _shutdown.is_set():
                break
            continue

        if report_finish(task["id"], artifact):
            print(f"[{WORKER_ID}] published {artifact}", flush=True)
        else:
            print(f"[{WORKER_ID}] publish ultimately failed for {task['id']}",
                  flush=True)

    print(f"[{WORKER_ID}] stopped", flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(run())
