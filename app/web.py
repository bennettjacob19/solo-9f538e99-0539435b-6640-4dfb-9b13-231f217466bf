"""Flask web 服务：任务调度、成品下载、Prometheus 指标与值班页面。"""
from __future__ import annotations

import os
import time

from flask import Flask, Response, abort, jsonify, redirect, render_template, request, url_for

from . import config, db
from .samples import ensure_sample_logs, sample_path

app = Flask(__name__)
app.jinja_env.globals["time_str"] = lambda ts: time.strftime(
    "%Y-%m-%d %H:%M:%S", time.localtime(ts)
)


# ---------------------------------------------------------------- 残留文件清理

def _safe_remove(path: str) -> bool:
    """删除文件；不存在视为成功，其余 IO 错误只记录不打断请求。"""
    try:
        os.remove(path)
        return True
    except FileNotFoundError:
        return False
    except OSError as exc:  # 清理是 best-effort，不能让回收请求 500
        print(f"[web] remove failed {path}: {exc}", flush=True)
        return False


def cleanup_task_leftovers(task_id: str) -> None:
    """清理一个任务的全部磁盘残留。

    - 半成品：``tmp/<task_id>.gz.tmp``（压缩到一半的 gzip 流）；
    - 未发布 gzip：``artifacts/<task_id>_<源日志>.gz``（gzip 已原子
      rename 但完工上报未完成/被交接打断的窗口产物）。
    """
    _safe_remove(os.path.join(config.TMP_DIR, f"{task_id}.gz.tmp"))
    art_dir = config.ARTIFACT_DIR
    if os.path.isdir(art_dir):
        prefix = f"{task_id}_"
        for name in os.listdir(art_dir):
            if name.startswith(prefix) and name.endswith(".gz"):
                _safe_remove(os.path.join(art_dir, name))


def sweep_orphan_leftovers() -> dict:
    """Web 启动时对账补清：删除数据库已不再认为在途的任务残留。

    回收流程是“先提交 INTERRUPTED，再删文件”；若 web 在两步之间重启
    （或删除时出错），之后 ``_reap_dead_workers`` 不会再返回该任务 id
    （它已是 INTERRUPTED），常规抓取路径永远不会清理它。启动时按文件名
    与任务状态对账即可补清。

    注意：状态仍为 COMPRESSING 的任务文件一律保留——其 worker 可能是
    独立容器，web 重启时它仍在写 tmp 或处于 rename 后待上报窗口。
    """
    removed_tmp: list[str] = []
    removed_artifacts: list[str] = []

    tmp_dir = config.TMP_DIR
    if os.path.isdir(tmp_dir):
        for name in sorted(os.listdir(tmp_dir)):
            if not name.endswith(".gz.tmp"):
                continue
            task_id = name[: -len(".gz.tmp")]
            task = db.get_task(task_id)
            if task is None or task["status"] != config.COMPRESSING:
                if _safe_remove(os.path.join(tmp_dir, name)):
                    removed_tmp.append(name)

    art_dir = config.ARTIFACT_DIR
    if os.path.isdir(art_dir):
        for name in sorted(os.listdir(art_dir)):
            if not name.endswith(".gz") or "_" not in name:
                continue
            task_id = name.split("_", 1)[0]  # 成品名约定 <task_id>_<源日志>.gz
            task = db.get_task(task_id)
            # 仅清理已确认中断或数据库无记录的未发布成品；DONE 成品保留
            # （仍可下载、累计已计），COMPRESSING 留给在跑的 worker。
            if task is None or task["status"] == config.INTERRUPTED:
                if _safe_remove(os.path.join(art_dir, name)):
                    removed_artifacts.append(name)

    if removed_tmp or removed_artifacts:
        print(
            f"[web] startup sweep removed tmp={removed_tmp} "
            f"artifacts={removed_artifacts}",
            flush=True,
        )
    return {"tmp": removed_tmp, "artifacts": removed_artifacts}


# ---------------------------------------------------------------- 交接纪元栅栏

def _request_epoch(payload: dict | None = None) -> str | None:
    """取 worker 自报的进程纪元：优先 X-Worker-Epoch 头，其次 JSON 字段。"""
    epoch = request.headers.get("X-Worker-Epoch")
    if not epoch and payload:
        epoch = payload.get("epoch")
    return str(epoch) if epoch else None


def reject_stale_incarnation(worker_id: str, payload: dict | None = None) -> None:
    """旧进程（上一任同名 worker）的迟到请求一律拒绝，不得改动交接后状态。

    新进程注册时轮换 epoch 并由 register 响应带回；worker 之后的心跳/
    领单/完工都携带该令牌。令牌与库中当前纪元不符即 409。未携带纪元的
    请求（手工 curl、旧版客户端、测试里的幂等重放）保持兼容，其安全性
    由任务状态机的条件 UPDATE 兜底（如 INTERRUPTED 任务的完工上报必败）。
    """
    epoch = _request_epoch(payload)
    if not epoch:
        return
    current = db.get_worker_epoch(worker_id)
    if current is not None and epoch != current:
        abort(409, "stale worker incarnation: this process was superseded by re-register")


@app.before_request
def _reap_before_read() -> None:
    """任何请求（页面/API/metrics/worker 轮询）前先回收僵尸任务。

    回收幂等：只有本次新超时的 worker 任务会被转 INTERRUPTED 并返回 id，
    随后立即清理其 tmp/未发布 gzip；强停后即使没有页面抓取，worker 自身
    的轮询也会触发回收。
    """
    reaped = db.reaped_task_paths()
    for tid in reaped:
        cleanup_task_leftovers(tid)


# ---------------------------------------------------------------- 页面

@app.route("/")
def index():
    snap = db.snapshot()
    tasks = db.list_tasks()
    return render_template(
        "index.html",
        snap=snap,
        tasks=tasks,
        samples=list(config.SAMPLE_LOGS),
        workers=config.WORKER_IDS,
    )


@app.route("/tasks", methods=["POST"])
def create_task_view():
    source = request.form.get("source_file", "")
    worker = request.form.get("worker_id") or None
    if sample_path(source) is None:
        abort(400, "unknown sample log")
    if worker is not None and worker not in config.WORKER_IDS:
        abort(400, "unknown worker")
    db.create_task(source, worker)
    return redirect(url_for("index"))


@app.route("/download/<task_id>")
def download(task_id: str):
    task = db.get_task(task_id)
    if task is None or task["status"] != config.DONE or not task["artifact"]:
        abort(404, "artifact not published")
    path = os.path.join(config.ARTIFACT_DIR, os.path.basename(task["artifact"]))
    if not os.path.isfile(path):
        abort(404, "artifact missing on disk")
    with open(path, "rb") as f:
        data = f.read()
    dl_name = os.path.basename(task["source_file"]) + ".gz"
    return Response(
        data,
        mimetype="application/gzip",
        headers={"Content-Disposition": f'attachment; filename="{dl_name}"'},
    )


# ---------------------------------------------------------------- JSON API（worker 与脚本使用）

@app.post("/api/workers/<worker_id>/register")
def api_register(worker_id: str):
    if worker_id not in config.WORKER_IDS:
        abort(400, "unknown worker")
    info = db.register_worker(worker_id)
    # 交接回收的旧任务立即清掉半成品/未发布 gzip；即使此处清理失败，
    # web 下次启动的 sweep_orphan_leftovers 也会按状态对账补清。
    for tid in info["reaped"]:
        cleanup_task_leftovers(tid)
    return jsonify({"ok": True, "epoch": info["epoch"], "reaped": info["reaped"]})


@app.post("/api/workers/<worker_id>/heartbeat")
def api_heartbeat(worker_id: str):
    if worker_id not in config.WORKER_IDS:
        abort(400, "unknown worker")
    epoch = _request_epoch()
    reject_stale_incarnation(worker_id)
    db.heartbeat(worker_id, epoch)
    return jsonify({"ok": True})


@app.post("/api/tasks")
def api_create_task():
    payload = request.get_json(force=True)
    source = payload.get("source_file", "")
    worker = payload.get("worker_id")
    if sample_path(source) is None:
        abort(400, "unknown sample log")
    if worker is not None and worker not in config.WORKER_IDS:
        abort(400, "unknown worker")
    return jsonify(db.create_task(source, worker))


@app.post("/api/tasks/claim")
def api_claim():
    payload = request.get_json(force=True)
    worker_id = payload.get("worker_id", "")
    if worker_id not in config.WORKER_IDS:
        abort(400, "unknown worker")
    reject_stale_incarnation(worker_id, payload)
    db.heartbeat(worker_id, _request_epoch(payload))
    task = db.claim_task(worker_id)
    if task is None:
        return jsonify({"error": "no task"}), 404
    return jsonify(task)


@app.post("/api/tasks/<task_id>/finish")
def api_finish(task_id: str):
    payload = request.get_json(force=True)
    worker_id = payload.get("worker_id", "")
    artifact = payload.get("artifact", "")
    if worker_id not in config.WORKER_IDS:
        abort(400, "unknown worker")
    reject_stale_incarnation(worker_id, payload)
    # 只接受约定命名且确实存在的成品，防止伪造路径
    expected = f"{task_id}_"
    if not os.path.basename(artifact).startswith(expected):
        abort(400, "bad artifact name")
    path = os.path.join(config.ARTIFACT_DIR, os.path.basename(artifact))
    if not os.path.isfile(path):
        abort(400, "artifact missing on disk")
    ok = db.publish_task(task_id, worker_id, os.path.basename(artifact))
    if not ok:
        abort(409, "task not in compressible state")
    return jsonify({"ok": True})


@app.get("/api/tasks")
def list_tasks():
    return jsonify(db.list_tasks())


@app.get("/api/snapshot")
def snapshot():
    return jsonify(db.snapshot())


@app.get("/health")
def health():
    return jsonify({"ok": True})


# ---------------------------------------------------------------- Prometheus

@app.get("/metrics")
def metrics():
    snap = db.snapshot()  # 与页面同一函数、同一时点语义
    lines = [
        "# HELP archiver_archived_total Total tasks published for download (persisted).",
        "# TYPE archiver_archived_total counter",
        f"archiver_archived_total {snap['archived_total']}",
        "# HELP archiver_inflight_tasks Tasks currently being compressed.",
        "# TYPE archiver_inflight_tasks gauge",
        f"archiver_inflight_tasks {snap['inflight']}",
        "# HELP archiver_pending_tasks Tasks waiting to be claimed.",
        "# TYPE archiver_pending_tasks gauge",
        f"archiver_pending_tasks {snap['pending']}",
        "# HELP archiver_interrupted_tasks Tasks interrupted by a killed worker.",
        "# TYPE archiver_interrupted_tasks gauge",
        f"archiver_interrupted_tasks {snap['interrupted']}",
        "# HELP archiver_done_tasks Tasks in DONE state.",
        "# TYPE archiver_done_tasks gauge",
        f"archiver_done_tasks {snap['done']}",
        "# HELP archiver_worker_up 1 if worker heartbeat is fresh, 0 if killed/stale.",
        "# TYPE archiver_worker_up gauge",
    ]
    for w in snap["workers"]:
        lines.append(
            f'archiver_worker_up{{worker_id="{w["worker_id"]}"}} '
            f"{1 if w['alive'] else 0}"
        )
    lines.append(
        "# HELP archiver_snapshot_timestamp_seconds Unix timestamp of this snapshot."
    )
    lines.append("# TYPE archiver_snapshot_timestamp_seconds gauge")
    lines.append(f"archiver_snapshot_timestamp_seconds {snap['timestamp']:.3f}")
    return Response("\n".join(lines) + "\n", mimetype="text/plain; version=0.0.4")


def create_app() -> Flask:
    ensure_sample_logs()
    db.get_conn()  # 建表 / 旧库 epoch 列迁移
    sweep_orphan_leftovers()  # 补清上次“标记中断后、删文件前”web 重启的残留
    return app


if __name__ == "__main__":
    create_app().run(
        host="0.0.0.0",
        port=int(os.environ.get("PORT", "8000")),
        threaded=True,  # 两个 worker 的心跳/轮询与页面抓取并发到达
    )
