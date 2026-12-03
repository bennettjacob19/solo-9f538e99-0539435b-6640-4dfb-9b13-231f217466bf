# 日志归档值班台（Flask + 双归档进程 + Docker Compose）

值班员需要知道：有几份日志成品已可下载（累计归档数）、几份还在压缩（在途数）。
本项目用 Flask 提供网页与 API，两个相互独立的归档进程把样例轮转日志压成 gzip，
进程可分别强停（`kill`）或重启，页面可下载成品并查看 Prometheus 指标。

## 架构

```
浏览器/值班员 ──HTTP──▶ web (Flask, :8000)
                         │  SQLite（/data/state/archiver.db，WAL）
                         │  成品 /data/artifacts，半成品 /data/tmp，样例 /data/samples
            ▲            ▲
            │ HTTP 心跳/领任务/上报
   archiver-1        archiver-2      （两个独立容器，可分别 kill/start）
```

- 状态全部集中在 web 的 SQLite 中，worker **无状态**，只通过 HTTP 交互；
  因此对 worker 发 SIGKILL（等价 `docker compose kill`）不会留下锁或脏内存状态。
- worker 每 2s 发一次心跳；web 在**任何请求**（页面/API/metrics/worker 轮询）前
  先执行僵尸回收：心跳超过 `HEARTBEAT_TIMEOUT`（默认 10s）的 worker，其
  `COMPRESSING` 任务转为 `INTERRUPTED` 并立即从在途数剔除，半成品 `.tmp`
  被清理；另一个 worker 的任务不受影响。
- **心跳超时前同名强停重启也能立即交接**：新进程启动 `register` 时，web 在同一
  事务内把该 `worker_id` 名下上一任遗留的 `COMPRESSING` 任务全部标为
  `INTERRUPTED`（不等心跳超时），并签发新的进程纪元 `epoch`；注册响应把
  `epoch` 带回 worker，之后心跳/领单/完工都带 `X-Worker-Epoch`。旧进程迟到的
  心跳/领单/完工因纪元不符一律 `409`，状态机条件 UPDATE 还会兜住无纪元重放
  （如对 `INTERRUPTED` 旧任务的完工必败）。这样不会再出现“页面在线、新单
  一直排队”——根因是旧在途任务占着每 worker 唯一在途索引，导致新进程认领
  全部冲突失败。
- **残留文件补清**：交接/僵尸回收时立即删除 `tmp/<id>.gz.tmp` 与
  `artifacts/<id>_*.gz`（含已改名未发布的 gzip）；若 web 在“DB 已标记、
  文件未删”之间重启，`create_app()` 的启动对账 `sweep_orphan_leftovers()`
  会按任务状态补清（`COMPRESSING` 的在途文件保留，避免误删仍在写入的半成品）。
- 成品先写 `tmp/<id>.gz.tmp`，gzip 完成后 `os.replace` 原子改名到
  `artifacts/`，再上报发布；下载端只会看到完整 gzip。worker 完工上报对连接
  失败/5xx 有限退避重试，web 短暂重启窗口内的迟到完工不会丢。

## 关键语义与实现位置

| 需求 | 实现 |
| --- | --- |
| 累计数与在途数取自同一时点 | `app/db.py::snapshot()` 持锁后先回收、再在同一事务语义下读取 `counters.archived_total` 与在途计数；页面与 `/metrics` 共用该函数，metrics 另输出 `archiver_snapshot_timestamp_seconds` 标明快照时间 |
| 开放下载时才计入累计，且每任务只计一次 | `app/db.py::publish_task()` 用条件 `UPDATE ... WHERE status='COMPRESSING'` 发布，仅首次发布对计数器 +1；重复 finish 幂等返回 200 且不重复计数（实测第 3 组） |
| 重启后保留累计数 | 计数与任务均落 SQLite，容器共享命名卷 `archiver-data`；worker/web 重启均不丢（实测第 6、7 组） |
| 强停未发布任务标为中断，下次抓取即在途剔除 | `app/db.py::_reap_dead_workers()` + `app/web.py::_reap_before_read`（实测第 4 组） |
| **超时前同名快速重启：注册即交接，新进程立刻能领单** | `app/db.py::register_worker()` 注册同一事务内把旧 `COMPRESSING` 任务转 `INTERRUPTED` 并轮换 `workers.epoch`；`app/web.py::api_register` 随即清理残留（`tests/run_handover_e2e.py` 第 2–4 组，0.4s 完成交接） |
| **旧进程迟到的心跳/领单/完工不改交接后状态** | worker 携带注册签发的 `X-Worker-Epoch`；`app/web.py::reject_stale_incarnation()` 对旧纪元请求返回 409；无纪元重放由 `publish_task`/`claim_task` 状态条件兜底（交接测试第 3 组） |
| **旧单半成品与未发布 gzip 清理；web 清理前重启也能补清** | `app/web.py::cleanup_task_leftovers()` 删 tmp 与 artifacts 前缀文件；`sweep_orphan_leftovers()` 在 web 启动时按 DB 状态对账补清，保留 `COMPRESSING` 在途文件（交接测试第 5 组） |
| 另一进程照常压缩 | worker 只认领 `worker_id IS NULL OR = 自己` 的 PENDING 任务，部分唯一索引保证每 worker 至多一个在途任务；交接只按 `worker_id` 回收，实测强停/重启 archiver-1 全程 archiver-2 正常发布 |
| 成品下载 | `GET /download/<task_id>`，仅 DONE 任务可下载，文件名 `<源日志>.gz` |
| Prometheus | `GET /metrics`：`archiver_archived_total`(counter)、`archiver_inflight_tasks`/`pending`/`interrupted`/`done`(gauge)、`archiver_worker_up{worker_id}`、快照时间戳 |

## 运行方式（Docker Compose）

```bash
docker compose up --build
# 打开 http://localhost:8000
```

页面上选择样例轮转日志与目标进程（或“任意空闲进程”）下发压缩任务。
两个归档进程独立控制：

```bash
docker compose kill archiver-1      # 强停（SIGKILL），其在途任务在下次抓取时标 INTERRUPTED
docker compose start archiver-1     # 重启，累计数保留，可继续领新任务
docker compose logs -f archiver-2
```

> worker 显式配置 `restart: "no"`：强停后保持停止，由值班员显式启动，
> 才能真实演示“强停/重启”语义。

样例日志在 web 首次启动时幂等生成于 `/data/samples`：
`app.log.1`（小，秒成）、`app.log.2`（中）、`app.log.3`（大，压缩持续数秒，
便于在压缩中途强停复现中断）。

## 本机验证（无 Docker 环境的替代方案）

本仓库交付目标是 Docker Compose + 真 Flask（`requirements.txt`）。
若当前机器没有 Docker/pip（如开发沙箱），可借助 `tests/shim/flask.py`
——一个仅用标准库实现的 Flask 兼容垫片（不打入镜像，见 `.dockerignore`），
应用代码仍保持 `from flask import ...` 的真实写法不变：

```bash
python3 tests/run_e2e.py
```

该脚本会启动真实的 `app.web` 与两个 `app.worker` 子进程，覆盖 9 组场景
共 37 项断言：正常压缩与下载、重复发布幂等、压缩中 SIGKILL→中断→在途剔除、
另一进程不受影响、worker 重启保留计数、web 重启 SQLite 持久化、metrics
同源、值班页面渲染。

交接修复另有专门的回归脚本 `tests/run_handover_e2e.py`（6 组场景 53 项断言）：
把 `HEARTBEAT_TIMEOUT` 设为 30s，在大日志压缩中途 SIGKILL 后**立即用同名
重启**，验证注册即交接（旧任务 INTERRUPTED、tmp/未发布 gzip 清理、metrics
在途归零、交接约 0.4s 完成）、新进程领取排队单并发布、旧纪元迟到的
心跳/领单/完工全部 409 且计数不变、web 重启时启动对账补清残留且不误删
在途 tmp、web 重启窗口内完工重试成功、页面/下载/metrics 全部正确：

```bash
python3 tests/run_handover_e2e.py            # 标准库 Flask 垫片
HANDOVER_FLAVOR=real FLASK_PYTHONPATH=/path/to/flask31 \
  python3 tests/run_handover_e2e.py           # 真 Flask 3.x
```

> 本次修复在交付环境实测：`tests/run_e2e.py` 37/37（垫片与真 Flask 3.1.0
> 各一遍）、`tests/run_handover_e2e.py` 53/53（垫片与真 Flask 3.1.0 各一遍）、
> 修复前复现脚本确认新单永久 PENDING（部分唯一索引冲突），修复后同一流程
> 转 DONE；另通过旧版无 `epoch` 列数据库的迁移/交接单测。

## 目录

```
app/
  config.py     环境变量配置与状态枚举
  db.py         SQLite 持久层、僵尸回收、同一时点快照
  samples.py    样例轮转日志幂等生成与路径白名单
  worker.py     无状态归档进程（心跳/认领/分块 gzip/原子发布）
  web.py        Flask 路由：页面、JSON API、下载、/metrics、/health
  templates/index.html
tests/
  shim/flask.py          本机无 Flask 时的兼容垫片（不进镜像）
  run_e2e.py             端到端实测脚本（9 组 37 项，慢路径回收）
  run_handover_e2e.py    同名快速重启交接/纪元栅栏/启动补清回归（6 组 53 项）
Dockerfile  docker-compose.yml  requirements.txt
```

## 已知边界 / 未完成项

- 本次交付的沙箱**没有 Docker 引擎**（无 `docker` CLI / daemon / socket，
  且非 root、无 user namespace），因此未在本机字面执行 `docker compose up`；
  已做的等价验证：`docker-compose.yml` 通过 YAML 结构校验（3 服务 + 共享卷，
  两个 worker 均显式 `build: .`），并按镜像 `CMD ["python","-m","app.web"]`
  用 `requirements.txt` 同版本 Flask 3.1.0 实跑 web/worker，两套 e2e
  （37 + 53 项断言）在垫片与真 Flask 下全部通过。首次在有 Docker 的环境
  运行时建议先 `docker compose config` 校验、再 `docker compose up --build`。
- 中断任务（INTERRUPTED）按需求只做标记，不自动重跑；需要时可对同一
  样例日志重新下发任务（会生成新任务并正常计数）。
- 垫片 `tests/shim/flask.py` 仅实现本项目用到的 Flask/Jinja 子集（含
  `(response, status)` 元组返回与请求头），不是通用替代品；生产路径使用
  `requirements.txt` 中的 Flask 3.x（已用 3.1.0 实测）。
- 内置开发服务器（Flask `app.run(threaded=True)` / wsgiref）适合演示与值班
  内网场景；高并发生产部署应换 gunicorn/uwsgi（镜像可直接改 command）。
- 纪元栅栏对“携带旧 `X-Worker-Epoch`”的请求严格 409；对完全不带纪元的
  旧式手工请求保持兼容，其安全性由任务状态机条件更新兜底（旧任务已
  INTERRUPTED，迟到完工不可能发布或重复计数）。
