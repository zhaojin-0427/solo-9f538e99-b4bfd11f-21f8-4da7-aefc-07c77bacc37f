# 镜像卷服务（Image Volume Service）

计算节点按 **盘名 + 会话** 对 **64MiB 稀疏镜像盘** 读写的 HTTP 服务。
纯 Python 标准库实现，无第三方依赖；支持 Docker Compose 一键启动。

- 未写区域读回全 0（稀疏文件 + `SEEK_DATA/SEEK_HOLE`）
- 区间锁：对 `1B ~ 4MiB` 半开段 `[offset, offset+length)` 限时领 **共享读 `r`** / **独占写 `w`**
- 支持子段解锁（分裂）、邻接同模式合并、写降读、关会话全释
- 凭覆盖锁流式读；写必须持独占写锁并通过 **SHA-256 校验的原子写**（先落 spool，校验通过才进镜像）
- 等待图环检测 → 409（已持锁保留）；等锁超时 → 504；公平 FIFO 队列防饥饿
- 卷总配额 12MiB，超出 → 507
- 旧版整盘粗锁（异段也互斥 → 504），可在**同一进程（PID 不变）**内热修/回退
- 只读剖析：PID、模式、卷占、持锁、等锁、409/504 计数、RSS

## 目录结构

```
app/
  lockmgr.py    区间锁：领锁/解锁分裂/合并/写降读/死锁环检测/公平队列/模式开关
  volume.py     稀疏盘：位图卷占、spool 流式落盘、SHA-256 原子写、重启恢复
  server.py     HTTP 路由与错误码、会话、只读剖析
  __main__.py   入口 python -m app
tests/
  client.py     测试用 HTTP 客户端
  run_checks.py 全量自测（68 项断言，覆盖题目全部场景）
scripts/
  run_local.sh      本地直跑
  demo_scenario.py  题目主剧本端到端演示
Dockerfile / docker-compose.yml
```

## 启动

### Docker Compose

```bash
docker compose up --build -d
docker compose logs -f
# 复现旧版粗锁：IV_LOCK_MODE=legacy docker compose up --build
```

### 本地直跑（无需 Docker）

```bash
scripts/run_local.sh ./.runtime-data 8080
# 或
IV_DATA_DIR=./data IV_PORT=8080 python3 -m app
```

环境变量：`IV_HOST`(默认 0.0.0.0)、`IV_PORT`(8080)、`IV_DATA_DIR`(/data)、
`IV_VOLUME_CAP`(12582912=12MiB)、`IV_LOCK_MODE`(segmented|legacy)。

## API 一览

| 方法/路径 | 说明 |
|---|---|
| `GET /health` | 健康检查，返回 pid 与 mode |
| `POST /disks/{name}` | 建盘（body `{"size": 67108864}`，可省，默认 64MiB，幂等） |
| `GET /disks` / `GET /disks/{name}` | 列盘 / 盘详情（含已分配区间） |
| `POST /sessions` | 建会话，返回 session id |
| `DELETE /sessions/{id}` | 关会话，**释放其全部锁**并唤醒等待者 |
| `POST /disks/{name}/locks` | 领锁，见下 |
| `POST /disks/{name}/unlock` | 子段解锁（可分裂） |
| `POST /disks/{name}/downgrade` | 写降读 |
| `GET /disks/{name}/data` | 凭覆盖锁流式读 |
| `POST /disks/{name}/data?sha256=...` | 凭独占写锁原子写 |
| `GET /admin/profiling` | **只读剖析**，不改任何状态 |
| `POST /admin/mode` | `{"legacy": false/true}` 热修/回退，PID 不变 |

领锁请求体：

```json
{"session": "<id>", "mode": "w", "offset": 0, "length": 65536, "timeout_ms": 2000}
```

## 错误码约定

| 码 | 触发条件 |
|---|---|
| **422** | 越界、`length` 不在 1B~4MiB、坏模式/坏参数、JSON 非法、**SHA-256 摘要不匹配** |
| **404** | 盘不存在、会话不存在（或已关闭）、路由不存在 |
| **409** | 缺覆盖锁就读/写；解锁/降读未完整持有连续区间；**等锁成环**（已持锁原样保留） |
| **504** | 限定 `timeout_ms` 内未获锁（旧版粗锁下异段也会 504） |
| **507** | 写入将使卷占用超过 12MiB 配额 |

## 关键语义

### 区间锁与公平队列

- 读-读共享，读-写/写-写在重叠区间冲突；同会话兼容锁自动合并。
- 冲突请求按全局 FIFO 排队；后来者不能越过前面的冲突等待者（防饥饿）。
- 每次等待前在**等待图**上做环检测：成环立即 409，不浪费超时，且调用方已持锁不受影响。
- 锁表始终保存**原始请求区间**；旧版粗锁只在冲突判定时把有效区间提升为整盘。
  因此热修/回退仅翻转一个开关并广播，在途等待者被唤醒后按新模式重新评估，**立即获锁**。

### 原子写与稀疏盘

- 写请求体先以 64KiB 分块流式写入卷目录外的 `.spool/*.part`，边写边算 SHA-256。
- 摘要不符 → 删 spool、回 422，镜像一字节不改；摘要相符且容量预检通过才 `pwrite`+`fsync`。
- 以 4KiB 块位图统计卷占用，按“新增块”预判配额；满回 507。
- 元数据落 `*.meta.json`；重启时用 `SEEK_DATA/SEEK_HOLE` 校正位图并清理 spool 残件，
  已写字节保留、内存锁清空。

### 热修 / 回退 / 强停重启

- `POST /admin/mode {"legacy":false}` 热修：进程不重启、**PID 不变**，在途异段等锁即获锁。
- `{"legacy":true}` 回退：**PID 不变、数据与锁保留**，异段锁重新互斥并复现 504。
- 强停（SIGKILL）后用同一数据目录重启：已写字节与占用保留、锁与等待队列清空、spool 残件清除。

## 自测与演示

```bash
python3 -m tests.run_checks     # 68 项全量断言，含 150ms 零失败与 RSS<64MiB
python3 scripts/demo_scenario.py # 题目主剧本演示
```

全量自测覆盖：错误码矩阵、稀疏零读、原子写、分裂/合并/降读/会话全释、
死锁 409、超时 504、防饥饿排队、热修在途获锁、回退复现 504、强停重启恢复、
8MiB 散写与读段 150ms 零失败、常驻内存 < 64MiB。
