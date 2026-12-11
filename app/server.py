"""镜像卷 HTTP API。

线程化标准库服务器，无第三方依赖。所有锁状态在内存，数据落稀疏文件。
路由与错误码约定见 README.md。
"""
from __future__ import annotations

import hashlib
import json
import os
import re
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlparse

from .errors import APIError, bad_request, conflict, not_found
from .lockmgr import READ, WRITE, LockManager, covers
from .volume import DEFAULT_DISK_SIZE, DEFAULT_VOLUME_CAP, VolumeManager

# (方法, 正则) -> handler 名
_ROUTES = [
    ("GET", re.compile(r"^/health$"), "health"),
    ("POST", re.compile(r"^/disks/([A-Za-z0-9_.-]+)$"), "create_disk"),
    ("GET", re.compile(r"^/disks$"), "list_disks"),
    ("GET", re.compile(r"^/disks/([A-Za-z0-9_.-]+)$"), "disk_info"),
    ("POST", re.compile(r"^/sessions$"), "create_session"),
    ("DELETE", re.compile(r"^/sessions/([A-Za-z0-9-]+)$"), "close_session"),
    ("POST", re.compile(r"^/disks/([A-Za-z0-9_.-]+)/locks$"), "acquire_lock"),
    ("POST", re.compile(r"^/disks/([A-Za-z0-9_.-]+)/unlock$"), "unlock"),
    ("POST", re.compile(r"^/disks/([A-Za-z0-9_.-]+)/downgrade$"), "downgrade"),
    ("GET", re.compile(r"^/disks/([A-Za-z0-9_.-]+)/data$"), "read_data"),
    ("POST", re.compile(r"^/disks/([A-Za-z0-9_.-]+)/data$"), "write_data"),
    ("GET", re.compile(r"^/admin/profiling$"), "profiling"),
    ("POST", re.compile(r"^/admin/mode$"), "set_mode"),
]

DEFAULT_TIMEOUT_MS = 2000
MAX_BODY = 4 * 1024 * 1024 + 1024


class State:
    """进程级共享状态（PID 不变的热修/回退只改这里的开关）。"""

    def __init__(self, data_dir: str, cap_bytes: int, legacy: bool) -> None:
        self.volume = VolumeManager(data_dir, cap_bytes=cap_bytes)
        self.locks = LockManager()
        self.locks.legacy_mode = legacy
        self.sessions: set[str] = set()
        self.session_lock = threading.Lock()


def _rss_bytes() -> int:
    """当前常驻内存（RSS，字节）；失败返回 -1。"""
    try:
        import resource

        return resource.getrusage(resource.RUSAGE_SELF).ru_maxrss * 1024
    except Exception:  # pragma: no cover - 平台兜底
        try:
            with open("/proc/self/status", encoding="ascii") as fh:
                for line in fh:
                    if line.startswith("VmRSS:"):
                        return int(line.split()[1]) * 1024
        except OSError:
            pass
    return -1


class Handler(BaseHTTPRequestHandler):
    server_version = "ImageVolume/1.0"
    state: State  # 由 make_server 注入到类上

    # 静默默认访问日志，剖析/健康信息走专用接口
    def log_message(self, fmt: str, *args) -> None:  # noqa: A003
        return

    # ------------------------------------------------------------ 基础工具
    def _send_json(self, status: int, payload: dict | list) -> None:
        body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def _send_error(self, err: APIError) -> None:
        self._send_json(err.status, err.to_dict())

    def _query(self) -> dict[str, str]:
        query = parse_qs(urlparse(self.path).query)
        return {key: values[0] for key, values in query.items() if values}

    def _json_body(self) -> dict:
        length = int(self.headers.get("Content-Length") or 0)
        if length <= 0:
            raise bad_request("缺少 JSON 请求体")
        if length > MAX_BODY:
            raise bad_request("请求体超过 4MiB 上限")
        raw = self.rfile.read(length)
        try:
            payload = json.loads(raw.decode("utf-8"))
        except (ValueError, UnicodeDecodeError):
            raise bad_request("请求体不是合法 JSON")
        if not isinstance(payload, dict):
            raise bad_request("请求体必须是 JSON 对象")
        return payload

    def _int_param(self, source: dict, key: str) -> int:
        if key not in source:
            raise bad_request(f"缺少参数 {key}")
        try:
            return int(source[key])
        except (TypeError, ValueError):
            raise bad_request(f"参数 {key} 必须是整数")

    def _require_session(self, session_id: str | None) -> str:
        if not session_id:
            raise bad_request("缺少 session 参数")
        with self.state.session_lock:
            if session_id not in self.state.sessions:
                raise not_found(f"会话 {session_id} 不存在")
        return session_id

    def _range_params(self, source: dict, disk: str) -> tuple[int, int]:
        offset = self._int_param(source, "offset")
        length = self._int_param(source, "length")
        self.state.volume.validate_range(disk, offset, length)
        return offset, length

    def _held_ranges(self, disk: str, session: str) -> list[tuple[int, int]]:
        entries = self.state.locks._held.get(disk, {}).get(session, [])
        return [(e.start, e.end) for e in entries]

    # ------------------------------------------------------------ 路由分发
    def do_GET(self) -> None:  # noqa: N802
        self._dispatch("GET")

    def do_POST(self) -> None:  # noqa: N802
        self._dispatch("POST")

    def do_DELETE(self) -> None:  # noqa: N802
        self._dispatch("DELETE")

    def _dispatch(self, method: str) -> None:
        path = urlparse(self.path).path
        try:
            for verb, pattern, handler_name in _ROUTES:
                if verb != method:
                    continue
                match = pattern.match(path)
                if not match:
                    continue
                getattr(self, f"handle_{handler_name}")(*match.groups())
                return
            self._send_error(not_found(f"无此路由：{method} {path}"))
        except APIError as err:
            self._send_error(err)
        except (BrokenPipeError, ConnectionResetError):
            return
        except Exception as exc:  # 防御：任何意外都以结构化错误返回
            self._send_error(APIError(500, "internal", f"内部错误：{exc}"))

    # ------------------------------------------------------------ 健康/盘
    def handle_health(self) -> None:
        self._send_json(
            200,
            {
                "status": "ok",
                "pid": os.getpid(),
                "mode": "legacy" if self.state.locks.legacy_mode else "segmented",
            },
        )

    def handle_create_disk(self, disk: str) -> None:
        body = self._json_body()
        size = None
        if "size" in body:
            size = self._int_param(body, "size")
        info = self.state.volume.create_disk(disk, size)
        self._send_json(200, info)

    def handle_list_disks(self) -> None:
        self._send_json(200, {"disks": self.state.volume.list_disks()})

    def handle_disk_info(self, disk: str) -> None:
        info = self.state.volume.disk_info(disk)
        info["allocated_ranges"] = self.state.volume.block_ranges(disk)
        self._send_json(200, info)

    # ------------------------------------------------------------ 会话
    def handle_create_session(self) -> None:
        import uuid

        session_id = uuid.uuid4().hex
        with self.state.session_lock:
            self.state.sessions.add(session_id)
        self._send_json(200, {"session": session_id, "pid": os.getpid()})

    def handle_close_session(self, session: str) -> None:
        with self.state.session_lock:
            if session not in self.state.sessions:
                raise not_found(f"会话 {session} 不存在")
            self.state.sessions.remove(session)
        # 关会话全释：释放该会话所有盘上的锁，并唤醒等待者
        self.state.locks.release_session(session)
        self._send_json(200, {"session": session, "released": True})

    # ------------------------------------------------------------ 锁
    def _lock_request(
        self, disk: str, source: dict
    ) -> tuple[str, str, int, int, int]:
        self.state.volume.require_disk(disk)
        session = self._require_session(source.get("session"))
        mode = source.get("mode")
        if mode not in (READ, WRITE):
            raise bad_request("mode 必须为 r（共享读）或 w（独占写）")
        offset, length = self._range_params(source, disk)
        timeout_ms = self._int_param(source, "timeout_ms") if "timeout_ms" in source else DEFAULT_TIMEOUT_MS
        if timeout_ms < 0 or timeout_ms > 60_000:
            raise bad_request("timeout_ms 需在 0~60000 之间")
        return session, mode, offset, length, timeout_ms

    def handle_acquire_lock(self, disk: str) -> None:
        body = self._json_body()
        session, mode, offset, length, timeout_ms = self._lock_request(disk, body)
        size = self.state.volume.require_disk(disk)["size"]
        # 成环 409 / 超时 504 由 LockManager 抛出；已持锁不受影响
        self.state.locks.acquire(
            disk, size, session, mode, offset, offset + length, timeout_ms
        )
        self._send_json(
            200,
            {
                "disk": disk,
                "session": session,
                "mode": mode,
                "offset": offset,
                "length": length,
                "granted": True,
            },
        )

    def handle_unlock(self, disk: str) -> None:
        body = self._json_body()
        self.state.volume.require_disk(disk)
        session = self._require_session(body.get("session"))
        offset, length = self._range_params(body, disk)
        self.state.locks.unlock_range(disk, session, offset, offset + length)
        self._send_json(
            200, {"disk": disk, "session": session, "unlocked": [offset, offset + length]}
        )

    def handle_downgrade(self, disk: str) -> None:
        body = self._json_body()
        self.state.volume.require_disk(disk)
        session = self._require_session(body.get("session"))
        offset, length = self._range_params(body, disk)
        self.state.locks.downgrade(disk, session, offset, offset + length)
        self._send_json(
            200, {"disk": disk, "session": session, "downgraded": [offset, offset + length]}
        )

    # ------------------------------------------------------------ 数据
    def handle_read_data(self, disk: str) -> None:
        query = self._query()
        self.state.volume.require_disk(disk)
        session = self._require_session(query.get("session"))
        offset, length = self._range_params(query, disk)
        # 凭覆盖锁读：读锁或写锁均可，必须完整覆盖
        if not covers(self._held_ranges(disk, session), offset, offset + length):
            raise conflict(f"会话 {session} 未持有覆盖 [{offset},{offset + length}) 的锁")
        self.send_response(200)
        self.send_header("Content-Type", "application/octet-stream")
        self.send_header("Content-Length", str(length))
        self.end_headers()
        try:
            self.state.volume.read_range(
                disk, offset, length, lambda chunk: self.wfile.write(chunk)
            )
        except (BrokenPipeError, ConnectionResetError):
            return

    def handle_write_data(self, disk: str) -> None:
        query = self._query()
        self.state.volume.require_disk(disk)
        session = self._require_session(query.get("session"))
        offset, length = self._range_params(query, disk)
        digest = query.get("sha256")
        if not digest or not re.fullmatch(r"[0-9a-fA-F]{64}", digest):
            raise bad_request("sha256 查询参数必须为 64 位十六进制摘要")
        digest = digest.lower()
        # 独占写锁必须完整覆盖目标区间
        entries = self.state.locks._held.get(disk, {}).get(session, [])
        write_ranges = [(e.start, e.end) for e in entries if e.mode == WRITE]
        if not covers(write_ranges, offset, offset + length):
            raise conflict(f"会话 {session} 未持有覆盖 [{offset},{offset + length}) 的独占写锁")

        body_len = int(self.headers.get("Content-Length") or 0)
        if body_len != length:
            raise bad_request(f"请求体 {body_len}B 与 length {length}B 不一致")

        volume = self.state.volume
        spool_path = volume.new_spool()
        hasher = hashlib.sha256()
        received = 0
        spool_fd = os.open(spool_path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
        try:
            # 流式落 spool，不整体驻留内存
            while received < length:
                chunk = self.rfile.read(min(1 << 20, length - received))
                if not chunk:
                    break
                os.write(spool_fd, chunk)
                hasher.update(chunk)
                received += len(chunk)
            os.fsync(spool_fd)
        finally:
            os.close(spool_fd)

        if received != length:
            spool_path.unlink(missing_ok=True)
            raise bad_request(f"请求体不完整：期望 {length}B，实得 {received}B")
        if hasher.hexdigest() != digest:
            spool_path.unlink(missing_ok=True)
            # 摘要错回 422，镜像未被改动（原子写）
            raise bad_request("SHA-256 摘要不匹配，写入已拒绝")

        try:
            # 容量（卷限 12MiB）预检 + 提交；满回 507
            volume.check_capacity(disk, offset, length)
            volume.commit_spool(disk, offset, length, spool_path)
        except APIError:
            spool_path.unlink(missing_ok=True)
            raise
        self._send_json(
            200,
            {
                "disk": disk,
                "session": session,
                "offset": offset,
                "length": length,
                "sha256": digest,
                "committed": True,
            },
        )

    # ------------------------------------------------------------ 管理/剖析
    def handle_profiling(self) -> None:
        # 只读剖析：不取业务写锁、不改变任何状态
        snap = self.state.locks.snapshot()
        disks = self.state.volume.list_disks()
        payload = {
            "pid": os.getpid(),
            "mode": "legacy" if snap["legacy_mode"] else "segmented",
            "rss_bytes": _rss_bytes(),
            "volume": {
                "cap_bytes": self.state.volume.cap,
                "used_bytes": self.state.volume.total_used(),
                "disks": disks,
            },
            "held_locks": snap["held"],
            "waiting_locks": snap["waiting"],
            "conflict_409": snap["conflict_409"],
            "timeout_504": snap["timeout_504"],
            "sessions": sorted(self.state.sessions),
        }
        self._send_json(200, payload)

    def handle_set_mode(self) -> None:
        body = self._json_body()
        if "legacy" not in body or not isinstance(body["legacy"], bool):
            raise bad_request("请求体需包含布尔字段 legacy")
        before = self.state.locks.legacy_mode
        self.state.locks.set_legacy_mode(body["legacy"])
        # PID 不变；在途异段等锁会因广播而被重新评估并即获锁
        self._send_json(
            200,
            {
                "pid": os.getpid(),
                "previous_mode": "legacy" if before else "segmented",
                "mode": "legacy" if body["legacy"] else "segmented",
                "legacy": body["legacy"],
            },
        )


def make_server(host: str, port: int, data_dir: str, cap_bytes: int, legacy: bool) -> ThreadingHTTPServer:
    state = State(data_dir, cap_bytes, legacy)
    handler = type("BoundHandler", (Handler,), {"state": state})
    httpd = ThreadingHTTPServer((host, port), handler)
    httpd.daemon_threads = True
    httpd.service_state = state  # type: ignore[attr-defined]
    return httpd
