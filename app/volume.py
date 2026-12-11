"""稀疏镜像卷存储。

* 每张盘是一个稀疏文件，未写区域 ``read`` 自然得到全 0；
* 以 4KiB 块为单位用位图记录“已分配”块，卷占用按块统计，卷总配额默认 12MiB；
* 写请求先流式落入卷目录外的 spool 临时件并增量计算 SHA-256，
  摘要校验、容量检查通过后再 ``pwrite`` 进镜像并 fsync（原子写：不成功不改镜像）；
* 元数据（尺寸、已分配块）落 sidecar，强停重启后已写字节与占用统计得以保留，
  残留 spool 临时件在启动时清理。

纯标准库、流式分块，单次请求不把 4MiB 整体驻留内存。
"""
from __future__ import annotations

import json
import os
import re
import threading
import uuid
from pathlib import Path
from typing import Callable, Iterable, Optional

from .errors import APIError, bad_request, insufficient_volume, not_found

BLOCK = 4096
DEFAULT_DISK_SIZE = 64 * 1024 * 1024  # 64MiB 稀疏盘
DEFAULT_VOLUME_CAP = 12 * 1024 * 1024  # 卷限 12MiB
_IO_CHUNK = 64 * 1024
_NAME_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_.-]{0,63}$")


class VolumeManager:
    def __init__(self, root: str, cap_bytes: int = DEFAULT_VOLUME_CAP) -> None:
        self.root = Path(root)
        self.root.mkdir(parents=True, exist_ok=True)
        self.spool_dir = self.root / ".spool"
        self.spool_dir.mkdir(exist_ok=True)
        self.cap = int(cap_bytes)
        self._meta_lock = threading.RLock()
        # 卷级提交锁：把“容量预检 + 位图更新”串行化，杜绝并发下的超卷 TOCTOU
        self._commit_lock = threading.RLock()
        self._fd_locks: dict[str, threading.Lock] = {}
        # disk -> {"size", "used", "allocated": set[int], "path", "meta_path"}
        self._disks: dict[str, dict] = {}
        self._cleanup_spool()
        self._load_disks()

    # ------------------------------------------------------------ 启动恢复
    def _cleanup_spool(self) -> None:
        """强停可能留下残件：启动时清空 spool 目录。"""
        for part in self.spool_dir.iterdir():
            try:
                if part.is_file():
                    part.unlink()
            except OSError:
                pass

    def _load_disks(self) -> None:
        for img in sorted(self.root.glob("*.img")):
            name = img.name[:-4]
            meta_path = self.root / f"{name}.meta.json"
            size = img.stat().st_size
            allocated: set[int] = set()
            if meta_path.exists():
                try:
                    payload = json.loads(meta_path.read_text())
                    size = int(payload.get("size", size))
                    allocated = {int(b) for b in payload.get("allocated", [])}
                except (ValueError, OSError):
                    allocated = set()
            # 以实际稀疏区间校正位图（SEEK_DATA 不可用时信任 sidecar）
            allocated = self._scan_allocated(img, size, allocated)
            self._disks[name] = {
                "size": size,
                "allocated": allocated,
                "used": len(allocated) * BLOCK,
                "path": img,
                "meta_path": meta_path,
            }
            self._fd_locks[name] = threading.Lock()
            self._persist_meta(name)

    def _scan_allocated(
        self, path: Path, size: int, fallback: set[int]
    ) -> set[int]:
        """用 SEEK_DATA 枚举已落盘区间；平台不支持时返回 sidecar 兜底集合。"""
        try:
            fd = os.open(path, os.O_RDONLY)
        except OSError:
            return set(fallback)
        allocated: set[int] = set()
        try:
            offset = 0
            while offset < size:
                try:
                    data_start = os.lseek(fd, offset, os.SEEK_DATA)
                except OSError:
                    break  # 剩余全是洞
                if data_start >= size:
                    break
                try:
                    hole = os.lseek(fd, data_start, os.SEEK_HOLE)
                except OSError:
                    hole = size
                hole = min(hole, size)
                first = data_start // BLOCK
                last = (hole - 1) // BLOCK
                allocated.update(range(first, last + 1))
                offset = hole
        finally:
            os.close(fd)
        return allocated if allocated or not fallback else set(fallback)

    def _persist_meta(self, name: str) -> None:
        info = self._disks[name]
        tmp = info["meta_path"].with_suffix(".meta.tmp")
        payload = {
            "name": name,
            "size": info["size"],
            "used": info["used"],
            "allocated": sorted(info["allocated"]),
        }
        tmp.write_text(json.dumps(payload))
        os.replace(tmp, info["meta_path"])

    # ------------------------------------------------------------ 盘管理
    def create_disk(self, name: str, size: Optional[int] = None) -> dict:
        if not _NAME_RE.match(name or ""):
            raise bad_request("盘名仅允许字母数字与 _.-，且以字母数字开头（1~64 字符）")
        size = DEFAULT_DISK_SIZE if size is None else int(size)
        if size <= 0 or size > DEFAULT_DISK_SIZE:
            raise bad_request(f"盘尺寸需在 1~{DEFAULT_DISK_SIZE} 字节之间")
        with self._meta_lock:
            if name in self._disks:
                return self.disk_info(name)  # 幂等
            path = self.root / f"{name}.img"
            fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
            try:
                os.ftruncate(fd, size)
                os.fsync(fd)
            finally:
                os.close(fd)
            self._disks[name] = {
                "size": size,
                "allocated": set(),
                "used": 0,
                "path": path,
                "meta_path": self.root / f"{name}.meta.json",
            }
            self._fd_locks[name] = threading.Lock()
            self._persist_meta(name)
            return self.disk_info(name)

    def require_disk(self, name: str) -> dict:
        info = self._disks.get(name)
        if info is None:
            raise not_found(f"盘 {name} 不存在")
        return info

    def disk_info(self, name: str) -> dict:
        info = self.require_disk(name)
        with self._meta_lock:
            return {
                "name": name,
                "size": info["size"],
                "used_bytes": info["used"],
                "allocated_blocks": len(info["allocated"]),
            }

    def list_disks(self) -> list[dict]:
        with self._meta_lock:
            return [self.disk_info(name) for name in sorted(self._disks)]

    def total_used(self) -> int:
        with self._meta_lock:
            return sum(info["used"] for info in self._disks.values())

    # ------------------------------------------------------------ 校验
    def validate_range(self, name: str, offset: int, length: int) -> None:
        info = self.require_disk(name)
        if length < 1 or length > 4 * 1024 * 1024:
            raise bad_request("length 必须在 1B~4MiB 之间")
        if offset < 0 or offset + length > info["size"]:
            raise bad_request(
                f"区间 [{offset},{offset + length}) 越界（盘尺寸 {info['size']}）"
            )

    # ------------------------------------------------------------ 写路径
    def new_spool(self) -> Path:
        return self.spool_dir / f"{uuid.uuid4().hex}.part"

    def check_capacity(self, name: str, offset: int, length: int) -> None:
        """按 4KiB 块预估新增占用，超卷配额回 507（快速预检，非提交保证）。"""
        info = self.require_disk(name)
        first = offset // BLOCK
        last = (offset + length - 1) // BLOCK
        touched = set(range(first, last + 1))
        new_blocks = touched - info["allocated"]
        with self._meta_lock:
            projected = self.total_used() + len(new_blocks) * BLOCK
            if projected > self.cap:
                raise insufficient_volume(
                    f"卷配额 {self.cap}B 不足：本次需新增 {len(new_blocks) * BLOCK}B，"
                    f"已用 {self.total_used()}B"
                )

    def _reserve_blocks(self, name: str, offset: int, length: int) -> set[int]:
        """提交锁内原子地完成最终容量判定并预留本次新增块。

        返回本次新预留的块集合；超配额抛 507。位图先预留、落盘成功后落盘，
        即使后续 IO 失败也只会少用不会超用，保证绝不超卷。
        """
        info = self.require_disk(name)
        first = offset // BLOCK
        last = (offset + length - 1) // BLOCK
        touched = set(range(first, last + 1))
        new_blocks = touched - info["allocated"]
        with self._meta_lock:
            projected = self.total_used() + len(new_blocks) * BLOCK
            if projected > self.cap:
                raise insufficient_volume(
                    f"卷配额 {self.cap}B 不足：本次需新增 {len(new_blocks) * BLOCK}B，"
                    f"已用 {self.total_used()}B"
                )
            # 原子预留：在同一把元数据锁内更新位图与占用
            info["allocated"].update(new_blocks)
            info["used"] = len(info["allocated"]) * BLOCK
            self._persist_meta(name)
        return new_blocks

    def commit_spool(
        self, name: str, offset: int, length: int, spool_path: Path
    ) -> int:
        """校验已完成，把 spool 内容 pwrite 进镜像并原子预留容量。

        容量判定与位图预留串行化在卷级提交锁内，杜绝并发超卷。
        """
        info = self.require_disk(name)
        # 临界区 1：原子容量判定 + 块预留（决定 507 还是提交）
        with self._commit_lock:
            self._reserve_blocks(name, offset, length)
            fd_lock = self._fd_locks[name]
            # 临界区 2：同盘 IO 串行；提交锁保证跨盘配额记账一致
            with fd_lock:
                img_fd = os.open(info["path"], os.O_WRONLY)
                spool_fd = os.open(spool_path, os.O_RDONLY)
                try:
                    written = 0
                    while written < length:
                        chunk = os.pread(spool_fd, _IO_CHUNK, written)
                        if not chunk:
                            raise APIError(422, "unprocessable", "spool 数据长度不足")
                        os.pwrite(img_fd, chunk, offset + written)
                        written += len(chunk)
                    os.fsync(img_fd)
                finally:
                    os.close(img_fd)
                    os.close(spool_fd)
        try:
            spool_path.unlink()
        except OSError:
            pass
        return length

    # ------------------------------------------------------------ 读路径
    def read_range(
        self, name: str, offset: int, length: int, sink: Callable[[bytes], None]
    ) -> int:
        """流式读取 [offset, offset+length)；稀疏洞由内核返回全 0。"""
        info = self.require_disk(name)
        total = 0
        with self._fd_locks[name]:
            fd = os.open(info["path"], os.O_RDONLY)
            try:
                while total < length:
                    chunk = os.pread(
                        fd, min(_IO_CHUNK, length - total), offset + total
                    )
                    if not chunk:
                        chunk = b"\x00" * min(_IO_CHUNK, length - total)
                    sink(chunk)
                    total += len(chunk)
            finally:
                os.close(fd)
        return total

    def block_ranges(self, name: str) -> list[tuple[int, int]]:
        info = self.require_disk(name)
        with self._meta_lock:
            blocks = sorted(info["allocated"])
        if not blocks:
            return []
        ranges: list[tuple[int, int]] = []
        start = prev = blocks[0]
        for block in blocks[1:]:
            if block == prev + 1:
                prev = block
            else:
                ranges.append((start * BLOCK, (prev + 1) * BLOCK))
                start = prev = block
        ranges.append((start * BLOCK, (prev + 1) * BLOCK))
        return ranges
