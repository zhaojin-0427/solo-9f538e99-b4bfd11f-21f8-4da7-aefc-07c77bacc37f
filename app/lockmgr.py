"""区间锁管理器。

一把锁覆盖盘上一个半开区间 [offset, offset+length)，模式为共享读 ``r``
或独占写 ``w``：

* 同会话（session）的同模式重叠锁会自动合并；写锁覆盖既有读/写区间；
* 不同会话之间读-读兼容，读-写、写-写冲突；
* 领锁带限时：冲突时按全局到达顺序排队，保证公平、防饥饿；
* 等锁前在“等待图”上做环检测，成环立即回 409（调用方已持有的锁保留）；
* 超时未获得回 504；
* 子段解锁会把区间切成两段（分裂），邻接同模式锁在授予/降级时合并；
* 写降读只把指定子段从独占降为共享，其余写锁保留；
* 旧版粗锁模式下，所有区间提升为整盘 [0, size)，从而异段也互斥。

状态全部在内存中，受单个 ``RLock`` 保护；阻塞等待使用条件变量。
"""
from __future__ import annotations

import threading
import time
from dataclasses import dataclass, field
from typing import Dict, List, Optional, Tuple

from .errors import APIError, conflict, timeout

READ = "r"
WRITE = "w"

# 条件变量等待的切片时间：既能及时响应模式热修/释放广播，也避免忙等。
_WAIT_SLICE = 0.5


@dataclass
class Entry:
    """单个会话在某张盘上持有的一把区间锁。"""

    session: str
    mode: str
    start: int
    end: int


@dataclass(order=True)
class Waiter:
    """排队中的领锁请求。seq 决定全局 FIFO 顺序。"""

    seq: int
    session: str = field(compare=False)
    mode: str = field(compare=False)
    start: int = field(compare=False)
    end: int = field(compare=False)


# ---------------------------------------------------------------------------
# 纯函数的区间工具，便于单测
# ---------------------------------------------------------------------------
def merge_ranges(ranges: List[Tuple[int, int]]) -> List[Tuple[int, int]]:
    """把若干 [start, end) 合并为互不相交、邻接即合并的有序列表。"""
    if not ranges:
        return []
    ordered = sorted(ranges)
    merged: List[Tuple[int, int]] = [ordered[0]]
    for start, end in ordered[1:]:
        last_start, last_end = merged[-1]
        if start <= last_end:  # 邻接（==）或重叠
            merged[-1] = (last_start, max(last_end, end))
        else:
            merged.append((start, end))
    return merged


def subtract_ranges(
    ranges: List[Tuple[int, int]], cut_start: int, cut_end: int
) -> List[Tuple[int, int]]:
    """从若干区间中挖掉 [cut_start, cut_end)，剩余区间保持有序不相交。"""
    result: List[Tuple[int, int]] = []
    for start, end in ranges:
        if cut_end <= start or cut_start >= end:
            result.append((start, end))
            continue
        if cut_start > start:
            result.append((start, cut_start))
        if cut_end < end:
            result.append((cut_end, end))
    return merge_ranges(result)


def covers(ranges: List[Tuple[int, int]], start: int, end: int) -> bool:
    """ranges 是否完整覆盖 [start, end)。"""
    cursor = start
    for r_start, r_end in sorted(ranges):
        if r_start > cursor:
            return False
        if r_end >= end:
            return True
        cursor = max(cursor, r_end)
    return cursor >= end


def contained(ranges: List[Tuple[int, int]], start: int, end: int) -> bool:
    """[start, end) 是否完整落在 ranges 中的某一个连续区间内（不跨洞）。"""
    return any(r_start <= start and end <= r_end for r_start, r_end in ranges)


def _overlaps(a_start: int, a_end: int, b_start: int, b_end: int) -> bool:
    return a_start < b_end and b_start < a_end


class LockManager:
    """每实例管理所有盘的内存区间锁与等待队列。"""

    def __init__(self) -> None:
        self._mutex = threading.RLock()
        self._cond = threading.Condition(self._mutex)
        # disk -> session -> 持有的锁条目
        self._held: Dict[str, Dict[str, List[Entry]]] = {}
        # disk -> FIFO 等待者
        self._waiters: Dict[str, List[Waiter]] = {}
        self._seq = 0
        # 409（等锁成环）与 504（等锁超时）计数，供剖析接口读取
        self.conflict_409 = 0
        self.timeout_504 = 0
        # 旧版整盘粗锁开关。热修/回退只翻转该开关并广播。
        self.legacy_mode = False

    # ------------------------------------------------------------------ 内部
    def _disk(self, disk: str) -> Dict[str, List[Entry]]:
        return self._held.setdefault(disk, {})

    def _queue(self, disk: str) -> List[Waiter]:
        return self._waiters.setdefault(disk, [])

    def _effective(self, disk: str, start: int, end: int, size: int) -> Tuple[int, int]:
        """旧版粗锁模式下把任意区间提升为整盘。"""
        if self.legacy_mode:
            return 0, size
        return start, end

    def _holder_conflict(
        self, disk: str, session: str, mode: str, start: int, end: int
    ) -> Optional[Entry]:
        """是否与其他会话已持有的锁冲突；同会话始终兼容。"""
        for other_session, entries in self._disk(disk).items():
            if other_session == session:
                continue
            for entry in entries:
                if not _overlaps(start, end, entry.start, entry.end):
                    continue
                if mode == READ and entry.mode == READ:
                    continue  # 读-读共享
                return entry
        return None

    def _blocked_by_earlier_waiter(
        self, disk: str, me: Waiter, size: int
    ) -> Optional[Waiter]:
        """公平性：排在我前面、且与我冲突的等待者存在时不能插队。"""
        for waiter in self._queue(disk):
            if waiter.seq >= me.seq:
                break
            w_start, w_end = self._effective(disk, waiter.start, waiter.end, size)
            if not _overlaps(me.start, me.end, w_start, w_end):
                continue
            if me.mode == READ and waiter.mode == READ:
                continue
            return waiter
        return None

    def _in_cycle(self, disk: str, waiter: Waiter, size: int) -> bool:
        """等待图环检测。

        节点为会话；边 u -> v 表示 u 正在等待 v 持有的冲突锁。
        从 waiter.session 出发做 DFS，若能回到自身则成环（409）。
        """
        root = waiter.session
        seen: set = set()
        stack = [root]
        while stack:
            current = stack.pop()
            if current in seen:
                continue
            seen.add(current)
            for w in self._queue(disk):
                if w.session != current:
                    continue
                w_start, w_end = self._effective(disk, w.start, w.end, size)
                for holder_session, entries in self._disk(disk).items():
                    if holder_session == w.session:
                        continue
                    for entry in entries:
                        if not _overlaps(w_start, w_end, entry.start, entry.end):
                            continue
                        if w.mode == READ and entry.mode == READ:
                            continue
                        if entry.session == root:
                            return True
                        if entry.session not in seen:
                            stack.append(entry.session)
        return False

    # ------------------------------------------------------------------ 领锁
    def acquire(
        self,
        disk: str,
        size: int,
        session: str,
        mode: str,
        start: int,
        end: int,
        timeout_ms: int,
    ) -> None:
        """限时领取 [start, end) 的共享读/独占写锁。

        成环抛 409、超时抛 504；成功返回 None。已持有的兼容锁自动合并。
        """
        if mode not in (READ, WRITE):
            raise APIError(422, "unprocessable", "mode 必须为 r 或 w")
        with self._cond:
            self._disk(disk)  # 确保盘的锁表存在
            self._seq += 1
            # 排队与持锁始终保存原始请求区间；有效区间只在冲突判定时换算，
            # 这样热修/回退翻转模式后无需改写任何已存锁的 extent。
            me = Waiter(self._seq, session, mode, start, end)

            deadline = time.monotonic() + max(timeout_ms, 0) / 1000.0
            self._queue(disk).append(me)
            try:
                while True:
                    eff_start, eff_end = self._effective(disk, start, end, size)
                    blocked = self._holder_conflict(
                        disk, session, mode, eff_start, eff_end
                    )
                    if blocked is None:
                        blocked = self._blocked_by_earlier_waiter(disk, me, size)
                    if blocked is None:
                        self._queue(disk).remove(me)
                        self._grant(disk, session, mode, start, end)
                        return
                    # 成环：立即 409，调用方已经持有的锁原样保留
                    if self._in_cycle(disk, me, size):
                        self.conflict_409 += 1
                        raise conflict(
                            f"等锁成环：会话 {session} 与会话 {blocked.session} "
                            f"在区间 [{start},{end}) 上互相等待"
                        )
                    remaining = deadline - time.monotonic()
                    if remaining <= 0:
                        self.timeout_504 += 1
                        raise timeout(
                            f"等待 {mode} 锁 [{start},{end}) 超过 {timeout_ms}ms"
                        )
                    self._cond.wait(min(_WAIT_SLICE, remaining))
            finally:
                # 异常路径（409/504/中断）确保从队列摘除并唤醒后继
                q = self._waiters.get(disk)
                if q is not None and me in q:
                    q.remove(me)
                self._cond.notify_all()

    def _grant(
        self, disk: str, session: str, mode: str, start: int, end: int
    ) -> None:
        """把 [start,end) 的 mode 锁授予 session（调用方已持锁，无外部冲突）。"""
        entries = self._disk(disk).setdefault(session, [])
        if mode == WRITE:
            # 写锁覆盖该会话在范围内的读锁；同模式写锁（含邻接）合并
            kept_reads = [
                e for e in entries
                if e.mode == READ and not _overlaps(start, end, e.start, e.end)
            ]
            write_ranges = [(e.start, e.end) for e in entries if e.mode == WRITE]
            write_ranges.append((start, end))
            entries[:] = kept_reads
            for r_start, r_end in merge_ranges(write_ranges):
                entries.append(Entry(session, WRITE, r_start, r_end))
        else:
            write_entries = [e for e in entries if e.mode == WRITE]
            read_ranges = [(e.start, e.end) for e in entries if e.mode == READ]
            read_ranges.append((start, end))
            entries[:] = write_entries
            for r_start, r_end in merge_ranges(read_ranges):
                entries.append(Entry(session, READ, r_start, r_end))
        self._cond.notify_all()

    # ------------------------------------------------------------------ 解锁
    def unlock_range(
        self, disk: str, session: str, start: int, end: int
    ) -> None:
        """释放某会话在 [start,end) 内的锁（读、写一视同仁），可造成分裂。"""
        with self._cond:
            entries = self._disk(disk).get(session)
            if not entries or not contained(
                [(e.start, e.end) for e in entries], start, end
            ):
                raise conflict(
                    f"会话 {session} 未完整持有连续区间 [{start},{end}) 的锁，无法解锁"
                )
            remaining: List[Entry] = []
            for entry in entries:
                for r_start, r_end in subtract_ranges(
                    [(entry.start, entry.end)], start, end
                ):
                    remaining.append(Entry(session, entry.mode, r_start, r_end))
            if remaining:
                self._held[disk][session] = remaining
            else:
                del self._held[disk][session]
            self._cond.notify_all()

    def downgrade(
        self, disk: str, session: str, start: int, end: int
    ) -> None:
        """把会话在 [start,end) 上的独占写锁降级为共享读锁（写降读）。"""
        with self._cond:
            entries = self._disk(disk).get(session)
            if not entries or not contained(
                [(e.start, e.end) for e in entries], start, end
            ):
                raise conflict(
                    f"会话 {session} 未完整持有连续区间 [{start},{end}) 的锁，无法降级"
                )
            result: List[Entry] = []
            downgraded_reads: List[Tuple[int, int]] = []
            for entry in entries:
                if entry.mode == WRITE:
                    for r_start, r_end in subtract_ranges(
                        [(entry.start, entry.end)], start, end
                    ):
                        result.append(Entry(session, WRITE, r_start, r_end))
                    if _overlaps(entry.start, entry.end, start, end):
                        downgraded_reads.append(
                            (max(entry.start, start), min(entry.end, end))
                        )
                else:
                    result.append(entry)
            # 既有读锁与降级得到的读锁合并
            read_ranges = [
                (e.start, e.end) for e in result if e.mode == READ
            ] + downgraded_reads
            result = [e for e in result if e.mode == WRITE]
            for r_start, r_end in merge_ranges(read_ranges):
                result.append(Entry(session, READ, r_start, r_end))
            self._held[disk][session] = result
            if not result:
                del self._held[disk][session]
            self._cond.notify_all()

    def release_session(self, session: str) -> None:
        """关闭会话：释放它在所有盘上的全部锁并移出等待队列。"""
        with self._cond:
            for disk, sessions in list(self._held.items()):
                if session in sessions:
                    del sessions[session]
            for disk, queue in list(self._waiters.items()):
                queue[:] = [w for w in queue if w.session != session]
            self._cond.notify_all()

    # ------------------------------------------------------------------ 剖析
    def held_locks(self, disk: Optional[str] = None) -> List[dict]:
        with self._mutex:
            result: List[dict] = []
            disks = [disk] if disk is not None else list(self._held.keys())
            for name in sorted(disks):
                for session in sorted(self._disk(name).keys()):
                    for entry in self._disk(name)[session]:
                        result.append(
                            {
                                "disk": name,
                                "session": entry.session,
                                "mode": entry.mode,
                                "offset": entry.start,
                                "length": entry.end - entry.start,
                            }
                        )
            return result

    def waiting_locks(self, disk: Optional[str] = None) -> List[dict]:
        with self._mutex:
            result: List[dict] = []
            disks = [disk] if disk is not None else list(self._waiters.keys())
            for name in sorted(disks):
                for waiter in self._queue(name):
                    result.append(
                        {
                            "disk": name,
                            "seq": waiter.seq,
                            "session": waiter.session,
                            "mode": waiter.mode,
                            "offset": waiter.start,
                            "length": waiter.end - waiter.start,
                        }
                    )
            return result

    def snapshot(self) -> dict:
        with self._mutex:
            return {
                "legacy_mode": self.legacy_mode,
                "held": self.held_locks(),
                "waiting": self.waiting_locks(),
                "conflict_409": self.conflict_409,
                "timeout_504": self.timeout_504,
            }

    # ------------------------------------------------------------------ 模式
    def set_legacy_mode(self, enabled: bool) -> None:
        """热修（False）/ 回退（True）。只翻转开关并广播，进程 PID 不变。"""
        with self._cond:
            self.legacy_mode = bool(enabled)
            self._cond.notify_all()
