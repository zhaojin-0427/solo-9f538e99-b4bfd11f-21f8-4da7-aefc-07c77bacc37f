"""随机并发压测：高争用下验证区间锁安全不变量与稳定性。

N 个工作会话在同一张盘的同一热点区间上随机领读/写锁、解锁、降读、读写数据。
每轮操作后通过剖析接口校验跨会话锁不变量：
  * 两把不同会话的锁区间重叠时，模式必须都是读；
  * 任何写锁都不得与其他会话的任何锁重叠。
另统计 200/409/504 分布与峰值 RSS。
"""
from __future__ import annotations

import hashlib
import os
import random
import sys
import tempfile
import threading
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from app.server import make_server  # noqa: E402
from tests.client import Client  # noqa: E402

K = 1024
M = 1024 * 1024
DISK = "stress"
HOT_END = 512 * K  # 热点都落在前 512KiB，制造高争用


def overlaps(a: dict, b: dict) -> bool:
    return a["offset"] < b["offset"] + b["length"] and b["offset"] < a["offset"] + a["length"]


def assert_invariants(c: Client) -> None:
    held = c.get("/admin/profiling")[1]["held_locks"]
    on_disk = [h for h in held if h["disk"] == DISK]
    for i in range(len(on_disk)):
        for j in range(i + 1, len(on_disk)):
            x, y = on_disk[i], on_disk[j]
            if x["session"] == y["session"] or not overlaps(x, y):
                continue
            assert x["mode"] == "r" and y["mode"] == "r", (
                f"锁安全不变量破坏：{x} 与 {y} 重叠且非共读")


def worker(c: Client, sess: str, stop: threading.Event, stats: dict,
           stats_lock: threading.Lock, seed: int) -> None:
    rnd = random.Random(seed)
    held: list[tuple[int, int, str]] = []  # 本会话当前持有的 (start,end,mode)
    while not stop.is_set():
        action = rnd.choices(
            ["acq_r", "acq_w", "unlock", "downgrade", "read", "write"],
            weights=[3, 3, 2, 1, 2, 2], k=1)[0]
        try:
            if action in ("acq_r", "acq_w"):
                length = rnd.choice([1, 4 * K, 32 * K, 64 * K])
                start = rnd.randrange(0, HOT_END - length + 1)
                mode = "r" if action == "acq_r" else "w"
                st, _, _ = c.post(f"/disks/{DISK}/locks", {
                    "session": sess, "mode": mode, "offset": start,
                    "length": length, "timeout_ms": rnd.choice([0, 50, 200])})
                with stats_lock:
                    stats[st] = stats.get(st, 0) + 1
                if st == 200:
                    held.append((start, start + length, mode))
            elif held and action == "unlock":
                start, end, _ = rnd.choice(held)
                st, _, _ = c.post(f"/disks/{DISK}/unlock", {
                    "session": sess, "offset": start, "length": end - start})
                with stats_lock:
                    stats[st] = stats.get(st, 0) + 1
                if st == 200:
                    held = [h for h in held if not (h[0] == start and h[1] == end)]
            elif held and action == "downgrade":
                writes = [h for h in held if h[2] == "w"]
                if writes:
                    start, end, _ = rnd.choice(writes)
                    st, _, _ = c.post(f"/disks/{DISK}/downgrade", {
                        "session": sess, "offset": start, "length": end - start})
                    with stats_lock:
                        stats[st] = stats.get(st, 0) + 1
                    if st == 200:
                        held = [(s, e, "r" if (s, e) == (start, end) else m)
                                for (s, e, m) in held]
            elif held and action == "read":
                start, end, mode = rnd.choice(held)
                length = min(end - start, 16 * K)
                st, _, _ = c.get(
                    f"/disks/{DISK}/data?session={sess}&offset={start}&length={length}",
                    raw=True)
                with stats_lock:
                    stats[st] = stats.get(st, 0) + 1
            elif held and action == "write":
                writes = [h for h in held if h[2] == "w"]
                if writes:
                    start, end, _ = rnd.choice(writes)
                    length = min(end - start, 4 * K)
                    block = os.urandom(length)
                    digest = hashlib.sha256(block).hexdigest()
                    st, _, _ = c.post(
                        f"/disks/{DISK}/data?session={sess}&offset={start}"
                        f"&length={length}&sha256={digest}", body=block)
                    with stats_lock:
                        stats[st] = stats.get(st, 0) + 1
        except Exception as exc:  # 网络/超时等不应让线程静默死掉
            with stats_lock:
                stats["exc"] = stats.get("exc", 0) + 1
                stats.setdefault("errors", []).append(repr(exc))
        # 周期性归还，避免单会话长期占满
        if len(held) > 4:
            s0, e0, _ = held.pop(0)
            c.post(f"/disks/{DISK}/unlock",
                   {"session": sess, "offset": s0, "length": e0 - s0})


def main() -> int:
    data_dir = tempfile.mkdtemp(prefix="iv-stress-")
    # 压测数据量小，给小配额即可，关注锁正确性而非容量
    httpd = make_server("127.0.0.1", 0, data_dir, 8 * M, legacy=False)
    threading.Thread(target=httpd.serve_forever,
                     kwargs={"poll_interval": 0.05}, daemon=True).start()
    c = Client(f"http://127.0.0.1:{httpd.server_address[1]}")
    c.post(f"/disks/{DISK}", {"size": 64 * M})
    sessions = [c.post("/sessions")[1]["session"] for _ in range(8)]

    stop = threading.Event()
    stats: dict = {}
    stats_lock = threading.Lock()
    threads = [
        threading.Thread(target=worker,
                         args=(c, sess, stop, stats, stats_lock, 1000 + i))
        for i, sess in enumerate(sessions)
    ]
    duration = float(os.environ.get("STRESS_SECONDS", "8"))
    t0 = time.monotonic()
    for th in threads:
        th.start()
    # 压测期间反复校验锁安全不变量
    checks = 0
    while time.monotonic() - t0 < duration:
        assert_invariants(c)
        checks += 1
        time.sleep(0.05)
    stop.set()
    for th in threads:
        th.join(timeout=10)
    # 关全部会话后锁应清空
    for sess in sessions:
        c.delete(f"/sessions/{sess}")
    prof = c.get("/admin/profiling")[1]
    assert prof["held_locks"] == [], "关会话后仍有残留锁"
    assert_invariants(c)
    httpd.shutdown()

    total = sum(v for k, v in stats.items() if isinstance(k, int))
    print(f"压测 {duration:.0f}s | 8 会话 | 操作 {total} 次 | 不变量校验 {checks} 轮")
    print("状态码分布:", {k: v for k, v in sorted(stats.items()) if k != "errors"})
    print(f"409={prof['conflict_409']} 504={prof['timeout_504']} "
          f"峰值RSS={prof['rss_bytes'] / M:.1f}MiB")
    if stats.get("exc"):
        print("线程异常:", stats["errors"][:5])
        return 1
    assert total > 1000, "操作样本过少"
    assert prof["rss_bytes"] < 64 * M, "RSS 超 64MiB"
    print("并发压测通过 ✅ 锁安全不变量始终成立，无异常、内存有界")
    return 0


if __name__ == "__main__":
    sys.exit(main())
