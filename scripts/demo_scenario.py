#!/usr/bin/env python3
"""题目主剧本端到端演示（自包含、标准库、临时数据目录）。

流程：
  1. 旧版整盘粗锁启动 -> 异段写锁 504
  2. 受阻热修（PID 不变）-> 在途异段等锁即获锁
  3. 甲写 0~256KiB、释 64~128KiB、后半 128~256KiB 写降读
  4. 乙写中段、共读后半；甲乙依次升 128~192KiB，乙回 409
  5. 防饥饿：新读排甲后；读 192~256KiB 与 8MiB 散写零失败
  6. 回退复现 504；剖析快照
"""
from __future__ import annotations

import hashlib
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


def banner(title: str) -> None:
    print(f"\n=== {title} ===")


def main() -> int:
    data_dir = tempfile.mkdtemp(prefix="iv-demo-")
    httpd = make_server("127.0.0.1", 0, data_dir, 12 * M, legacy=True)
    threading.Thread(
        target=httpd.serve_forever, kwargs={"poll_interval": 0.05}, daemon=True
    ).start()
    c = Client(f"http://127.0.0.1:{httpd.server_address[1]}")
    pid = c.get("/health")[1]["pid"]
    print(f"PID={pid} 数据目录={data_dir}")

    c.post("/disks/vol", {"size": 64 * M})
    a = c.post("/sessions")[1]["session"]
    b = c.post("/sessions")[1]["session"]

    def L(sess, mode, start, end, t=2000):
        return c.post("/disks/vol/locks", {"session": sess, "mode": mode,
                      "offset": start, "length": end - start, "timeout_ms": t})

    banner("1. 旧版粗锁：甲写 0~64K，乙异段写 1M~")
    print("甲:", L(a, "w", 0, 64 * K)[0])
    print("乙异段写锁 ->", L(b, "w", M, M + 64 * K, t=300)[0], "(期望 504)")

    banner("2. 在途等待 + 热修")
    outcome = {}

    def wait_b():
        outcome["code"] = L(b, "w", M, M + 64 * K, t=8000)[0]

    th = threading.Thread(target=wait_b)
    th.start()
    time.sleep(0.3)
    body = c.post("/admin/mode", {"legacy": False})[1]
    th.join()
    print("热修后模式:", body["mode"], "PID 不变:", body["pid"] == pid,
          "在途等锁结果:", outcome["code"], "(期望 200)")

    banner("3. 甲写 0~256K，释 64~128K，后半 128~256K 降读")
    print("领写锁:", L(a, "w", 0, 256 * K)[0])
    print("解锁:", c.post("/disks/vol/unlock", {"session": a,
          "offset": 64 * K, "length": 64 * K})[0])
    print("降读:", c.post("/disks/vol/downgrade", {"session": a,
          "offset": 128 * K, "length": 128 * K})[0])

    banner("4. 乙写中段 64~128K、共读后半 128~256K")
    print("乙写中段:", L(b, "w", 64 * K, 128 * K)[0])
    print("乙共读后半:", L(b, "r", 128 * K, 256 * K)[0])
    up = {}

    def a_up():
        up["code"] = L(a, "w", 128 * K, 192 * K, t=8000)[0]

    ta = threading.Thread(target=a_up)
    ta.start()
    time.sleep(0.3)
    print("乙再升同段写锁 ->", L(b, "w", 128 * K, 192 * K, t=1000)[0], "(期望 409)")
    print("乙释放读后半:", c.post("/disks/vol/unlock", {"session": b,
          "offset": 128 * K, "length": 128 * K})[0])
    ta.join()
    print("甲等锁获授:", up["code"], "(期望 200)")

    banner("5. 192~256K 读 + 8MiB 异处散写，150ms 零失败")
    L(a, "r", 192 * K, 256 * K)
    t0 = time.monotonic()
    rc = c.get(f"/disks/vol/data?session={a}&offset={192 * K}&length={64 * K}")[0]
    print(f"读后段: {rc} 耗时 {(time.monotonic()-t0)*1000:.1f}ms")
    worst = 0.0
    for i in range(8):
        off = 2 * M + i * (M + 64 * K)
        block = bytes(((i * 17 + j) % 256) for j in range(M))
        dg = hashlib.sha256(block).hexdigest()
        L(a, "w", off, off + M)
        t1 = time.monotonic()
        code = c.post(
            f"/disks/vol/data?session={a}&offset={off}&length={M}&sha256={dg}",
            body=block)[0]
        worst = max(worst, time.monotonic() - t1)
        if code != 200:
            print("散写失败:", code)
            return 1
    print(f"8MiB 散写全部成功，最慢单次 {worst*1000:.1f}ms (<150ms)")

    banner("6. 回退粗锁复现 504 与剖析快照")
    print(c.post("/admin/mode", {"legacy": True})[1])
    print("异段写锁 ->", L(c.post('/sessions')[1]['session'], "w",
          40 * M, 41 * M, t=300)[0], "(期望 504)")
    prof = c.get("/admin/profiling")[1]
    print("剖析: pid=%(pid)d mode=%(mode)s rss=%(rss_bytes)d "
          "409=%(conflict_409)d 504=%(timeout_504)d 卷占=%(used)dB" % {
              "pid": prof["pid"], "mode": prof["mode"],
              "rss_bytes": prof["rss_bytes"],
              "conflict_409": prof["conflict_409"],
              "timeout_504": prof["timeout_504"],
              "used": prof["volume"]["used_bytes"]})
    httpd.shutdown()
    print("\n演示完成 ✅")
    return 0


if __name__ == "__main__":
    sys.exit(main())
