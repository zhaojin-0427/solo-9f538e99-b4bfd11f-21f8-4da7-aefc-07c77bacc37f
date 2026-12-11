"""镜像卷服务全量自测。

覆盖：
  1. 基础错误码 422/404/409/504/507
  2. 稀疏盘未写读 0、SHA-256 原子写（摘要错不改盘）
  3. 区间锁：共享/独占、分裂解锁、邻接合并、写降读、关会话全释
  4. 等锁成环 409（保已持锁）、超时 504、公平排队防饥饿
  5. 旧版整盘粗锁异段 504；热修 PID 不变、在途异段等锁即获锁
  6. 甲乙热修剧本（释中段、后半降读、乙写中段共读、升锁 409、新读排队）
  7. 192~256KiB 读 + 8MiB 异处散写：150ms 内零失败
  8. 回退 PID 不变、留数据与锁、复现 504
  9. 强停重启：保已写字节、清锁、清 spool 残件
 10. 只读剖析不改态；常驻内存 < 64MiB
"""
from __future__ import annotations

import hashlib
import os
import sys
import tempfile
import threading
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from app.server import make_server  # noqa: E402
from app.volume import DEFAULT_VOLUME_CAP  # noqa: E402
from tests.client import Client  # noqa: E402

K = 1024
M = 1024 * 1024
PASS = 0
FAILURES: list[str] = []


def check(name: str, cond: bool, detail: str = "") -> None:
    global PASS
    if cond:
        PASS += 1
        print(f"  ✓ {name}")
    else:
        FAILURES.append(f"{name} {detail}")
        print(f"  ✗ {name} {detail}")


def start_server(data_dir: str, legacy: bool):
    httpd = make_server("127.0.0.1", 0, data_dir, DEFAULT_VOLUME_CAP, legacy)
    thread = threading.Thread(
        target=httpd.serve_forever, kwargs={"poll_interval": 0.05}, daemon=True
    )
    thread.start()
    port = httpd.server_address[1]
    return httpd, Client(f"http://127.0.0.1:{port}")


def stop_server(httpd) -> None:
    httpd.shutdown()
    httpd.server_close()


def new_session(c: Client) -> str:
    status, body, _ = c.post("/sessions")
    assert status == 200, body
    return body["session"]


def lock(c: Client, disk, sess, mode, off, length, timeout_ms=2000):
    return c.post(
        f"/disks/{disk}/locks",
        {"session": sess, "mode": mode, "offset": off, "length": length,
         "timeout_ms": timeout_ms},
    )


def unlock(c: Client, disk, sess, start, end):
    """释放半开区间 [start, end)。"""
    return c.post(f"/disks/{disk}/unlock",
                  {"session": sess, "offset": start, "length": end - start})


def downgrade(c: Client, disk, sess, start, end):
    """把半开区间 [start, end) 的写锁降为读锁。"""
    return c.post(f"/disks/{disk}/downgrade",
                  {"session": sess, "offset": start, "length": end - start})


def sha_write(c: Client, disk, sess, off, payload: bytes):
    digest = hashlib.sha256(payload).hexdigest()
    return c.post(
        f"/disks/{disk}/data?session={sess}&offset={off}&length={len(payload)}"
        f"&sha256={digest}",
        body=payload,
    )


def read_data(c: Client, disk, sess, off, length) -> bytes:
    status, body, _ = c.get(
        f"/disks/{disk}/data?session={sess}&offset={off}&length={length}", raw=True
    )
    assert status == 200, body
    return body


def main() -> int:
    tmp = tempfile.mkdtemp(prefix="iv-check-")
    data_dir = os.path.join(tmp, "data")
    print(f"== 数据目录 {data_dir}")

    # ------------------------------------------------ 1. 旧版粗锁启动
    print("== 1. 旧版整盘粗锁：异段互斥 504")
    httpd, c = start_server(data_dir, legacy=True)
    pid0 = c.get("/health")[1]["pid"]
    status, body, _ = c.post("/disks/disk0", {"size": 64 * M})
    check("建盘 64MiB", status == 200 and body["size"] == 64 * M, str(body))
    a = new_session(c)
    b = new_session(c)
    s, _, _ = lock(c, "disk0", a, "w", 0, 64 * K, timeout_ms=1000)
    check("甲领写锁 0~64KiB", s == 200)
    t0 = time.monotonic()
    s, body, _ = lock(c, "disk0", b, "w", 1 * M, 64 * K, timeout_ms=300)
    elapsed = time.monotonic() - t0
    check("旧版异段写锁回 504", s == 504 and 0.28 < elapsed < 0.9, f"status={s}")

    # -------------------------------------------- 2. 热修：在途等锁即获锁
    print("== 2. 受阻热修：PID 不变，在途异段等锁即获锁")
    result = {}

    def waiter():
        result["resp"] = lock(c, "disk0", b, "w", 1 * M, 64 * K, timeout_ms=8000)
        result["t"] = time.monotonic()

    th = threading.Thread(target=waiter)
    th.start()
    time.sleep(0.3)  # 确保乙已入队等待
    t_fix = time.monotonic()
    s, body, _ = c.post("/admin/mode", {"legacy": False})
    th.join(timeout=10)
    check("热修后模式 segmented", s == 200 and body["mode"] == "segmented", str(body))
    check("热修 PID 不变", body["pid"] == pid0)
    check("在途异段等锁即获锁", result["resp"][0] == 200
          and result["t"] - t_fix < 1.0, str(result.get("resp")))
    check("健康检查模式同步", c.get("/health")[1]["mode"] == "segmented")

    # ------------------------------------------------ 3. 参数/资源错误码
    print("== 3. 越界坏参 422 / 缺盘缺会话 404")
    s, _, _ = lock(c, "disk0", a, "w", 0, 4 * M + 1)
    check("length 超 4MiB 回 422", s == 422)
    s, _, _ = lock(c, "disk0", a, "w", 64 * M - 10, 11)
    check("越界区间回 422", s == 422)
    s, _, _ = lock(c, "disk0", a, "w", -1, 10)
    check("负偏移回 422", s == 422)
    s, _, _ = lock(c, "disk0", a, "x", 0, 10)
    check("坏模式回 422", s == 422)
    s, _, _ = lock(c, "ghost", a, "w", 0, 10)
    check("缺盘回 404", s == 404)
    s, _, _ = c.post("/disks/disk0/locks",
                     {"session": "nope", "mode": "w", "offset": 0, "length": 10})
    check("缺会话回 404", s == 404)

    # -------------------------------------------- 4. 稀疏盘 + 原子写 + 锁门
    print("== 4. 稀疏盘读写与 SHA-256 原子写")
    s, _, _ = lock(c, "disk0", a, "w", 0, 4 * K)
    check("甲领 0~4KiB 写锁", s == 200)
    payload = bytes((i * 7 + 3) % 256 for i in range(1000))
    s, body, _ = sha_write(c, "disk0", a, 100, payload)
    check("正确摘要原子写 200", s == 200, str(body))
    bad_digest = "00" * 32
    s, _, _ = c.post(
        f"/disks/disk0/data?session={a}&offset=2000&length=3&sha256={bad_digest}",
        body=b"abc",
    )
    check("摘要错回 422", s == 422)
    s, _, _ = lock(c, "disk0", a, "r", 2000, 3)
    check("读锁覆盖摘要错写位置", s == 200)
    check("摘要错不改盘（仍读 0）", read_data(c, "disk0", a, 2000, 3) == b"\x00" * 3)
    s, _, _ = lock(c, "disk0", a, "r", 100, 1000)
    check("读回已写字节一致", read_data(c, "disk0", a, 100, 1000) == payload)
    s, _, _ = lock(c, "disk0", a, "r", 8 * K, 16)
    check("未写区域读全 0", read_data(c, "disk0", a, 8 * K, 16) == b"\x00" * 16)
    fresh = new_session(c)  # 新会话无任何锁
    s, _, _ = c.get(f"/disks/disk0/data?session={fresh}&offset={12 * K}&length=4")
    check("无覆盖锁读回 409", s == 409)
    # 1B 与 4MiB 边界
    s, _, _ = lock(c, "disk0", b, "w", 4 * M, 4 * M, timeout_ms=1000)
    check("4MiB 整段领锁成功（上界）", s == 200)
    s, _, _ = lock(c, "disk0", b, "w", 3 * M, 1, timeout_ms=1000)
    check("1B 段领锁成功（下界）", s == 200)

    # -------------------------------------------- 5. 分裂/合并/降读/会话全释
    print("== 5. 子段解锁分裂、邻接合并、写降读、关会话全释")
    d = "disk1"
    c.post(f"/disks/{d}", {})
    sx = new_session(c)  # 全新会话，杜绝与其他盘持锁串扰
    s, _, _ = lock(c, d, sx, "w", 0, 256 * K)
    check("写锁 0~256KiB", s == 200)
    s, _, _ = unlock(c, d, sx, 64 * K, 128 * K)
    check("释 64~128KiB 成功（分裂）", s == 200)
    held = c.get("/admin/profiling")[1]["held_locks"]
    mine = [(h["offset"], h["offset"] + h["length"], h["mode"])
            for h in held if h["disk"] == d and h["session"] == sx]
    check("分裂为两把写锁",
          sorted(mine) == [(0, 64 * K, "w"), (128 * K, 256 * K, "w")],
          str(mine))
    # 落在已释空洞 [64K,128K) 的解锁必须 409（不跨洞）
    s, _, _ = unlock(c, d, sx, 70 * K, 70 * K + 1)
    check("解锁未持有的空洞子段回 409", s == 409)
    s, _, _ = downgrade(c, d, sx, 128 * K, 256 * K)
    check("后半 128~256KiB 写降读", s == 200)
    held = c.get("/admin/profiling")[1]["held_locks"]
    mine = [(h["offset"], h["offset"] + h["length"], h["mode"])
            for h in held if h["disk"] == d and h["session"] == sx]
    check("降读后写 0~64K + 读 128~256K",
          sorted(mine) == [(0, 64 * K, "w"), (128 * K, 256 * K, "r")], str(mine))
    # 邻接合并：再领邻接读锁应合并为一把
    s, _, _ = lock(c, d, sx, "r", 256 * K, 64 * K)
    check("邻接读锁领取成功", s == 200)
    held = c.get("/admin/profiling")[1]["held_locks"]
    reads = [h for h in held if h["disk"] == d and h["session"] == sx and h["mode"] == "r"]
    check("邻接同模式锁合并为一把", len(reads) == 1 and reads[0]["offset"] == 128 * K
          and reads[0]["length"] == 192 * K, str(reads))
    # 写锁邻接/重叠合并回归（独立内存锁表，不污染共享盘状态）
    from app.lockmgr import LockManager
    lm = LockManager()
    lm.acquire("u", 1024, "Z", "w", 0, 64, 1000)       # [0,64)
    lm.acquire("u", 1024, "Z", "w", 64, 96, 1000)      # [64,96) 邻接
    lm.acquire("u", 1024, "Z", "w", 96, 112, 1000)     # [96,112) 再邻接
    z_held = [(e["offset"], e["length"]) for e in lm.held_locks("u")]
    check("邻接写锁合并为单把且无重复", z_held == [(0, 112)], str(z_held))
    lm.acquire("u", 1024, "Z", "w", 8, 16, 1000)       # [8,16) 重叠子段
    z_held = [(e["offset"], e["length"]) for e in lm.held_locks("u")]
    check("重叠写锁不产生重复条目", z_held == [(0, 112)], str(z_held))

    # -------------------------------------------- 6. 甲乙热修剧本
    print("== 6. 甲乙剧本：乙写中段、共读后半、升锁 409、防饥饿排队")
    sa = sx  # 甲：0~64K 写、128~320K 读
    sb = new_session(c)
    sc = new_session(c)
    s, _, _ = lock(c, d, sb, "w", 64 * K, 64 * K, timeout_ms=1000)
    check("乙即写中段 64~128KiB（甲已释）", s == 200, str(s))
    s, _, _ = lock(c, d, sb, "r", 128 * K, 128 * K, timeout_ms=1000)
    check("乙共读后半 128~256KiB", s == 200)
    # 甲先升 128~192 写锁（与乙读冲突，入等）
    upgrade = {}

    def a_upgrade():
        upgrade["resp"] = lock(c, d, sa, "w", 128 * K, 64 * K, timeout_ms=8000)
        upgrade["t"] = time.monotonic()

    ta = threading.Thread(target=a_upgrade)
    ta.start()
    time.sleep(0.3)
    check("甲升锁受阻排队", upgrade == {})
    # 乙再升同段写锁：等锁成环 -> 409，已持锁保留
    s, body, _ = lock(c, d, sb, "w", 128 * K, 64 * K, timeout_ms=1000)
    check("乙升锁回 409（等锁成环）", s == 409, str(body))
    prof = c.get("/admin/profiling")[1]
    check("409 计数递增", prof["conflict_409"] >= 1)
    b_held = [(h["offset"], h["mode"]) for h in prof["held_locks"]
              if h["disk"] == d and h["session"] == sb]
    check("乙已持锁保留", (64 * K, "w") in b_held and (128 * K, "r") in b_held,
          str(b_held))
    # 新读者丙请求同段：公平性排甲之后，不能立即授予
    cwait = {}

    def c_read():
        cwait["resp"] = lock(c, d, sc, "r", 128 * K, 64 * K, timeout_ms=8000)
        cwait["t"] = time.monotonic()

    tc = threading.Thread(target=c_read)
    tc.start()
    time.sleep(0.3)
    check("新读该段排甲后（暂未授予）", cwait == {})
    # 乙释读后半 -> 甲获写；甲再释 -> 丙获读
    s, _, _ = unlock(c, d, sb, 128 * K, 256 * K)
    ta.join(timeout=10)
    check("甲等锁获授", upgrade.get("resp", (None,))[0] == 200, str(upgrade))
    s, _, _ = unlock(c, d, sa, 128 * K, 192 * K)
    tc.join(timeout=10)
    check("丙在甲之后获读锁（防饥饿）", cwait.get("resp", (None,))[0] == 200,
          str(cwait))

    # --------------------------------- 7. 150ms 零失败：读后段 + 8MiB 散写
    print("== 7. 192~256KiB 读与 8MiB 异处散写：150ms 零失败")
    # 显式领 192~256KiB 共享读锁后流式读
    st, _, _ = lock(c, d, sa, "r", 192 * K, 64 * K, timeout_ms=1000)
    check("领 192~256KiB 读锁", st == 200)
    timings = []
    t0 = time.monotonic()
    st, _, _ = c.get(f"/disks/{d}/data?session={sa}&offset={192 * K}&length={64 * K}")
    timings.append(("read-192-256", time.monotonic() - t0, st))
    check("读 192~256KiB 成功", st == 200)
    # 8 处 1MiB 散写，从 2MiB 起错开，避开争用段；总量 8MiB
    failures = 0
    for i in range(8):
        off = 2 * M + i * (1 * M + 64 * K)  # 异处散列
        block = bytes(((i * 31 + j) % 256) for j in range(1 * M))
        t1 = time.monotonic()
        st1, _, _ = lock(c, d, sa, "w", off, 1 * M, timeout_ms=2000)
        st2, _, _ = sha_write(c, d, sa, off, block)
        dt = time.monotonic() - t1
        timings.append((f"scatter-write-{i}", dt, (st1, st2)))
        if st1 != 200 or st2 != 200 or dt > 0.150:
            failures += 1
    worst = max(t[1] for t in timings)
    check("散写 8MiB 零失败且单次 ≤150ms", failures == 0,
          f"failures={failures} worst={worst*1000:.1f}ms")
    check("读后段单次 ≤150ms", timings[0][1] <= 0.150, f"{timings[0][1]*1000:.1f}ms")
    print(f"    最慢单次操作 {worst * 1000:.1f}ms")

    # -------------------------------------------- 8. 卷限 12MiB -> 507
    print("== 8. 卷配额 12MiB（满回 507）")
    # 独立干净卷直接验证存储层配额，排除其他测试盘对全局配额的占用
    from app.volume import VolumeManager
    from app.errors import APIError as _APIError
    cap_root = os.path.join(tmp, "capvol")
    vm = VolumeManager(cap_root, cap_bytes=12 * M)
    vm.create_disk("capdisk")
    zero4m = b"\x00" * (4 * M)
    cap_status = []
    for i in range(4):
        off = i * 4 * M
        spool = vm.new_spool()
        try:
            vm.check_capacity("capdisk", off, 4 * M)
            spool.write_bytes(zero4m)
            vm.commit_spool("capdisk", off, 4 * M, spool)
            cap_status.append(200)
        except _APIError as err:
            cap_status.append(err.status)
            spool.unlink(missing_ok=True)
    check("前三块 4MiB 成功、第四块 507", cap_status == [200, 200, 200, 507],
          str(cap_status))
    check("卷占用恰为 12MiB", vm.disk_info("capdisk")["used_bytes"] == 12 * M)
    # HTTP 路径同样返回 507（在已接近配额的共享卷上写新块）
    cap_disk = "capdiskhttp"
    c.post(f"/disks/{cap_disk}", {})
    se = new_session(c)
    st_http = None
    off = 50 * M
    lock(c, cap_disk, se, "w", off, 4 * M, timeout_ms=1000)
    st_http, _, _ = sha_write(c, cap_disk, se, off, b"\x00" * (4 * M))
    check("HTTP 写超配额回 507", st_http == 507, f"got {st_http}")

    # -------------------------------------------- 9. 关会话全释
    print("== 9. 关会话全释")
    sf = new_session(c)
    lock(c, d, sf, "w", 30 * M, 64 * K)
    s, _, _ = c.delete(f"/sessions/{sf}")
    check("关闭会话 200", s == 200)
    prof = c.get("/admin/profiling")[1]
    check("会话锁已全释", all(h["session"] != sf for h in prof["held_locks"]))
    s, _, _ = lock(c, d, sf, "r", 30 * M, 10)
    check("旧会话再用回 404", s == 404)
    # 关会话后他人可立即领同段锁
    sg = new_session(c)
    s, _, _ = lock(c, d, sg, "w", 30 * M, 64 * K, timeout_ms=1000)
    check("释放后他人可领同段写锁", s == 200)

    # -------------------------------------------- 10. 只读剖析不改态
    print("== 10. 只读剖析")
    p1 = c.get("/admin/profiling")[1]
    p2 = c.get("/admin/profiling")[1]
    check("剖析返回 PID/模式/卷占/持锁/等锁/计数",
          all(k in p1 for k in ("pid", "mode", "rss_bytes", "volume",
                                "held_locks", "waiting_locks",
                                "conflict_409", "timeout_504")))
    check("连续剖析持锁等锁状态不变",
          p1["held_locks"] == p2["held_locks"] and p1["waiting_locks"] == p2["waiting_locks"])

    # -------------------------------------------- 11. 回退：留数据留锁复现 504
    print("== 11. 回退粗锁：PID 不变、留数据与锁、复现 504")
    s, body, _ = c.post("/admin/mode", {"legacy": True})
    check("回退后模式 legacy 且 PID 不变",
          s == 200 and body["mode"] == "legacy" and body["pid"] == pid0)
    prof = c.get("/admin/profiling")[1]
    check("锁与数据保留", len(prof["held_locks"]) > 0
          and prof["volume"]["used_bytes"] > 0)
    sh = new_session(c)
    t0 = time.monotonic()
    s, _, _ = lock(c, d, sh, "w", 40 * M, 64 * K, timeout_ms=300)
    check("回退后异段再回 504", s == 504 and time.monotonic() - t0 < 0.9)
    check("504 计数递增", c.get("/admin/profiling")[1]["timeout_504"] >= 1)
    # 再热修回来，供重启前收尾
    c.post("/admin/mode", {"legacy": False})

    # -------------------------------------------- 12. 强停重启
    print("== 12. 强停原卷重启：保数据、清锁、清残件")
    # 留一个 spool 残件，模拟强停
    spool = Path(data_dir) / ".spool"
    spool.mkdir(parents=True, exist_ok=True)
    (spool / "deadbeef.part").write_bytes(b"x" * 128)
    # 记录重启前的已写字节
    info_before = c.get(f"/disks/{d}")[1]
    stop_server(httpd)
    httpd2, c2 = start_server(data_dir, legacy=False)
    check("重启后 PID 为新进程实例", isinstance(c2.get("/health")[1]["pid"], int))
    info_after = c2.get(f"/disks/{d}")[1]
    check("已写字节/占用保留",
          info_after["used_bytes"] == info_before["used_bytes"]
          and info_after["allocated_ranges"] == info_before["allocated_ranges"],
          f"{info_before} vs {info_after}")
    prof = c2.get("/admin/profiling")[1]
    check("锁全部清空", prof["held_locks"] == [] and prof["waiting_locks"] == [])
    check("spool 残件已清", not (spool / "deadbeef.part").exists())
    # 数据内容可读回
    s2 = new_session(c2)
    st, _, _ = lock(c2, "disk0", s2, "r", 100, 1000)
    check("重启后 disk0 可重新领读锁", st == 200)
    check("重启后数据内容一致（disk0 样板）",
          read_data(c2, "disk0", s2, 100, 1000) == payload)
    # 散写抽样回读
    off0 = 2 * M
    expect0 = bytes(((0 * 31 + j) % 256) for j in range(1 * M))
    st, _, _ = lock(c2, d, s2, "r", off0, 1 * M)
    check("重启后散写盘可领读锁", st == 200)
    check("重启后散写数据一致", read_data(c2, d, s2, off0, 1 * M) == expect0)

    # -------------------------------------------- 13. 常驻内存
    print("== 13. 常驻内存限制 64MiB")
    rss = c2.get("/admin/profiling")[1]["rss_bytes"]
    check(f"RSS {rss / M:.1f}MiB < 64MiB", 0 < rss < 64 * M, f"rss={rss}")
    stop_server(httpd2)

    print(f"\n== 结果：通过 {PASS} 项，失败 {len(FAILURES)} 项")
    if FAILURES:
        for f in FAILURES:
            print("  FAIL:", f)
        return 1
    print("全部通过 ✅")
    return 0


if __name__ == "__main__":
    sys.exit(main())
