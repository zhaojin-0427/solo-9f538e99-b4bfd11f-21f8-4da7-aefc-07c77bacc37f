"""镜像卷服务（image volume service）。

纯标准库实现：
  - lockmgr  : 区间共享/独占锁（领锁、解锁分裂、合并、写降读、死锁检测、公平队列）
  - volume   : 稀疏盘存储（未写读 0、SHA-256 原子写、12MiB 卷配额）
  - server   : HTTP API（线程服务器，常驻内存受限）
"""

__all__ = ["lockmgr", "volume", "server", "errors"]
