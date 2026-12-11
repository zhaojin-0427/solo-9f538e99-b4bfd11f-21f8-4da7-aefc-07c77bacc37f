"""测试用极简 HTTP 客户端（标准库），返回 (status, json_or_bytes, headers)。"""
from __future__ import annotations

import json as _json
import urllib.error
import urllib.request
from typing import Optional, Tuple


class Client:
    def __init__(self, base: str) -> None:
        self.base = base.rstrip("/")

    def request(
        self,
        method: str,
        path: str,
        body: Optional[bytes | dict] = None,
        raw: bool = False,
    ) -> Tuple[int, object, dict]:
        url = self.base + path
        data = None
        headers = {}
        if body is not None:
            if isinstance(body, dict):
                data = _json.dumps(body).encode("utf-8")
                headers["Content-Type"] = "application/json"
            else:
                data = body
        req = urllib.request.Request(url, data=data, method=method, headers=headers)
        try:
            with urllib.request.urlopen(req, timeout=30) as resp:
                payload = resp.read()
                info = dict(resp.headers)
        except urllib.error.HTTPError as err:
            payload = err.read()
            info = dict(err.headers)
            status = err.code
        else:
            status = 200
        if raw:
            return status, payload, info
        try:
            return status, _json.loads(payload.decode("utf-8")), info
        except (ValueError, UnicodeDecodeError):
            return status, payload, info

    def get(self, path: str, raw: bool = False):
        return self.request("GET", path, raw=raw)

    def post(self, path: str, body: Optional[bytes | dict] = None, raw: bool = False):
        return self.request("POST", path, body=body or {}, raw=raw)

    def delete(self, path: str):
        return self.request("DELETE", path)
