"""统一的 API 错误类型。"""
from __future__ import annotations


class APIError(Exception):
    """携带 HTTP 状态码与稳定错误码的业务异常。"""

    def __init__(self, status: int, code: str, message: str):
        super().__init__(message)
        self.status = status
        self.code = code
        self.message = message

    def to_dict(self) -> dict:
        return {"error": self.code, "message": self.message}


def bad_request(message: str) -> APIError:
    return APIError(422, "unprocessable", message)


def not_found(message: str) -> APIError:
    return APIError(404, "not_found", message)


def conflict(message: str) -> APIError:
    return APIError(409, "conflict", message)


def timeout(message: str) -> APIError:
    return APIError(504, "lock_timeout", message)


def insufficient_volume(message: str) -> APIError:
    return APIError(507, "volume_full", message)
