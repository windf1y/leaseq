"""LeaseQ 测试脚本的公共组件：着色输出、断言汇总、HTTP 客户端。

单独抽出来是为了让 rules.py / load.py 共用同一套"每线程 keep-alive + TCP_NODELAY"
的连接实现，避免测量结果被测试端的 40ms 网络延迟污染。
"""

from __future__ import annotations

import http.client
import json
import socket
import sys
import threading
import urllib.parse

_TTY = sys.stdout.isatty()

# 这个测试工具是"多线程 + 短 I/O"模型：默认 5ms 的 GIL 切换间隔会让 32 个 worker
# 互相等 GIL，测出来的吞吐远低于队列真实能力。把切换间隔调小，减少内核/解释器调度噪声。
sys.setswitchinterval(0.0005)


def paint(text: str, code: str) -> str:
    return f"\033[{code}m{text}\033[0m" if _TTY else text


def green(text: str) -> str:
    return paint(text, "32")


def red(text: str) -> str:
    return paint(text, "31")


def dim(text: str) -> str:
    return paint(text, "90")


class Report:
    """收集断言结果，最后统一汇总。"""

    def __init__(self) -> None:
        self.passed = 0
        self.failed: list[str] = []

    def section(self, title: str) -> None:
        print(f"\n{dim('==')} {title}")

    def check(self, name: str, ok: bool, detail: str = "") -> bool:
        suffix = f"  {dim(detail)}" if detail else ""
        if ok:
            self.passed += 1
            print(f"  {green('PASS')} {name}{suffix}")
        else:
            self.failed.append(name)
            print(f"  {red('FAIL')} {name}{suffix}")
        return ok


class _Connection(http.client.HTTPConnection):
    """关掉 Nagle，避免请求头/请求体分包时被 delayed ACK 拖 40ms。"""

    def connect(self) -> None:
        super().connect()
        if self.sock is not None:
            self.sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)


class Client:
    def __init__(self, base_url: str) -> None:
        parsed = urllib.parse.urlsplit(base_url)
        self.host = parsed.hostname or "127.0.0.1"
        self.port = parsed.port or 80
        self._local = threading.local()

    def _conn(self) -> http.client.HTTPConnection:
        conn = getattr(self._local, "conn", None)
        if conn is None:
            conn = _Connection(self.host, self.port, timeout=30)
            self._local.conn = conn
        return conn

    def call(self, method: str, path: str, body=None, raw_body=None):
        """返回 (status, parsed_json|None)。连接断开时重试一次。"""
        payload = raw_body if raw_body is not None else (
            json.dumps(body).encode() if body is not None else None)
        headers = {"Content-Type": "application/json"} if payload is not None else {}
        for attempt in (0, 1):
            conn = self._conn()
            try:
                conn.request(method, path, body=payload, headers=headers)
                resp = conn.getresponse()
                data = resp.read()
                if not data:
                    return resp.status, None
                try:
                    return resp.status, json.loads(data)
                except json.JSONDecodeError:
                    return resp.status, data.decode("utf-8", "replace")
            except (http.client.HTTPException, OSError):
                try:
                    conn.close()
                except OSError:
                    pass
                self._local.conn = None
                if attempt == 1:
                    raise
        raise RuntimeError("unreachable")

    def text(self, path: str) -> tuple[int, str]:
        status, data = self.call("GET", path)
        return status, data if isinstance(data, str) else json.dumps(data)
