#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
会场字幕本地演练 API

模拟"速记员供稿 -> 字幕服务 -> 终端"链路：

- POST /subtitles   接收带序号的字幕 {"seq": 1, "text": "..."}
- GET  /stream      gzip 压缩的 HTTP 长连接，正文为 NDJSON（每条字幕一行）
- POST /mode        在线切换 {"low_latency": true|false}
                      true  = 低延迟：每条字幕立即压缩并冲刷（Z_SYNC_FLUSH）
                      false = 成批：攒满 BATCH_SIZE 条才压缩发出
- GET  /stats       按序号对照"服务受理时刻 / 模拟终端解出时刻"，
                    以及终端实际收到的压缩正文字节数

服务内置一个"模拟字幕端"：它就是一个普通的 gzip HTTP 客户端，
通过回环 TCP 连上本服务的 /stream，统计收到的压缩正文字节数，
并记录每条字幕真正从 gzip 解码器里出来的时刻。

设计要点：
- 每条长连接独占一个 gzip 压缩上下文，切换模式不重建流，原连接始终可解码；
- 字幕与模式切换都作为消息进入每条连接的发送队列，严格按发生顺序生效，
  因此每条字幕按提交顺序恰好出现一次；
- 成批模式在应用层攒批（不满批一个字节都不下发），暂停供稿时终端读不到积压；
  切到低延迟的瞬间先把积压冲刷出去，之后单条即时可达。
"""

from __future__ import annotations

import json
import logging
import os
import queue
import threading
import time
import zlib
from collections import defaultdict, deque
from datetime import datetime
from http.client import HTTPConnection
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlsplit, parse_qs

PORT = int(os.environ.get("PORT", "8080"))
BATCH_SIZE = int(os.environ.get("BATCH_SIZE", "4"))
TERMINAL_HOST = os.environ.get("TERMINAL_HOST", "127.0.0.1")

log = logging.getLogger("subtitle-drill")


def iso(ts: float) -> str:
    """带毫秒的本地时间 ISO 串，用于 JSON 对照。"""
    return datetime.fromtimestamp(ts).astimezone().isoformat(timespec="milliseconds")


def clock(ts: float) -> str:
    """HH:MM:SS.mmm，用于文本对照表。"""
    d = datetime.fromtimestamp(ts)
    return d.strftime("%H:%M:%S.") + f"{d.microsecond // 1000:03d}"


# ---------------------------------------------------------------- 长连接推送

class StreamConnection:
    """一条 gzip 长连接。字幕与模式切换都进队列，由本连接的处理线程
    按顺序消费，保证"每条字幕按提交顺序只出现一次"。"""

    def __init__(self, handler: "Handler", low_latency: bool):
        self.handler = handler
        self.q: "queue.Queue[tuple[str, object]]" = queue.Queue()
        self.low_latency = low_latency
        self.pending: list[dict] = []  # 成批模式下已受理但未下发的字幕

    def enqueue(self, msg) -> None:
        self.q.put(msg)

    def _emit(self, compressor, records: list[dict]) -> None:
        payload = "".join(
            json.dumps({"seq": r["seq"], "text": r["text"]}, ensure_ascii=False) + "\n"
            for r in records
        ).encode("utf-8")
        # Z_SYNC_FLUSH：把压缩器内部缓冲全部推上链路，对端可立即解出，
        # 且不结束 gzip 流，后续字幕仍在同一个流里。
        chunk = compressor.compress(payload) + compressor.flush(zlib.Z_SYNC_FLUSH)
        self.handler.wfile.write(chunk)
        self.handler.wfile.flush()

    def serve(self) -> None:
        co = zlib.compressobj(6, zlib.DEFLATED, 31)  # 31 = gzip 封装
        head = co.compress(b"") + co.flush(zlib.Z_SYNC_FLUSH)  # 先给 gzip 头
        if head:
            self.handler.wfile.write(head)
            self.handler.wfile.flush()
        while True:
            kind, payload = self.q.get()
            if kind == "close":
                return
            if kind == "mode":
                self.low_latency = bool(payload)
                if self.low_latency and self.pending:
                    # 切入低延迟：先把积压冲刷出去，终端无需新供稿即可读到
                    self._emit(co, self.pending)
                    self.pending = []
            elif kind == "sub":
                if self.low_latency:
                    self._emit(co, [payload])
                else:
                    self.pending.append(payload)
                    if len(self.pending) >= BATCH_SIZE:
                        self._emit(co, self.pending)
                        self.pending = []


class Broadcaster:
    """受理字幕、维护连接集合、在线切换模式。全部操作在同一把锁内
    完成并入队，因此每条连接看到的消息顺序与全局发生顺序一致。"""

    def __init__(self):
        self._lock = threading.Lock()
        self._conns: set[StreamConnection] = set()
        self.low_latency = False
        self.accept_list: list[dict] = []

    def submit(self, seq: int, text: str) -> dict:
        rec = {"seq": seq, "text": text, "accept_epoch": time.time()}
        with self._lock:
            self.accept_list.append(rec)
            for c in self._conns:
                c.enqueue(("sub", rec))
        log.info("accepted subtitle seq=%s", seq)
        return rec

    def set_low_latency(self, on: bool) -> bool:
        with self._lock:
            changed = self.low_latency != on
            self.low_latency = on
            for c in self._conns:
                c.enqueue(("mode", on))
        if changed:
            log.info("mode switched: low_latency=%s", on)
        return changed

    def connect(self, handler: "Handler") -> StreamConnection:
        with self._lock:
            conn = StreamConnection(handler, self.low_latency)
            self._conns.add(conn)
        log.info("stream client connected (%d total)", len(self._conns))
        return conn

    def disconnect(self, conn: StreamConnection) -> None:
        with self._lock:
            self._conns.discard(conn)
        log.info("stream client disconnected")

    def snapshot_accepts(self) -> tuple[list[dict], bool]:
        with self._lock:
            return list(self.accept_list), self.low_latency


# ---------------------------------------------------------------- 模拟字幕端

class SimulatedTerminal(threading.Thread):
    """一个真实的 gzip HTTP 客户端（回环 TCP 连本服务 /stream）。
    统计收到的压缩正文字节数，记录每条字幕解出的时刻。"""

    def __init__(self, port: int):
        super().__init__(daemon=True, name="simulated-terminal")
        self.port = port
        self._lock = threading.Lock()
        self.compressed_bytes = 0
        self.connected = False
        self.sessions = 0
        self.decode_list: list[dict] = []

    def snapshot(self) -> tuple[dict, list[dict]]:
        with self._lock:
            info = {
                "connected": self.connected,
                "compressed_bytes": self.compressed_bytes,
                "decoded_count": len(self.decode_list),
                "sessions": self.sessions,
            }
            return info, list(self.decode_list)

    def run(self) -> None:
        while True:
            try:
                self._session()
            except Exception as exc:  # 连接断开则重连（演练期间一般不发生）
                log.warning("terminal session ended: %s", exc)
            with self._lock:
                self.connected = False
            time.sleep(0.3)

    def _session(self) -> None:
        conn = HTTPConnection(TERMINAL_HOST, self.port, timeout=None)
        conn.request("GET", "/stream", headers={"Accept-Encoding": "gzip"})
        resp = conn.getresponse()
        if resp.status != 200:
            raise RuntimeError(f"stream rejected: HTTP {resp.status}")
        with self._lock:
            self.connected = True
            self.sessions += 1
        log.info("terminal connected to /stream")
        dec = zlib.decompressobj(31)
        buf = b""
        while True:
            chunk = resp.read1(65536)  # 一次系统调用，有数据即返回
            if not chunk:
                raise RuntimeError("stream closed by server")
            with self._lock:
                self.compressed_bytes += len(chunk)  # 线上原始字节 = 压缩正文
            buf += dec.decompress(chunk)
            while b"\n" in buf:
                line, buf = buf.split(b"\n", 1)
                if not line.strip():
                    continue
                item = json.loads(line.decode("utf-8"))
                rec = {
                    "seq": item["seq"],
                    "text": item["text"],
                    "decode_epoch": time.time(),
                }
                with self._lock:
                    self.decode_list.append(rec)


# ---------------------------------------------------------------- 统计对照

def build_stats() -> dict:
    term, decodes = terminal.snapshot()
    accepts, low = broadcaster.snapshot_accepts()
    # 同序号可能重复提交：按各自队列顺序一一配对（先进先出）
    by_seq: dict[int, deque] = defaultdict(deque)
    for d in decodes:
        by_seq[d["seq"]].append(d)
    rows = []
    for a in accepts:
        dq = by_seq.get(a["seq"])
        d = dq.popleft() if dq else None
        rows.append({
            "seq": a["seq"],
            "text": a["text"],
            "accepted_at": iso(a["accept_epoch"]),
            "decoded_at": iso(d["decode_epoch"]) if d else None,
            "lag_ms": round((d["decode_epoch"] - a["accept_epoch"]) * 1000, 1) if d else None,
            "decoded": d is not None,
            "accept_epoch": round(a["accept_epoch"], 3),
            "decode_epoch": round(d["decode_epoch"], 3) if d else None,
        })
    return {
        "generated_at": iso(time.time()),
        "mode": {"low_latency": low, "batch_size": BATCH_SIZE},
        "terminal": term,
        "subtitles": rows,
    }


def render_text(stats: dict) -> str:
    m, t = stats["mode"], stats["terminal"]
    out = [
        "mode: low_latency=%s batch_size=%d    terminal: connected=%s compressed_bytes=%d decoded=%d"
        % (str(m["low_latency"]).lower(), m["batch_size"],
           str(t["connected"]).lower(), t["compressed_bytes"], t["decoded_count"]),
        "%4s  %-12s  %-12s  %8s  %s" % ("seq", "accepted_at", "decoded_at", "lag_ms", "text"),
    ]
    for r in stats["subtitles"]:
        acc = clock(r["accept_epoch"])
        dec = clock(r["decode_epoch"]) if r["decode_epoch"] else "-"
        lag = f"{r['lag_ms']:.1f}" if r["lag_ms"] is not None else "-"
        out.append("%4d  %-12s  %-12s  %8s  %s" % (r["seq"], acc, dec, lag, r["text"]))
    return "\n".join(out) + "\n"


# ---------------------------------------------------------------- HTTP 接口

class Handler(BaseHTTPRequestHandler):
    server_version = "SubtitleDrill/1.0"
    # 保持默认 HTTP/1.0：长连接正文以连接关闭为界，没有分块帧，
    # 响应头之后的每个字节都是 gzip 压缩正文，便于终端精确计数。

    def log_message(self, fmt, *args):  # 静默默认访问日志
        pass

    # -- 工具 --

    def _send_json(self, code: int, obj) -> None:
        body = json.dumps(obj, ensure_ascii=False, indent=2).encode("utf-8")
        self.send_response(code)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def _send_text(self, code: int, text: str) -> None:
        body = text.encode("utf-8")
        self.send_response(code)
        self.send_header("Content-Type", "text/plain; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def _read_json(self) -> dict:
        length = int(self.headers.get("Content-Length") or 0)
        raw = self.rfile.read(length) if length else b""
        obj = json.loads(raw.decode("utf-8"))
        if not isinstance(obj, dict):
            raise ValueError("JSON body must be an object")
        return obj

    # -- 路由 --

    def do_GET(self):
        path = urlsplit(self.path).path
        query = parse_qs(urlsplit(self.path).query)
        if path == "/stream":
            return self._stream()
        if path == "/healthz":
            return self._send_json(200, {"ok": True})
        if path == "/mode":
            _, low = broadcaster.snapshot_accepts()
            return self._send_json(200, {"low_latency": low, "batch_size": BATCH_SIZE})
        if path == "/stats":
            stats = build_stats()
            if query.get("format", [""])[0] == "text":
                return self._send_text(200, render_text(stats))
            return self._send_json(200, stats)
        if path == "/":
            return self._send_text(200, INDEX)
        return self._send_json(404, {"ok": False, "error": "not found"})

    def do_POST(self):
        path = urlsplit(self.path).path
        if path == "/subtitles":
            return self._post_subtitle()
        if path == "/mode":
            return self._post_mode()
        return self._send_json(404, {"ok": False, "error": "not found"})

    # -- 处理 --

    def _post_subtitle(self):
        try:
            body = self._read_json()
        except Exception:
            return self._send_json(400, {"ok": False, "error": "invalid JSON body"})
        seq, text = body.get("seq"), body.get("text")
        if not isinstance(seq, int) or isinstance(seq, bool):
            return self._send_json(400, {"ok": False, "error": "seq must be an integer"})
        if not isinstance(text, str):
            return self._send_json(400, {"ok": False, "error": "text must be a string"})
        rec = broadcaster.submit(seq, text)
        return self._send_json(202, {
            "ok": True, "seq": seq, "accepted_at": iso(rec["accept_epoch"]),
        })

    def _post_mode(self):
        try:
            body = self._read_json()
        except Exception:
            return self._send_json(400, {"ok": False, "error": "invalid JSON body"})
        on = body.get("low_latency")
        if not isinstance(on, bool):
            return self._send_json(400, {"ok": False, "error": "low_latency must be a boolean"})
        changed = broadcaster.set_low_latency(on)
        return self._send_json(200, {"ok": True, "low_latency": on, "changed": changed})

    def _stream(self):
        self.send_response(200)
        self.send_header("Content-Type", "application/x-ndjson")
        self.send_header("Content-Encoding", "gzip")
        self.send_header("Cache-Control", "no-cache")
        self.send_header("X-Accel-Buffering", "no")
        self.end_headers()
        conn = broadcaster.connect(self)
        try:
            conn.serve()  # 阻塞在此，直到对端断开
        except (BrokenPipeError, ConnectionResetError, OSError):
            pass
        finally:
            broadcaster.disconnect(conn)


INDEX = """会场字幕本地演练 API

POST /subtitles   {"seq": 1, "text": "..."}   受理一条带序号字幕
POST /mode        {"low_latency": true|false} 在线切换低延迟/成批
GET  /mode                                      当前模式
GET  /stream                                    gzip 长连接（NDJSON）
GET  /stats                                     受理/解出时刻对照 + 压缩字节数
GET  /stats?format=text                         文本对照表
GET  /healthz
"""


def main() -> None:
    global broadcaster, terminal
    logging.basicConfig(level=logging.INFO,
                        format="%(asctime)s %(levelname)s %(message)s")
    broadcaster = Broadcaster()
    server = ThreadingHTTPServer(("0.0.0.0", PORT), Handler)
    terminal = SimulatedTerminal(PORT)
    terminal.start()
    log.info("listening on :%d (batch_size=%d, low_latency=false)", PORT, BATCH_SIZE)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass


if __name__ == "__main__":
    main()
