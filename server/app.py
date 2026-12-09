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
- POST /tape?max_bytes=N
                    回灌录播带（RFC 1952 gzip，可含多个成员），逐条按序受理
- GET  /tape        导出录播带，可按 min_seq/max_seq 按受理序截取闭区间

服务内置一个"模拟字幕端"：它就是一个普通的 gzip HTTP 客户端，
通过回环 TCP 连上本服务的 /stream，统计收到的压缩正文字节数，
并记录每条字幕真正从 gzip 解码器里出来的时刻。

录播带以"每条受理字幕一个 gzip 成员"保存：回灌时逐成员解压校验，
导出时直接拼接所选记录的成员，无需重新解压无关历史。受理序号全局唯一。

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
import struct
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
DEFAULT_MAX_INFLATED = int(os.environ.get("MAX_INFLATED", str(64 * 1024 * 1024)))
TAPE_READ_CHUNK = 64 * 1024   # 一次从连接读入的压缩字节
DEFLATE_FEED_CHUNK = 1024    # 一次交给 zlib 的压缩字节；解压峰值约 1MB

log = logging.getLogger("subtitle-drill")


def iso(ts: float) -> str:
    """带毫秒的本地时间 ISO 串，用于 JSON 对照。"""
    return datetime.fromtimestamp(ts).astimezone().isoformat(timespec="milliseconds")


def clock(ts: float) -> str:
    """HH:MM:SS.mmm，用于文本对照表。"""
    d = datetime.fromtimestamp(ts)
    return d.strftime("%H:%M:%S.") + f"{d.microsecond // 1000:03d}"


# ---------------------------------------------------------------- 录播带格式

class TapeError(Exception):
    """整包拒收的原因：0 起成员号 + 该成员起始压缩偏移。"""

    def __init__(self, member: int, offset: int, reason: str, seq: int | None = None):
        super().__init__(reason)
        self.member = member
        self.offset = offset
        self.reason = reason
        self.seq = seq


class DuplicateSeq(Exception):
    def __init__(self, seq: int):
        super().__init__(f"seq {seq} already accepted")
        self.seq = seq


def encode_record(seq: int, text: str) -> tuple[bytes, int]:
    """把一条字幕编码成一个独立的 gzip 成员（gzip(NDJSON 行))。
    返回 (成员压缩字节, 该成员的实际解压字节数)。"""
    line = (json.dumps({"seq": seq, "text": text}, ensure_ascii=False) + "\n").encode("utf-8")
    co = zlib.compressobj(6, zlib.DEFLATED, 31)
    member = co.compress(line) + co.flush(zlib.Z_FINISH)
    return member, len(line)


class TapeSource:
    """按需从 HTTP 请求体读压缩字节，内存中最多保留一个读块。
    绝对偏移 = 已经消费的压缩字节数（供错误报告使用）。"""

    def __init__(self, rfile, limit: int | None):
        self.rfile = rfile
        self.limit = limit
        self.buf = bytearray()
        self.base = 0          # buf[0] 的绝对偏移
        self.read_total = 0
        self.done = False

    def tell(self) -> int:
        return self.base

    def _more(self) -> bool:
        if self.done:
            return False
        n = TAPE_READ_CHUNK
        if self.limit is not None:
            left = self.limit - self.read_total
            if left <= 0:
                self.done = True
                return False
            n = min(n, left)
        data = self.rfile.read(n)
        if not data:
            self.done = True
            return False
        self.read_total += len(data)
        self.buf += data
        return True

    def available(self) -> bool:
        if self.buf:
            return True
        return self._more()

    def peek(self, n: int) -> bytes:
        while len(self.buf) < n and self._more():
            pass
        return bytes(self.buf[:n])

    def read(self, n: int) -> bytes:
        while len(self.buf) < n and self._more():
            pass
        take = min(n, len(self.buf))
        out = bytes(self.buf[:take])
        del self.buf[:take]
        self.base += take
        return out

    def unread(self, data: bytes) -> None:
        if not data:
            return
        self.buf[:0] = data
        self.base -= len(data)

    def drain(self, cap: int = 32 * 1024 * 1024) -> None:
        """丢弃尚未消费的请求体（最多 cap 字节），避免服务端带未读数据
        关闭连接时触发 RST 而丢掉已写出的错误响应。"""
        total = 0
        self.buf.clear()
        while total < cap:
            if self.limit is not None:
                if self.read_total >= self.limit:
                    return
            chunk = self.rfile.read(min(TAPE_READ_CHUNK, cap - total))
            if not chunk:
                return
            self.read_total += len(chunk)
            total += len(chunk)

    def read_exact(self, n: int, member: int, start: int, what: str) -> bytes:
        data = self.read(n)
        if len(data) < n:
            raise TapeError(member, start, f"truncated {what}")
        return data


def _read_cstring(src: TapeSource, member: int, start: int, what: str) -> bytes:
    out = bytearray()
    while True:
        b = src.read(1)
        if not b:
            raise TapeError(member, start, f"truncated {what}")
        out += b
        if b == b"\x00":
            return bytes(out)
        if len(out) > 1 << 20:
            raise TapeError(member, start, f"{what} too long")


def _parse_ndjson(payload: bytes, member: int, start: int) -> list[tuple[int, str]]:
    try:
        text = payload.decode("utf-8")
    except UnicodeDecodeError:
        raise TapeError(member, start, "bad JSON: payload is not UTF-8")
    rows: list[tuple[int, str]] = []
    for raw in text.split("\n"):
        line = raw.strip()
        if not line:
            continue  # NDJSON 允许空行/末尾换行
        try:
            item = json.loads(line)
        except Exception:
            raise TapeError(member, start, "bad JSON")
        if not isinstance(item, dict):
            raise TapeError(member, start, "bad JSON: record must be an object")
        seq, body = item.get("seq"), item.get("text")
        if not isinstance(seq, int) or isinstance(seq, bool):
            raise TapeError(member, start, "bad JSON: seq must be an integer")
        if not isinstance(body, str):
            raise TapeError(member, start, "bad JSON: text must be a string")
        rows.append((seq, body))
    if not rows:
        raise TapeError(member, start, "empty package (member has no subtitles)")
    return rows


def _parse_tape_member(src: TapeSource, member: int, start: int,
                       max_inflated: int) -> tuple[list[tuple[int, str]], int]:
    """解析并校验一个 gzip 成员（含 FEXTRA/FNAME/FCOMMENT/FHCRC 可选头），
    返回 (该成员的字幕记录, 该成员解压字节数)。
    任何格式问题都以 TapeError 抛整包拒收。"""
    first = src.read_exact(10, member, start, "member header")
    if first[:2] != b"\x1f\x8b":
        raise TapeError(member, start, "bad gzip magic")
    cm = first[2]
    if cm != 8:
        raise TapeError(member, start, f"unsupported compression method {cm} (not deflate)")
    flags = first[3]
    if flags & 0xE0:
        raise TapeError(member, start, "reserved gzip flag bits set")
    header = bytearray(first)
    if flags & 0x04:  # FEXTRA
        xlen_raw = src.read_exact(2, member, start, "FEXTRA length")
        header += xlen_raw
        xlen = struct.unpack("<H", xlen_raw)[0]
        header += src.read_exact(xlen, member, start, "FEXTRA data")
    if flags & 0x08:  # FNAME
        header += _read_cstring(src, member, start, "FNAME")
    if flags & 0x10:  # FCOMMENT
        header += _read_cstring(src, member, start, "FCOMMENT")
    if flags & 0x02:  # FHCRC
        stored = src.read_exact(2, member, start, "FHCRC")
        if struct.unpack("<H", stored)[0] != (zlib.crc32(bytes(header)) & 0xFFFF):
            raise TapeError(member, start, "header CRC mismatch")

    # 流式解压该成员的 deflate 数据，超出预算立即拒绝。
    dec = zlib.decompressobj(-15)
    payload = bytearray()
    member_out = 0
    while not dec.eof:
        chunk = src.read(DEFLATE_FEED_CHUNK)
        if not chunk:
            raise TapeError(member, start, "truncated deflate stream")
        try:
            out = dec.decompress(chunk)
        except zlib.error:
            raise TapeError(member, start, "corrupt deflate stream")
        if dec.unused_data:
            src.unread(dec.unused_data)
        member_out += len(out)
        if member_out > max_inflated:
            raise TapeError(member, start, f"inflated size exceeds max_bytes={max_inflated}")
        payload += out
    if member_out == 0:
        raise TapeError(member, start, "empty package (member has no data)")

    trailer = src.read_exact(8, member, start, "member trailer")
    crc, isize = struct.unpack("<II", trailer)
    if crc != (zlib.crc32(bytes(payload)) & 0xFFFFFFFF):
        raise TapeError(member, start, "member CRC mismatch")
    if isize != (member_out & 0xFFFFFFFF):
        raise TapeError(member, start, "member length mismatch (ISIZE)")
    return _parse_ndjson(bytes(payload), member, start), member_out


def parse_tape(src: TapeSource, max_inflated: int, seq_known) -> tuple[list[tuple[int, str]], int]:
    """整包解析：全部成员与 JSON 校验通过才返回记录；否则 TapeError。
    max_inflated 是整包（全部成员求和）的解压预算，防止分段绕开上限。
    seq_known(seq) 用于与已受理序号比对；逐条查询，不复制整份历史。
    返回 (记录列表, 包内实际解压字节数)。"""
    records: list[tuple[int, str]] = []
    seen: set[int] = set()
    member = 0
    total_inflated = 0
    while True:
        if not src.available():
            break
        start = src.tell()
        magic = src.peek(2)
        if len(magic) < 2:
            raise TapeError(member, start, "truncated member header")
        if magic != b"\x1f\x8b":
            if member == 0:
                raise TapeError(member, start, "bad gzip magic")
            raise TapeError(member, start, "unexpected bytes after tape members")
        rows, member_out = _parse_tape_member(src, member, start, max_inflated - total_inflated)
        total_inflated += member_out
        for seq, text in rows:
            if seq in seen:
                raise TapeError(member, start, "duplicate seq inside tape", seq=seq)
            if seq_known(seq):
                raise TapeError(member, start, "seq conflicts with an accepted subtitle", seq=seq)
            seen.add(seq)
            records.append((seq, text))
        member += 1
    if not records:
        raise TapeError(0, 0, "empty package")
    return records, total_inflated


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
    完成并入队，因此每条连接看到的消息顺序与全局发生顺序一致。
    受理序号全局唯一；录播带成员也在这里保存，导出时直接拼接。"""

    def __init__(self):
        self._lock = threading.Lock()
        self._conns: set[StreamConnection] = set()
        self.low_latency = False
        self.accept_list: list[dict] = []
        self.seen_seqs: set[int] = set()
        # 受理序 -> (compressed gzip member, inflated bytes)；append 即受理序
        self.tape_chunks: list[tuple[bytes, int]] = []
        self.tape_inflated = 0   # 已受理内容的总解压量（导出统计用）
        self.seq_conflicts = 0

    def submit(self, seq: int, text: str) -> dict:
        """受理一条字幕；序号重复则抛 DuplicateSeq，整条不入账。"""
        member, inflated = encode_record(seq, text)
        rec = {"seq": seq, "text": text, "accept_epoch": time.time()}
        with self._lock:
            if seq in self.seen_seqs:
                self.seq_conflicts += 1
                raise DuplicateSeq(seq)
            self.seen_seqs.add(seq)
            self.accept_list.append(rec)
            self.tape_chunks.append((member, inflated))
            self.tape_inflated += inflated
            for c in self._conns:
                c.enqueue(("sub", rec))
        log.info("accepted subtitle seq=%s", seq)
        return rec

    def submit_batch(self, rows: list[tuple[int, str]]) -> None:
        """回灌：整包已在锁外校验通过，这里原子地受理全部记录并按序下发。
        锁内再确认一次序号唯一，防止并发回灌/单条提交撞号。
        成员编码放在锁外，避免在锁内做压缩。"""
        members = [encode_record(seq, text) for seq, text in rows]
        ts = time.time()
        with self._lock:
            for seq, _ in rows:
                if seq in self.seen_seqs:
                    raise DuplicateSeq(seq)
            for (seq, text), (member, inflated) in zip(rows, members):
                self.seen_seqs.add(seq)
                rec = {"seq": seq, "text": text, "accept_epoch": ts}
                self.accept_list.append(rec)
                self.tape_chunks.append((member, inflated))
                self.tape_inflated += inflated
                for c in self._conns:
                    c.enqueue(("sub", rec))
        log.info("tape accepted: %d subtitles", len(rows))

    def has_seq(self, seq: int) -> bool:
        with self._lock:
            return seq in self.seen_seqs

    def tape_slice(self, min_seq: int | None, max_seq: int | None) -> tuple[list[bytes], int]:
        """按受理序导出闭区间内的成员。只做整数比较与直接拼接：
        只为被选中的分段付内存，不触碰无关历史（不复制、不重压、不重解压）。
        返回 (成员列表, 解压字节数)。"""
        with self._lock:
            members: list[bytes] = []
            inflated = 0
            for rec, (member, n) in zip(self.accept_list, self.tape_chunks):
                seq = rec["seq"]
                if min_seq is not None and seq < min_seq:
                    continue
                if max_seq is not None and seq > max_seq:
                    continue
                members.append(member)
                inflated += n
            return members, inflated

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
    # 受理序号全局唯一，按 seq 精确配对即可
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
        "tape": {
            "subtitles": len(accepts),
            "inflated_bytes": broadcaster.tape_inflated,
            "seq_conflicts": broadcaster.seq_conflicts,
        },
        "subtitles": rows,
    }


def render_text(stats: dict) -> str:
    m, t = stats["mode"], stats["terminal"]
    out = [
        "mode: low_latency=%s batch_size=%d    terminal: connected=%s compressed_bytes=%d decoded=%d"
        % (str(m["low_latency"]).lower(), m["batch_size"],
           str(t["connected"]).lower(), t["compressed_bytes"], t["decoded_count"]),
        "tape: subtitles=%d inflated_bytes=%d seq_conflicts=%d"
        % (stats["tape"]["subtitles"], stats["tape"]["inflated_bytes"],
           stats["tape"]["seq_conflicts"]),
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

    def _send_tape_error(self, err: TapeError) -> None:
        obj = {
            "ok": False,
            "error": err.reason,
            "member": err.member,
            "offset": err.offset,
        }
        if err.seq is not None:
            obj["seq"] = err.seq
        return self._send_json(400, obj)

    def _read_int_q(self, query, name):
        values = query.get(name)
        if not values:
            return None
        try:
            return int(values[0])
        except (TypeError, ValueError):
            return False  # 调用方据此报 400

    def _request_length(self) -> int | None:
        raw = self.headers.get("Content-Length")
        if raw is None:
            return None
        try:
            return int(raw)
        except ValueError:
            return -1

    # -- 路由 --

    def do_GET(self):
        path = urlsplit(self.path).path
        query = parse_qs(urlsplit(self.path).query)
        if path == "/stream":
            return self._stream()
        if path == "/tape":
            return self._export_tape(query)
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
        query = parse_qs(urlsplit(self.path).query)
        if path == "/subtitles":
            return self._post_subtitle()
        if path == "/mode":
            return self._post_mode()
        if path == "/tape":
            return self._import_tape(query)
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
        try:
            rec = broadcaster.submit(seq, text)
        except DuplicateSeq:
            return self._send_json(409, {"ok": False, "error": "seq already accepted", "seq": seq})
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

    def _import_tape(self, query):
        limit = self._request_length()
        if limit is not None and limit < 0:
            return self._send_json(400, {"ok": False, "error": "invalid Content-Length"})
        max_bytes = self._read_int_q(query, "max_bytes")
        if max_bytes is False or (max_bytes is not None and max_bytes <= 0):
            TapeSource(self.rfile, limit).drain()
            return self._send_json(400, {"ok": False, "error": "max_bytes must be a positive integer"})
        src = TapeSource(self.rfile, limit)
        budget = DEFAULT_MAX_INFLATED if max_bytes is None else max_bytes
        try:
            # 先在锁外把整包读完并解压校验；只有全部合法才受理。
            records, inflated = parse_tape(src, budget, broadcaster.has_seq)
        except TapeError as err:
            src.drain()
            return self._send_tape_error(err)
        except Exception:
            src.drain()
            raise
        try:
            broadcaster.submit_batch(records)
        except DuplicateSeq as dup:
            # 校验后被并发提交抢先占用同一序号：同样整包拒收。
            err = TapeError(0, 0, "seq conflicts with an accepted subtitle", seq=dup.seq)
            return self._send_tape_error(err)
        src.drain()
        return self._send_json(202, {
            "ok": True,
            "accepted": len(records),
            "inflated_bytes": inflated,
            "seqs": [seq for seq, _ in records],
        })

    def _export_tape(self, query):
        min_seq = self._read_int_q(query, "min_seq")
        max_seq = self._read_int_q(query, "max_seq")
        if min_seq is False:
            return self._send_json(400, {"ok": False, "error": "min_seq must be an integer"})
        if max_seq is False:
            return self._send_json(400, {"ok": False, "error": "max_seq must be an integer"})
        members, inflated = broadcaster.tape_slice(min_seq, max_seq)
        # 逐成员流式写出：不把整段录播带的压缩字节一次性放进内存。
        self.send_response(200)
        self.send_header("Content-Type", "application/gzip")
        self.send_header("X-Inflated", str(inflated))
        self.send_header("X-Tape-Subtitles", str(len(members)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        for member in members:
            try:
                self.wfile.write(member)
            except (BrokenPipeError, ConnectionResetError, OSError):
                return
        try:
            self.wfile.flush()
        except (BrokenPipeError, ConnectionResetError, OSError):
            return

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
POST /tape?max_bytes=N                          回灌 gzip 录播带（整包校验，合法才受理）
GET  /tape?min_seq=&max_seq=                    导出录播带（受理序闭区间，X-Inflated 报解压字节）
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
