#!/usr/bin/env python
"""
上游接收端（模拟云端）—— 幂等去重的那一半。

它只做一件事：接收采集端上传的批量数据，按 (device_id, ts) 去重落库。
这是「不重」的第二道防线——第一道在采集端队列里。

为什么需要两道？
  第一道（队列幂等）挡住「采集端自己重试写重」；
  第二道（接收端幂等）挡住「网络超时后重发」——这种情况下采集端
  不知道对方收没收到，只能重发，接收端必须能认出来。

用标准库 http.server，零依赖。

用法：
    python modbus-slave/upstream.py            # 监听 127.0.0.1:8080
    python modbus-slave/upstream.py --port 8081

接口：
    POST /ingest   {"device_id": "...", "samples": [{"seq":1,"ts":"...","payload":{...}}]}
                   返回 {"accepted": 5, "duplicates": 0, "total": 5}
    GET  /stats    返回 {"received": 10, "unique": 10, "duplicates": 0, "devices": [...]}
    GET  /rows     返回已收到的全部去重记录
    POST /reset    清空（测试用）
"""

import argparse
import json
import sqlite3
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

DB_PATH = "modbus-slave/data/upstream.db"


class UpstreamStore:
    """幂等落库：同一 (device_id, ts) 只留一份。"""

    def __init__(self, db_path=DB_PATH):
        self.db_path = db_path
        self.lock = threading.Lock()
        self.conn = sqlite3.connect(db_path, check_same_thread=False, timeout=10)
        self.conn.row_factory = sqlite3.Row
        self.conn.execute("""
            CREATE TABLE IF NOT EXISTS received (
                id        INTEGER PRIMARY KEY AUTOINCREMENT,
                device_id TEXT NOT NULL,
                ts        TEXT NOT NULL,
                payload   TEXT NOT NULL,
                received_at TEXT NOT NULL,
                UNIQUE (device_id, ts)
            )
        """)
        self.conn.commit()
        self.received = 0
        self.duplicates = 0

    def ingest(self, device_id, samples):
        """写入一批采样，返回 (accepted, duplicates)。幂等。"""
        accepted = 0
        duplicates = 0
        with self.lock:
            for sample in samples:
                ts = sample.get("ts")
                payload = sample.get("payload")
                if not isinstance(ts, str) or payload is None:
                    continue
                text = payload if isinstance(payload, str) else json.dumps(payload, ensure_ascii=False, separators=(",", ":"))
                cursor = self.conn.execute(
                    "INSERT OR IGNORE INTO received (device_id, ts, payload, received_at) VALUES (?, ?, ?, datetime('now'))",
                    (device_id, ts, text),
                )
                if cursor.rowcount == 1:
                    accepted += 1
                else:
                    duplicates += 1
            self.conn.commit()
            self.received += accepted
            self.duplicates += duplicates
        return accepted, duplicates

    def stats(self):
        with self.lock:
            row = self.conn.execute("SELECT COUNT(*) AS n FROM received").fetchone()
            devices = self.conn.execute("SELECT DISTINCT device_id FROM received ORDER BY device_id").fetchall()
            return {
                "received": self.received,
                "unique": row["n"],
                "duplicates": self.duplicates,
                "devices": [r["device_id"] for r in devices],
            }

    def rows(self):
        with self.lock:
            rows = self.conn.execute(
                "SELECT device_id, ts, payload FROM received ORDER BY id"
            ).fetchall()
            return [dict(r) for r in rows]

    def reset(self):
        with self.lock:
            self.conn.execute("DELETE FROM received")
            self.conn.commit()
            self.received = 0
            self.duplicates = 0


def make_handler(store):
    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *args):
            pass  # 安静一点

        def _send(self, status, payload):
            body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
            self.send_response(status)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def do_POST(self):
            if self.path == "/ingest":
                length = int(self.headers.get("Content-Length", "0"))
                raw = self.rfile.read(length) if length else b"{}"
                try:
                    body = json.loads(raw.decode("utf-8"))
                except Exception:
                    return self._send(400, {"ok": False, "error": "invalid json"})
                device_id = body.get("device_id", "unknown")
                samples = body.get("samples", [])
                if not isinstance(samples, list):
                    return self._send(400, {"ok": False, "error": "samples must be a list"})
                accepted, duplicates = store.ingest(device_id, samples)
                return self._send(200, {"ok": True, "accepted": accepted, "duplicates": duplicates})
            if self.path == "/reset":
                store.reset()
                return self._send(200, {"ok": True})
            return self._send(404, {"ok": False, "error": "not found"})

        def do_GET(self):
            if self.path == "/stats":
                return self._send(200, {"ok": True, **store.stats()})
            if self.path == "/rows":
                return self._send(200, {"ok": True, "rows": store.rows()})
            if self.path == "/health":
                return self._send(200, {"ok": True})
            return self._send(404, {"ok": False, "error": "not found"})

    return Handler


def main():
    parser = argparse.ArgumentParser(description="上游接收端（幂等去重）")
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=8080)
    parser.add_argument("--db", default=DB_PATH)
    args = parser.parse_args()

    store = UpstreamStore(args.db)
    server = ThreadingHTTPServer((args.host, args.port), make_handler(store))
    print("上游接收端监听 http://%s:%d" % (args.host, args.port))
    print("  POST /ingest  接收批量数据（幂等去重）")
    print("  GET  /stats   查看统计")
    print("  GET  /rows    查看已收到的记录")
    print("按 Ctrl+C 停止")
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        print("\n已停止")
    finally:
        server.server_close()
        store.conn.close()


if __name__ == "__main__":
    main()
