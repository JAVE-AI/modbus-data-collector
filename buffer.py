#!/usr/bin/env python
"""
本地缓冲队列 —— 「断网不重不漏」的核心。

采集端读到数据后，先写进这个本地 SQLite 队列，再由上传端异步送到上游。
断网时数据留在队列里，恢复后自动补传；重复上传时由幂等键挡住。

三条设计（缺一不可）：

1. **单调序号 seq**：每条记录一个自增整数，只增不减。
   断网期间序号连续，恢复后能一眼看出「有没有漏」。
2. **采集端打时间戳**：ts 是数据离开设备那一刻的时间，不是入库时间。
   否则断网补传的数据会全部带上「恢复时刻」，时间线就乱了。
3. **幂等键 (device_id, ts)**：同一条数据重复写入只会留一份。
   这是「不重」的关键——网络超时后重发是常态。

存储位置：modbus-slave/data/buffer.db（SQLite，单文件，零依赖）
"""

import json
import sqlite3
from datetime import datetime, timezone

DEFAULT_DB = "modbus-slave/data/buffer.db"

SCHEMA = """
CREATE TABLE IF NOT EXISTS samples (
    seq       INTEGER PRIMARY KEY AUTOINCREMENT,
    device_id TEXT    NOT NULL,
    ts        TEXT    NOT NULL,
    payload   TEXT    NOT NULL,
    sent      INTEGER NOT NULL DEFAULT 0,
    created_at TEXT   NOT NULL,
    UNIQUE (device_id, ts)
);
CREATE INDEX IF NOT EXISTS idx_samples_pending ON samples (sent, seq);
"""


def now_iso():
    return datetime.now(timezone.utc).astimezone().isoformat(timespec="milliseconds")


class SampleBuffer:
    """一个极简的本地队列，只做三件事：入队、取待传、标记已传。"""

    def __init__(self, db_path=DEFAULT_DB):
        self.db_path = db_path
        self.conn = sqlite3.connect(db_path, timeout=10)
        self.conn.row_factory = sqlite3.Row
        self.conn.executescript(SCHEMA)
        self.conn.commit()

    def close(self):
        self.conn.close()

    # ---------------------------------------------------------------- 写

    def append(self, device_id, ts, payload):
        """
        入队一条采样。

        返回 (seq, inserted)：
          seq      —— 这条记录在队列里的单调序号
          inserted —— True 表示新写入；False 表示幂等键命中、已存在

        幂等：同一 (device_id, ts) 重复调用不会产生第二条。
        这是「不重」的第一道防线——采集端重试也不会写重。
        """
        text = payload if isinstance(payload, str) else json.dumps(payload, ensure_ascii=False, separators=(",", ":"))
        cursor = self.conn.execute(
            "INSERT OR IGNORE INTO samples (device_id, ts, payload, created_at) VALUES (?, ?, ?, ?)",
            (device_id, ts, text, now_iso()),
        )
        self.conn.commit()
        if cursor.rowcount == 1:
            return cursor.lastrowid, True
        row = self.conn.execute(
            "SELECT seq FROM samples WHERE device_id = ? AND ts = ?",
            (device_id, ts),
        ).fetchone()
        return (row["seq"] if row else None), False

    # ---------------------------------------------------------------- 读

    def pending(self, limit=200):
        """取待上传的记录，按 seq 升序（先入先出）。"""
        rows = self.conn.execute(
            "SELECT seq, device_id, ts, payload FROM samples WHERE sent = 0 ORDER BY seq LIMIT ?",
            (limit,),
        ).fetchall()
        return [dict(row) for row in rows]

    def all_rows(self, limit=100000):
        rows = self.conn.execute(
            "SELECT seq, device_id, ts, payload, sent FROM samples ORDER BY seq LIMIT ?",
            (limit,),
        ).fetchall()
        return [dict(row) for row in rows]

    # ---------------------------------------------------------------- 标记

    def mark_sent(self, seqs):
        """把一批 seq 标记为已上传。用参数化占位符，避免拼接。"""
        if not seqs:
            return 0
        placeholders = ",".join("?" for _ in seqs)
        cursor = self.conn.execute(
            f"UPDATE samples SET sent = 1 WHERE seq IN ({placeholders})",
            list(seqs),
        )
        self.conn.commit()
        return cursor.rowcount

    # ---------------------------------------------------------------- 统计

    def stats(self):
        row = self.conn.execute(
            "SELECT COUNT(*) AS total, "
            "SUM(CASE WHEN sent = 0 THEN 1 ELSE 0 END) AS pending, "
            "SUM(CASE WHEN sent = 1 THEN 1 ELSE 0 END) AS sent, "
            "MIN(seq) AS min_seq, MAX(seq) AS max_seq "
            "FROM samples"
        ).fetchone()
        total = row["total"] or 0
        pending = row["pending"] or 0
        sent = row["sent"] or 0
        return {
            "total": total,
            "pending": pending,
            "sent": sent,
            "min_seq": row["min_seq"],
            "max_seq": row["max_seq"],
        }

    def gaps(self):
        """
        找出序号断档——这是「有没有漏」的直接判据。

        正常情况下 seq 是连续的（1,2,3...）。如果中间缺号，
        说明有记录被删了，或者曾经有并发写入冲突。
        """
        rows = self.conn.execute("SELECT seq FROM samples ORDER BY seq").fetchall()
        seqs = [row["seq"] for row in rows]
        missing = []
        for left, right in zip(seqs, seqs[1:]):
            if right - left > 1:
                missing.extend(range(left + 1, right))
        return missing


def demo():
    import os
    import tempfile

    path = os.path.join(tempfile.gettempdir(), "buffer_demo.db")
    if os.path.exists(path):
        os.remove(path)
    buf = SampleBuffer(path)

    seq1, inserted1 = buf.append("meter-1", "2026-12-15T10:00:00.000+08:00", {"voltage": 220.1})
    seq2, inserted2 = buf.append("meter-1", "2026-12-15T10:00:01.000+08:00", {"voltage": 220.3})
    # 重复写入同一条（模拟采集端重试）
    seq3, inserted3 = buf.append("meter-1", "2026-12-15T10:00:00.000+08:00", {"voltage": 220.1})

    print("第一条 seq=%s inserted=%s" % (seq1, inserted1))
    print("第二条 seq=%s inserted=%s" % (seq2, inserted2))
    print("重复写第一条 -> seq=%s inserted=%s（幂等命中，没有产生新记录）" % (seq3, inserted3))
    print("统计:", buf.stats())
    print("序号断档:", buf.gaps())

    buf.close()
    os.remove(path)


if __name__ == "__main__":
    demo()
