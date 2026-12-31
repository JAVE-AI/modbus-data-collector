#!/usr/bin/env python
"""
断网演练 —— 自动验证「不重不漏」。

模拟三种真实故障：

  场景 1  正常采集上传
  场景 2  上游挂掉（断网）→ 采集继续，数据留在队列
  场景 3  上游恢复 → 自动补传，一条不丢
  场景 4  重复发送同一批（网络超时后重发）→ 上游幂等去重，不产生重复

运行：
    python modbus-slave/test_offline.py

不需要先启动任何服务：脚本自己起从站和上游。
"""

import json
import os
import shutil
import sqlite3
import subprocess
import sys
import tempfile
import time
import urllib.request

sys.path.insert(0, "modbus-slave")

from buffer import SampleBuffer

PY = sys.executable
ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
SLAVE = os.path.join(ROOT, "modbus-slave", "slave.py")
UPSTREAM = os.path.join(ROOT, "modbus-slave", "upstream.py")
COLLECTOR = os.path.join(ROOT, "modbus-slave", "collector.py")
UPLOADER = os.path.join(ROOT, "modbus-slave", "uploader.py")

failures = []


def check(name, condition, detail=""):
    if condition:
        print("  ok   %s %s" % (name, detail))
    else:
        failures.append(name + (" - " + detail if detail else ""))
        print("  FAIL %s %s" % (name, detail))


def wait_port(port, timeout=10.0):
    """等端口起来。"""
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            with urllib.request.urlopen("http://127.0.0.1:%d/health" % port, timeout=1) as r:
                if r.status == 200:
                    return True
        except Exception:
            time.sleep(0.3)
    return False


def http_json(url, timeout=3.0):
    with urllib.request.urlopen(url, timeout=timeout) as r:
        return json.loads(r.read().decode("utf-8"))


def main():
    work = tempfile.mkdtemp(prefix="modbus-offline-")
    db_buffer = os.path.join(work, "buffer.db")
    db_upstream = os.path.join(work, "upstream.db")
    slave_port = 15020
    upstream_port = 18080

    procs = []

    def start(cmd):
        p = subprocess.Popen(
            [PY] + cmd,
            cwd=ROOT,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )
        procs.append(p)
        return p

    def stop(p):
        if p.poll() is None:
            p.terminate()
            try:
                p.wait(timeout=5)
            except Exception:
                p.kill()

    try:
        # ---- 起从站和上游 ----
        slave = start([SLAVE, "--port", str(slave_port), "--quiet"])
        upstream = start([UPSTREAM, "--port", str(upstream_port), "--db", db_upstream])
        time.sleep(1.5)

        ok_slave = False
        for _ in range(20):
            try:
                import socket
                s = socket.create_connection(("127.0.0.1", slave_port), timeout=1)
                s.close()
                ok_slave = True
                break
            except Exception:
                time.sleep(0.3)
        check("从站已启动", ok_slave)
        check("上游已启动", wait_port(upstream_port))

        # ---- 场景 1：正常采集 5 条，上传 ----
        print("\n场景 1：正常采集上传")
        subprocess.run(
            [PY, COLLECTOR, "--port", str(slave_port), "--count", "5",
             "--interval", "0.3", "--db", db_buffer, "--quiet"],
            cwd=ROOT, check=True,
        )
        buf = SampleBuffer(db_buffer)
        st = buf.stats()
        check("队列里有 5 条", st["total"] == 5, str(st))
        buf.close()

        subprocess.run(
            [PY, UPLOADER, "--upstream", "http://127.0.0.1:%d" % upstream_port,
             "--db", db_buffer],
            cwd=ROOT, check=True,
        )
        stats = http_json("http://127.0.0.1:%d/stats" % upstream_port)
        check("上游收到 5 条", stats["unique"] == 5, str(stats))

        # ---- 场景 2：上游挂掉，采集继续 ----
        print("\n场景 2：上游挂掉（断网），采集继续")
        stop(upstream)
        time.sleep(0.5)
        subprocess.run(
            [PY, COLLECTOR, "--port", str(slave_port), "--count", "5",
             "--interval", "0.3", "--db", db_buffer, "--quiet"],
            cwd=ROOT, check=True,
        )
        buf = SampleBuffer(db_buffer)
        st = buf.stats()
        check("断网时队列累计 10 条", st["total"] == 10, str(st))
        check("其中 5 条待传", st["pending"] == 5, str(st))

        # 尝试上传，应该失败且不丢数据
        result = subprocess.run(
            [PY, UPLOADER, "--upstream", "http://127.0.0.1:%d" % upstream_port,
             "--db", db_buffer],
            cwd=ROOT, capture_output=True, text=True, encoding="utf-8", errors="replace",
        )
        check("上传失败不报错退出", result.returncode == 0, str(result.returncode))
        buf = SampleBuffer(db_buffer)
        st = buf.stats()
        check("失败后 5 条仍待传", st["pending"] == 5, str(st))
        buf.close()

        # ---- 场景 3：上游恢复，补传 ----
        print("\n场景 3：上游恢复，自动补传")
        upstream = start([UPSTREAM, "--port", str(upstream_port), "--db", db_upstream])
        check("上游已恢复", wait_port(upstream_port))
        subprocess.run(
            [PY, UPLOADER, "--upstream", "http://127.0.0.1:%d" % upstream_port,
             "--db", db_buffer],
            cwd=ROOT, check=True,
        )
        stats = http_json("http://127.0.0.1:%d/stats" % upstream_port)
        check("上游累计 10 条", stats["unique"] == 10, str(stats))
        buf = SampleBuffer(db_buffer)
        check("队列已清空", buf.stats()["pending"] == 0, str(buf.stats()))
        check("序号无断档", buf.gaps() == [], str(buf.gaps()))
        buf.close()

        # ---- 场景 4：重复发送（模拟超时重发）----
        print("\n场景 4：重复发送同一批（模拟超时重发）")
        rows = http_json("http://127.0.0.1:%d/rows" % upstream_port)["rows"]
        payload = {
            "device_id": rows[0]["device_id"],
            "samples": [{"seq": 1, "ts": r["ts"], "payload": json.loads(r["payload"])} for r in rows[:5]],
        }
        data = json.dumps(payload).encode("utf-8")
        req = urllib.request.Request(
            "http://127.0.0.1:%d/ingest" % upstream_port,
            data=data, headers={"Content-Type": "application/json"}, method="POST",
        )
        with urllib.request.urlopen(req, timeout=3) as r:
            reply = json.loads(r.read().decode("utf-8"))
        check("重发 5 条全被判重复", reply["duplicates"] == 5 and reply["accepted"] == 0, str(reply))
        stats = http_json("http://127.0.0.1:%d/stats" % upstream_port)
        check("上游仍是 10 条（不重）", stats["unique"] == 10, str(stats))

        # ---- 断网期间采集端重试写入（队列幂等）----
        print("\n场景 5：采集端重复写同一条（队列幂等）")
        buf = SampleBuffer(db_buffer)
        before = buf.stats()["total"]
        ts = "2026-12-15T10:00:00.000+08:00"
        buf.append("meter-1", ts, {"v": 1})
        buf.append("meter-1", ts, {"v": 1})
        buf.append("meter-1", ts, {"v": 1})
        after = buf.stats()["total"]
        check("重复写 3 次只新增 1 条", after - before == 1, "%d -> %d" % (before, after))
        buf.close()

        print("\n" + "=" * 50)
        if failures:
            print("FAILED (%d):" % len(failures))
            for f in failures:
                print("  - " + f)
            return 1
        print("全部通过：断网不丢、重发不重、序号连续")
        return 0
    finally:
        for p in procs:
            stop(p)
        shutil.rmtree(work, ignore_errors=True)


if __name__ == "__main__":
    sys.exit(main())
