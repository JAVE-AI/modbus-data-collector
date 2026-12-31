#!/usr/bin/env python
"""
采集器 —— 从 Modbus 从站读数，写进本地缓冲队列。

它是「断网不重不漏」链路的第一段：

    Modbus 从站 ──► 采集器 ──► 本地队列(SQLite) ──► 上传器 ──► 上游

关键点：采集器**不直接上传**。它只管读和入队，上传是另一段的事。
这样从站断线、网络断线、上游挂掉，都不会丢已经读到的数据。

用法：

    python modbus-slave/collector.py --count 10 --interval 1
    python modbus-slave/collector.py --loop           # 一直采
    python modbus-slave/collector.py --device meter-1 # 设备号，默认 meter-1

时间戳在**采集端**打，不是入库时打。这是断网补传后时间线仍然正确的前提。
"""

import argparse
import sys
import time

sys.path.insert(0, "modbus-slave")

from buffer import SampleBuffer
from poll_once import now_local_iso, parse_registers, read_once

try:
    from pymodbus.client import ModbusTcpClient
except ImportError:
    print("缺少 pymodbus，先运行：python -m pip install \"pymodbus==3.6.9\"", file=sys.stderr)
    raise


def collect_once(client, buffer, device_id, unit=1, byte_order="ABCD"):
    """
    读一次从站并写进队列。

    返回 (seq, inserted) 或 None（读取失败）。
    读取失败时不写入任何东西——宁可有缺口可查，也不写假数据。
    """
    try:
        registers = read_once(client, unit)
    except Exception as error:
        print("读取失败: %s" % error, file=sys.stderr)
        return None

    snapshot = parse_registers(registers, byte_order)
    # 时间戳在采集端打——这是「边缘打戳」原则
    ts = snapshot["timestamp"]
    seq, inserted = buffer.append(device_id, ts, snapshot)
    return seq, inserted, snapshot


def main():
    parser = argparse.ArgumentParser(description="Modbus 采集器（写入本地队列）")
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=5020)
    parser.add_argument("--unit", type=int, default=1)
    parser.add_argument("--device", default="meter-1", help="设备号，默认 meter-1")
    parser.add_argument("--byte-order", default="ABCD", choices=["ABCD", "CDAB", "BADC", "DCBA"])
    parser.add_argument("--interval", type=float, default=1.0, help="采样间隔秒，默认 1")
    parser.add_argument("--count", type=int, default=1, help="采样次数，0 表示无限")
    parser.add_argument("--db", default="modbus-slave/data/buffer.db", help="本地队列文件")
    parser.add_argument("--quiet", action="store_true")
    args = parser.parse_args()

    buffer = SampleBuffer(args.db)
    client = ModbusTcpClient(args.host, port=args.port, timeout=3.0)
    if not client.connect():
        print("连不上 %s:%s" % (args.host, args.port), file=sys.stderr)
        print("先启动从站：python modbus-slave/slave.py", file=sys.stderr)
        return 1

    print("采集器已连接 %s:%s，设备号 %s" % (args.host, args.port, args.device))
    rounds = 0
    failures = 0

    try:
        while True:
            result = collect_once(client, buffer, args.device, args.unit, args.byte_order)
            if result is None:
                failures += 1
                if failures >= 5:
                    print("连续失败 5 次，停止", file=sys.stderr)
                    break
            else:
                failures = 0
                rounds += 1
                seq, inserted, snapshot = result
                if not args.quiet:
                    flag = "新" if inserted else "幂等命中"
                    print("  #%d seq=%s %s  U=%.1fV P=%.3fkW" % (
                        rounds, seq, flag,
                        snapshot["voltage"]["a"], snapshot["power_kw"],
                    ))
            if args.count and rounds >= args.count:
                break
            time.sleep(args.interval)
    except KeyboardInterrupt:
        print("\n已停止")
    finally:
        client.close()
        print("队列统计:", buffer.stats())
        buffer.close()
    return 0


if __name__ == "__main__":
    sys.exit(main())
