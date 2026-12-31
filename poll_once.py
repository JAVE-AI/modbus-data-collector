#!/usr/bin/env python
"""
Modbus 采集端 —— 读一次模拟从站，解析成工程量，打印并落盘。

这是「采集层」的最小实现，也是整条链路的第一环：
连上设备 → 读寄存器 → 按量纲还原 → 处理 32 位字节序 → 落盘。

用法：

    python modbus-slave/poll_once.py                       # 读一次
    python modbus-slave/poll_once.py --port 5021           # 换端口
    python modbus-slave/poll_once.py --loop 5              # 每 5 秒读一次
    python modbus-slave/poll_once.py --byte-order CDAB     # 按指定字节序解析
    python modbus-slave/poll_once.py --auto-detect         # 自动试四种字节序

设计要点（这些是工业采集的真实问题，不是玩具）：

1. **量纲还原**：设备存整数，采集端除以系数。忘了还原会读出 2203 而不是 220.3。
2. **32 位跨寄存器**：有功功率和电能跨两个寄存器，字节序配错会读出荒谬值。
   本脚本的 `--auto-detect` 用物理合理性判断哪种拼法是对的。
3. **超时与重试**：工业现场网络不稳，必须有超时。连续失败要标记坏点，
   不能假装读到了。
4. **时间戳在采集端打**：这是你档案里「断网不重不漏」那条的第一半。
   数据离开设备时就要有本地时间戳，不能等入库时再打。
"""

import argparse
import csv
import json
import os
import struct
import sys
import time
from datetime import datetime, timezone

try:
    from pymodbus.client import ModbusTcpClient
except ImportError:
    print("缺少 pymodbus，先运行：python -m pip install pymodbus", file=sys.stderr)
    raise

# 寄存器地址（与 slave.py 保持一致）
REG_COUNT = 14

# 量纲系数
SCALE_VOLTAGE = 10.0      # 0.1 V
SCALE_CURRENT = 100.0     # 0.01 A
SCALE_POWER = 1000.0      # 0.001 kW
SCALE_ENERGY = 100.0      # 0.01 kWh
SCALE_FREQUENCY = 100.0   # 0.01 Hz
SCALE_POWER_FACTOR = 1000.0

ALARM_BITS = {
    0: "过压",
    1: "欠压",
    2: "过流",
    3: "过温",
}


def now_local_iso():
    """本地时间戳，带时区。采集端打戳，不是入库时打。"""
    return datetime.now(timezone.utc).astimezone().isoformat(timespec="milliseconds")


def decode_u32(hi, lo, byte_order):
    """
    把两个保持寄存器还原成 32 位无符号整数。

    这是整个采集里最容易出错的一步。设备厂商各写各的，常见的四种：
      ABCD  大端，高字在前（标准）
      CDAB  字交换，低字在前（电表最常见）
      BADC  字节交换
      DCBA  全反
    """
    if byte_order == "ABCD":
        return (hi << 16) | lo
    if byte_order == "CDAB":
        return (lo << 16) | hi
    if byte_order == "BADC":
        hi_swapped = ((hi & 0xFF) << 8) | ((hi >> 8) & 0xFF)
        lo_swapped = ((lo & 0xFF) << 8) | ((lo >> 8) & 0xFF)
        return (hi_swapped << 16) | lo_swapped
    if byte_order == "DCBA":
        lo_swapped = ((lo & 0xFF) << 8) | ((lo >> 8) & 0xFF)
        hi_swapped = ((hi & 0xFF) << 8) | ((hi >> 8) & 0xFF)
        return (lo_swapped << 16) | hi_swapped
    raise ValueError(f"未知字节序 {byte_order}")


def parse_registers(registers, byte_order="ABCD"):
    """把 14 个寄存器解析成一份工程量快照。"""
    if len(registers) < REG_COUNT:
        raise ValueError(f"寄存器不足，需要 {REG_COUNT} 个，实际 {len(registers)} 个")

    power_raw = decode_u32(registers[6], registers[7], byte_order)
    energy_raw = decode_u32(registers[8], registers[9], byte_order)

    alarm = registers[13]
    alarms = [name for bit, name in ALARM_BITS.items() if alarm & (1 << bit)]

    return {
        "timestamp": now_local_iso(),
        "voltage": {
            "a": registers[0] / SCALE_VOLTAGE,
            "b": registers[1] / SCALE_VOLTAGE,
            "c": registers[2] / SCALE_VOLTAGE,
        },
        "current": {
            "a": registers[3] / SCALE_CURRENT,
            "b": registers[4] / SCALE_CURRENT,
            "c": registers[5] / SCALE_CURRENT,
        },
        "power_kw": power_raw / SCALE_POWER,
        "energy_kwh": energy_raw / SCALE_ENERGY,
        "frequency_hz": registers[10] / SCALE_FREQUENCY,
        "power_factor": registers[11] / SCALE_POWER_FACTOR,
        "status": registers[12],
        "alarm_code": alarm,
        "alarms": alarms,
        "byte_order": byte_order,
    }


def plausible(snapshot):
    """
    判断解析结果在物理上是否合理。

    这是工业采集里最实用的一个技巧：不知道字节序时，用物理约束反推。
    电表读出的电压不可能是 50000V，功率不可能是负的。
    """
    voltages = list(snapshot["voltage"].values())
    currents = list(snapshot["current"].values())

    if not all(150 <= v <= 300 for v in voltages):
        return False
    if not all(0 <= i <= 100 for i in currents):
        return False
    if not (0 <= snapshot["power_kw"] <= 200):
        return False
    if not (0 <= snapshot["energy_kwh"] <= 1_000_000):
        return False
    if not (45 <= snapshot["frequency_hz"] <= 65):
        return False
    if not (0.5 <= snapshot["power_factor"] <= 1.0):
        return False
    return True


def auto_detect_byte_order(registers):
    """
    依次试四种字节序，返回物理上合理的那个。

    现场排障时这能省掉大量时间：拿一个已知值（比如电压 220.0）反推，
    比对着手册猜快得多。
    """
    candidates = []
    for order in ("ABCD", "CDAB", "BADC", "DCBA"):
        try:
            snapshot = parse_registers(registers, order)
        except Exception:
            continue
        candidates.append((order, snapshot, plausible(snapshot)))

    for order, snapshot, ok in candidates:
        if ok:
            return order, snapshot

    # 都不合理时返回第一个，让调用方看到原始值
    return candidates[0][0], candidates[0][1]


def read_once(client, unit=1):
    """读一次 14 个保持寄存器，带超时。"""
    response = client.read_holding_registers(address=0, count=REG_COUNT, slave=unit)
    if response.isError():
        raise RuntimeError(f"读寄存器失败：{response}")
    return list(response.registers)


def append_csv(path, snapshot):
    """把一次采样追加到 CSV，文件不存在时先写表头。"""
    os.makedirs(os.path.dirname(path) or ".", exist_ok=True)
    exists = os.path.exists(path)
    with open(path, "a", newline="", encoding="utf-8") as handle:
        writer = csv.writer(handle)
        if not exists:
            writer.writerow([
                "timestamp",
                "voltage_a", "voltage_b", "voltage_c",
                "current_a", "current_b", "current_c",
                "power_kw", "energy_kwh",
                "frequency_hz", "power_factor",
                "status", "alarm_code", "alarms",
            ])
        writer.writerow([
            snapshot["timestamp"],
            f"{snapshot['voltage']['a']:.1f}",
            f"{snapshot['voltage']['b']:.1f}",
            f"{snapshot['voltage']['c']:.1f}",
            f"{snapshot['current']['a']:.2f}",
            f"{snapshot['current']['b']:.2f}",
            f"{snapshot['current']['c']:.2f}",
            f"{snapshot['power_kw']:.3f}",
            f"{snapshot['energy_kwh']:.2f}",
            f"{snapshot['frequency_hz']:.2f}",
            f"{snapshot['power_factor']:.3f}",
            snapshot["status"],
            snapshot["alarm_code"],
            "|".join(snapshot["alarms"]),
        ])


def print_snapshot(snapshot):
    """打印一份人类可读的快照。"""
    v = snapshot["voltage"]
    c = snapshot["current"]
    print(f"  时间      {snapshot['timestamp']}")
    print(f"  电压      A={v['a']:.1f}V  B={v['b']:.1f}V  C={v['c']:.1f}V")
    print(f"  电流      A={c['a']:.2f}A  B={c['b']:.2f}A  C={c['c']:.2f}A")
    print(f"  有功功率  {snapshot['power_kw']:.3f} kW")
    print(f"  电能累计  {snapshot['energy_kwh']:.2f} kWh")
    print(f"  频率      {snapshot['frequency_hz']:.2f} Hz")
    print(f"  功率因数  {snapshot['power_factor']:.3f}")
    print(f"  状态      {snapshot['status']}（0=停止 1=运行 2=故障）")
    if snapshot["alarms"]:
        print(f"  告警      {'、'.join(snapshot['alarms'])}（0x{snapshot['alarm_code']:02X}）")
    else:
        print(f"  告警      无")


def main():
    parser = argparse.ArgumentParser(description="Modbus 采集端（读模拟电表）")
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=5020)
    parser.add_argument("--unit", type=int, default=1, help="从站地址，默认 1")
    parser.add_argument("--byte-order", default="ABCD", choices=["ABCD", "CDAB", "BADC", "DCBA"])
    parser.add_argument("--auto-detect", action="store_true", help="自动试四种字节序")
    parser.add_argument("--loop", type=float, default=0, help="循环间隔秒数，0 表示只读一次")
    parser.add_argument("--count", type=int, default=0, help="循环次数，0 表示无限")
    parser.add_argument("--csv", default="modbus-slave/data/meter.csv", help="CSV 落盘路径")
    parser.add_argument("--json", action="store_true", help="额外打印 JSON")
    parser.add_argument("--timeout", type=float, default=3.0, help="连接超时秒数")
    args = parser.parse_args()

    client = ModbusTcpClient(args.host, port=args.port, timeout=args.timeout)
    if not client.connect():
        print(f"连不上 {args.host}:{args.port}", file=sys.stderr)
        print("   先确认从站已启动：python modbus-slave/slave.py", file=sys.stderr)
        return 1

    print(f"已连接 {args.host}:{args.port}（从站 {args.unit}）")
    print()

    rounds = 0
    failures = 0
    try:
        while True:
            try:
                registers = read_once(client, args.unit)
            except Exception as error:
                failures += 1
                # 连续失败要标记坏点，不能假装读到了
                print(f"第 {rounds + 1} 次读取失败：{error}", file=sys.stderr)
                if failures >= 3:
                    print("   连续失败 3 次，放弃", file=sys.stderr)
                    break
                time.sleep(1)
                continue

            failures = 0
            rounds += 1

            if args.auto_detect:
                order, snapshot = auto_detect_byte_order(registers)
                print(f"--- 第 {rounds} 次采样（自动识别字节序：{order}）---")
            else:
                order = args.byte_order
                snapshot = parse_registers(registers, order)
                print(f"--- 第 {rounds} 次采样（字节序：{order}）---")

            print_snapshot(snapshot)
            append_csv(args.csv, snapshot)
            print(f"  已落盘    {args.csv}")

            if args.json:
                print()
                print(json.dumps(snapshot, ensure_ascii=False, indent=2))

            print()

            if args.loop <= 0:
                break
            if args.count and rounds >= args.count:
                break
            time.sleep(args.loop)
    except KeyboardInterrupt:
        print("\n已停止")
    finally:
        client.close()

    print(f"共采样 {rounds} 次，数据写入 {args.csv}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
