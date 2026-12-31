#!/usr/bin/env python
"""
Modbus TCP 模拟从站 —— 工业数据采集平台的第一个真实数据源。

它模拟一台三相多功能电表，暴露真实的寄存器布局，让采集端能读到
电压、电流、功率、电能这些数。目的是让你在没有硬件的情况下，
跑通「连上设备 → 读寄存器 → 解析数据 → 落盘」这条完整链路。

用法：

    python modbus-slave/slave.py                     # 默认 127.0.0.1:5020
    python modbus-slave/slave.py --port 5021         # 换端口
    python modbus-slave/slave.py --host 0.0.0.0      # 监听所有网卡（真机联调）
    python modbus-slave/slave.py --byte-order CDAB   # 模拟字节序坑（排障练习）

寄存器表（保持寄存器，功能码 03）：

    地址    名称            类型      单位      说明
    0       电压 A 相       uint16   0.1 V     2203 表示 220.3 V
    1       电压 B 相       uint16   0.1 V
    2       电压 C 相       uint16   0.1 V
    3       电流 A 相       uint16   0.01 A   1234 表示 12.34 A
    4       电流 B 相       uint16   0.01 A
    5       电流 C 相       uint16   0.01 A
    6-7     有功功率        uint32   0.001 kW  32 位，跨两个寄存器
    8-9     电能累计        uint32   0.01 kWh  32 位
    10      频率            uint16   0.01 Hz   5000 表示 50.00 Hz
    11      功率因数        uint16   0.001     950 表示 0.950
    12      设备状态        uint16   —         0=停止 1=运行 2=故障
    13      告警字          uint16   位域      见下

告警字位定义：
    bit 0  过压      bit 1  欠压
    bit 2  过流      bit 3  过温

设计说明：
- 数值按真实电表的量纲缩放（整数存储，除以系数还原），这是工业协议
  的通行做法，采集端必须处理缩放。
- 32 位数据跨两个寄存器，字节序是最常见的坑。`--byte-order` 可以故意
  配错，用来练习排障：拿已知值 220.0（0x435C0000）反推四种拼法。
- 数据每秒变化一次，模拟真实负载波动，不是静态假数据。
"""

import argparse
import asyncio
import math
import random
import struct
import sys
import time

try:
    from pymodbus.datastore import (
        ModbusSequentialDataBlock,
        ModbusServerContext,
        ModbusSlaveContext,
    )
    from pymodbus.server import StartAsyncTcpServer
except ImportError:
    print("缺少 pymodbus，先运行：python -m pip install \"pymodbus==3.6.9\"", file=sys.stderr)
    raise

# 寄存器地址（保持寄存器，功能码 03）
REG_VOLTAGE_A = 0
REG_VOLTAGE_B = 1
REG_VOLTAGE_C = 2
REG_CURRENT_A = 3
REG_CURRENT_B = 4
REG_CURRENT_C = 5
REG_POWER_HI = 6
REG_POWER_LO = 7
REG_ENERGY_HI = 8
REG_ENERGY_LO = 9
REG_FREQUENCY = 10
REG_POWER_FACTOR = 11
REG_STATUS = 12
REG_ALARM = 13

# 告警位
ALARM_OVER_VOLTAGE = 1 << 0
ALARM_UNDER_VOLTAGE = 1 << 1
ALARM_OVER_CURRENT = 1 << 2
ALARM_OVER_TEMPERATURE = 1 << 3

# 字节序的四种可能。工业现场最常见的是 CDAB（字交换），
# 配错了浮点会读成接近 0，这是新手最容易卡住的地方。
BYTE_ORDERS = {
    "ABCD": ">",   # 大端，标准
    "CDAB": "=",   # 字交换（电表最常见）
    "BADC": "<",   # 字节交换
    "DCBA": ">",   # 全反
}


class MeterSimulator:
    """一台三相电表的寄存器镜像，每秒刷新一次。"""

    def __init__(self, byte_order="ABCD", seed=None):
        self.byte_order = byte_order
        self.random = random.Random(seed)
        self.energy = 12345.67          # 累计电能，kWh
        self.started = time.time()
        self.alarm = 0
        # 一个缓慢的正弦，让读数有真实的起伏而不是纯随机跳动
        self.phase = self.random.random() * math.tau

    def _pack32(self, value):
        """把 32 位整数拆成两个保持寄存器，按配置的字节序。"""
        raw = struct.pack(">I", value & 0xFFFFFFFF)

        if self.byte_order == "ABCD":
            hi, lo = struct.unpack(">HH", raw)
        elif self.byte_order == "CDAB":
            # 字交换：低字在前
            lo, hi = struct.unpack(">HH", raw)
        elif self.byte_order == "BADC":
            hi, lo = struct.unpack("<HH", raw)
        elif self.byte_order == "DCBA":
            lo, hi = struct.unpack("<HH", raw)
        else:
            hi, lo = struct.unpack(">HH", raw)

        return hi, lo

    def tick(self):
        """推进一秒，返回当前寄存器值列表。"""
        elapsed = time.time() - self.started
        self.phase += 0.15

        # 电压：围绕 220V 缓慢波动，偶尔有过压/欠压
        base_voltage = 220.0 + 2.5 * math.sin(self.phase)
        if self.random.random() < 0.02:
            base_voltage += self.random.choice([-18, 18])
        voltage = [
            base_voltage + self.random.uniform(-0.8, 0.8),
            base_voltage + self.random.uniform(-0.8, 0.8),
            base_voltage + self.random.uniform(-0.8, 0.8),
        ]

        # 电流：跟随一个负载曲线
        load = 8.5 + 3.0 * math.sin(self.phase * 0.7) + self.random.uniform(-0.4, 0.4)
        current = [
            max(0.1, load + self.random.uniform(-0.3, 0.3)),
            max(0.1, load + self.random.uniform(-0.3, 0.3)),
            max(0.1, load + self.random.uniform(-0.3, 0.3)),
        ]

        # 有功功率 = 电压 × 电流 × 功率因数 × √3（三相）
        power_factor = 0.92 + self.random.uniform(-0.03, 0.03)
        power_kw = (
            sum(voltage) / 3.0
            * sum(current) / 3.0
            * power_factor
            * math.sqrt(3)
            / 1000.0
        )

        # 电能累加：功率 × 1 秒 / 3600
        self.energy += power_kw / 3600.0

        # 频率：50Hz 附近微抖
        frequency = 50.0 + self.random.uniform(-0.03, 0.03)

        # 告警：根据当前读数判断
        self.alarm = 0
        if max(voltage) > 235:
            self.alarm |= ALARM_OVER_VOLTAGE
        if min(voltage) < 205:
            self.alarm |= ALARM_UNDER_VOLTAGE
        if max(current) > 15:
            self.alarm |= ALARM_OVER_CURRENT

        status = 2 if self.alarm else 1

        # 按量纲缩放成整数，这是工业设备的通行做法
        registers = [
            int(round(voltage[0] * 10)),
            int(round(voltage[1] * 10)),
            int(round(voltage[2] * 10)),
            int(round(current[0] * 100)),
            int(round(current[1] * 100)),
            int(round(current[2] * 100)),
        ]

        power_raw = int(round(power_kw * 1000))
        hi, lo = self._pack32(power_raw)
        registers.extend([hi, lo])

        energy_raw = int(round(self.energy * 100))
        hi, lo = self._pack32(energy_raw)
        registers.extend([hi, lo])

        registers.extend([
            int(round(frequency * 100)),
            int(round(power_factor * 1000)),
            status,
            self.alarm,
        ])

        return registers


async def refresh_loop(context, simulator, interval=1.0):
    """每秒把新的读数写进数据块，模拟真实设备的数据刷新。"""
    while True:
        values = simulator.tick()
        # slave 0 是单元 id；setValues(功能码 3, 起始地址, 值列表)
        context[0].setValues(3, 0, values)
        await asyncio.sleep(interval)


def build_context(simulator):
    """建立一个从站上下文，初始值先填一次。"""
    initial = simulator.tick()
    # 数据块留出余量，方便后面加寄存器
    block = ModbusSequentialDataBlock(0, [0] * 64)
    # zero_mode=True 让寄存器地址从 0 开始，与寄存器表一致
    store = ModbusSlaveContext(hr=block, zero_mode=True)
    context = ModbusServerContext(slaves=store, single=True)
    context[0].setValues(3, 0, initial)
    return context


def main():
    parser = argparse.ArgumentParser(
        description="Modbus TCP 模拟从站（三相电表）",
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    parser.add_argument("--host", default="127.0.0.1", help="监听地址，默认 127.0.0.1")
    parser.add_argument("--port", type=int, default=5020, help="监听端口，默认 5020")
    parser.add_argument(
        "--byte-order",
        default="ABCD",
        choices=sorted(BYTE_ORDERS),
        help="32 位数据的字节序，默认 ABCD；改成 CDAB 可模拟常见的字节序坑",
    )
    parser.add_argument("--seed", type=int, default=None, help="随机种子，便于复现")
    parser.add_argument("--quiet", action="store_true", help="不打印每秒读数")
    args = parser.parse_args()

    simulator = MeterSimulator(byte_order=args.byte_order, seed=args.seed)
    context = build_context(simulator)

    print("=" * 62)
    print("Modbus TCP 模拟从站（三相电表）")
    print("=" * 62)
    print(f"  监听地址   {args.host}:{args.port}")
    print(f"  从站地址   1（single=True 时任意单元号都响应）")
    print(f"  功能码     03（读保持寄存器）")
    print(f"  寄存器数   14（地址 0-13）")
    print(f"  字节序     {args.byte_order}")
    print()
    print("  用另一个终端跑采集端验证：")
    print(f"    python modbus-slave/poll_once.py --port {args.port}")
    print()
    print("  按 Ctrl+C 停止")
    print("=" * 62)

    async def run():
        if not args.quiet:
            asyncio.create_task(print_loop(simulator, context))
        asyncio.create_task(refresh_loop(context, simulator))
        await StartAsyncTcpServer(context=context, address=(args.host, args.port))

    try:
        asyncio.run(run())
    except KeyboardInterrupt:
        print("\n已停止")


async def print_loop(simulator, context):
    """每秒打印一行，方便肉眼确认从站在动。"""
    while True:
        await asyncio.sleep(1)
        regs = context[0].getValues(3, 0, 14)
        print(
            f"  U={regs[0]/10:6.1f}V  "
            f"I={regs[3]/100:5.2f}A  "
            f"P={((regs[6]<<16)|regs[7])/1000:6.3f}kW  "
            f"E={((regs[8]<<16)|regs[9])/100:10.2f}kWh  "
            f"f={regs[10]/100:5.2f}Hz  "
            f"PF={regs[11]/1000:.3f}  "
            f"alarm=0x{regs[13]:02X}"
        )


if __name__ == "__main__":
    main()
