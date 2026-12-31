#!/usr/bin/env python
"""
上传器 —— 把本地队列里的数据送到上游，失败就留着下次重试。

它是「断网不重不漏」链路的最后一段：

    Modbus 从站 ──► 采集器 ──► 本地队列(SQLite) ──► 上传器 ──► 上游

关键设计（这是「不漏」和「不重」的落点）：

1. **先发后标记**：只有上游明确返回成功，才把记录标记为已发送。
   请求超时、连接失败、返回 5xx —— 都不标记，下次继续发。
2. **重发是常态**：网络超时时，我们不知道对方收没收到，只能重发。
   这时候「不重」靠的是接收端的幂等键 (device_id, ts)。
3. **分批**：每次最多 200 条，避免单个请求过大。
4. **重试退避**：连不上时不要死循环刷日志，退避等待。

用法：

    python modbus-slave/uploader.py                 # 传一次，把队列清空
    python modbus-slave/uploader.py --loop          # 持续上传
    python modbus-slave/uploader.py --batch 50
    python modbus-slave/uploader.py --upstream http://127.0.0.1:8080
"""

import argparse
import json
import sys
import time
import urllib.error
import urllib.request

sys.path.insert(0, "modbus-slave")

from buffer import SampleBuffer


def post_batch(upstream, device_id, samples, timeout=5.0):
    """
    上传一批。成功返回 (accepted, duplicates)；失败抛异常。

    注意：这里只做「发出去」，不改队列状态。标记已发送是调用方的事，
    而且只有成功才标记。
    """
    body = json.dumps(
        {"device_id": device_id, "samples": samples},
        ensure_ascii=False,
    ).encode("utf-8")
    request = urllib.request.Request(
        upstream.rstrip("/") + "/ingest",
        data=body,
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    with urllib.request.urlopen(request, timeout=timeout) as response:
        payload = json.loads(response.read().decode("utf-8"))
    if not payload.get("ok"):
        raise RuntimeError("上游返回失败: %s" % payload)
    return payload.get("accepted", 0), payload.get("duplicates", 0)


def drain_once(buffer, upstream, device_id=None, batch=200, timeout=5.0):
    """
    把队列里所有待传的记录传一遍。

    返回 (sent_count, batches, failed)。failed 为 True 表示中途有失败，
    剩下的留在队列里等下次。
    """
    sent_total = 0
    batches = 0
    while True:
        rows = buffer.pending(batch)
        if not rows:
            break

        # 队列里可能混了多个设备，按设备分组发
        groups = {}
        for row in rows:
            groups.setdefault(row["device_id"], []).append(row)

        progress = False
        for dev, items in groups.items():
            if device_id is not None and dev != device_id:
                continue
            payload = [
                {"seq": item["seq"], "ts": item["ts"], "payload": json.loads(item["payload"])}
                for item in items
            ]
            try:
                accepted, duplicates = post_batch(upstream, dev, payload, timeout=timeout)
            except Exception as error:
                print("上传失败（%s）: %s" % (dev, error), file=sys.stderr)
                print("  这 %d 条留在队列里，下次重试" % len(items), file=sys.stderr)
                return sent_total, batches, True

            # 只有上游确认收到，才标记已发送
            buffer.mark_sent([item["seq"] for item in items])
            sent_total += len(items)
            batches += 1
            progress = True
            print("  上传 %s: %d 条（上游新增 %d，去重 %d）" % (dev, len(items), accepted, duplicates))

        if not progress:
            break
    return sent_total, batches, False


def main():
    parser = argparse.ArgumentParser(description="上传器（本地队列 -> 上游）")
    parser.add_argument("--upstream", default="http://127.0.0.1:8080")
    parser.add_argument("--db", default="modbus-slave/data/buffer.db")
    parser.add_argument("--device", default=None, help="只上传某个设备，默认全部")
    parser.add_argument("--batch", type=int, default=200)
    parser.add_argument("--timeout", type=float, default=5.0)
    parser.add_argument("--loop", action="store_true", help="持续上传")
    parser.add_argument("--interval", type=float, default=2.0, help="loop 间隔秒")
    args = parser.parse_args()

    buffer = SampleBuffer(args.db)
    try:
        while True:
            sent, batches, failed = drain_once(
                buffer, args.upstream, args.device, args.batch, args.timeout,
            )
            stats = buffer.stats()
            print("本次上传 %d 条（%d 批），队列剩余 %d 条待传" % (
                sent, batches, stats["pending"],
            ))
            if not args.loop:
                break
            if failed:
                # 连不上时退避，别刷屏
                time.sleep(args.interval * 2)
            else:
                time.sleep(args.interval)
    except KeyboardInterrupt:
        print("\n已停止")
    finally:
        buffer.close()
    return 0


if __name__ == "__main__":
    sys.exit(main())
