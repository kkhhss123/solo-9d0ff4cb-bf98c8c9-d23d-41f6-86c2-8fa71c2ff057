#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
模拟虚拟机业务持续读写（可选演示工具，仅用标准库）。

用法：
  python3 vm_load.py                         # 默认 http://127.0.0.1:5000，反复写块 7
  python3 vm_load.py --url http://localhost:5000 --block 7 --peer 2
  python3 vm_load.py --interval 0.2

说明：
  * 每轮向 --block 写入递增计数+时间戳并立即读回校验；
  * 同时读一次 --peer（默认另一组的块）验证“其他组照常读写”；
  * 迁移切换瞬间同组写可能短暂等待；模拟断电/容器重启期间会报连接错误，
    脚本不退出，持续重试，服务恢复后继续校验“已确认写入”。
"""

from __future__ import annotations

import argparse
import json
import sys
import time
import urllib.error
import urllib.request
from datetime import datetime


def call(method: str, url: str, body=None, timeout: float = 8.0):
    data = None
    headers = {}
    if body is not None:
        data = json.dumps(body).encode()
        headers["Content-Type"] = "application/json"
    req = urllib.request.Request(url, data=data, headers=headers, method=method)
    with urllib.request.urlopen(req, timeout=timeout) as r:
        return json.loads(r.read().decode())


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--url", default="http://127.0.0.1:5000")
    ap.add_argument("--block", type=int, default=7)
    ap.add_argument("--peer", type=int, default=2)
    ap.add_argument("--interval", type=float, default=0.5)
    args = ap.parse_args()

    try:
        sys.stdout.reconfigure(line_buffering=True)
    except (AttributeError, ValueError):
        pass

    tick = 0
    last_confirmed = None
    print(f"VM 负载：{args.url} 反复读写块 {args.block}，旁读块 {args.peer}")
    while True:
        tick += 1
        stamp = datetime.now().strftime("%H:%M:%S")
        payload = f"vm-tick={tick}-{stamp}"
        try:
            w = call("POST",
                     f"{args.url}/api/blocks/{args.block}/write",
                     {"data": payload})
            r = call("GET", f"{args.url}/api/blocks/{args.block}")
            ok = r.get("text") == payload
            if ok:
                last_confirmed = payload
            peer = call("GET", f"{args.url}/api/blocks/{args.peer}")
            print(f"[{stamp}] tick={tick} 写读块{args.block} "
                  f"{'✅一致' if ok else '❌不一致'} "
                  f"({w.get('layout')}/s{w.get('stripe')})；"
                  f"旁读块{args.peer} ok, zero={peer.get('all_zero')}")
        except (urllib.error.URLError, ConnectionError, OSError) as e:
            print(f"[{stamp}] tick={tick} ⚠️ 连接失败（可能正在断电重启）: "
                  f"{type(e).__name__}: {e}；将重试。"
                  f" 最后已确认写入={last_confirmed!r}")
        except Exception as e:  # noqa: BLE001
            print(f"[{stamp}] tick={tick} ⚠️ {type(e).__name__}: {e}")
        time.sleep(args.interval)


if __name__ == "__main__":
    raise SystemExit(main())
