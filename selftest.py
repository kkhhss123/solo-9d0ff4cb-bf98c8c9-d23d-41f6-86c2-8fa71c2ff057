#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
交付自测：
  1) 初始 12 块读写 / 新块 12-17 锁定 / 旧 XOR 正确；
  2) A 组迁移进行中，对“已复制块 / 未复制块 / 其他组块”并发写入，切完不丢；
  3) 迁 B 组时在“第 4 块检查点后”模拟断电(os._exit 42)：
     - 断电后进度恰为 4/6，新条带与校验尚未写齐；
     - 重启后所有已确认写入可读回；
     - 续迁只搬剩余 2 块，完成切换+回收，6 个新零块开放；
  4) 第二个断电点 after_parity_before_commit 的重启恢复；
  5) 迁移途中外部 SIGKILL -9 强杀后的重启续迁；
  6) 绕过应用，直接按盘上文件重算 XOR 核对全部新条带。

用法：
  python3 selftest.py
本机 Flask 装在 /tmp/pydeps 时：
  PYTHONPATH=/tmp/pydeps python3 selftest.py
"""

from __future__ import annotations

import http.client
import json
import os
import signal
import socket
import subprocess
import sys
import tempfile
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path
from typing import Any, Dict, Optional, Tuple

ROOT = Path(__file__).resolve().parent
BLOCK_SIZE = 4096

PASS_COUNT = 0
FAIL_COUNT = 0
FAILURES = []


def check(name: str, cond: bool, detail: str = "") -> None:
    global PASS_COUNT, FAIL_COUNT
    if cond:
        PASS_COUNT += 1
        print(f"  \033[32m[PASS]\033[0m {name}" + (f" — {detail}" if detail else ""))
    else:
        FAIL_COUNT += 1
        FAILURES.append(name)
        print(f"  \033[31m[FAIL]\033[0m {name}" + (f" — {detail}" if detail else ""))


def free_port() -> int:
    s = socket.socket()
    s.bind(("127.0.0.1", 0))
    port = s.getsockname()[1]
    s.close()
    return port


class Server:
    def __init__(self, data_root: Path, delay_ms: int = 300,
                 tag: str = "srv") -> None:
        self.data_root = data_root
        self.port = free_port()
        self.log = data_root.parent / f"{tag}-port{self.port}.log"
        env = os.environ.copy()
        env["DATA_ROOT"] = str(data_root)
        env["PORT"] = str(self.port)
        env["HOST"] = "127.0.0.1"
        env["MIGRATE_DELAY_MS"] = str(delay_ms)
        env["PYTHONUNBUFFERED"] = "1"
        env["PYTHONPATH"] = str(ROOT) + os.pathsep + env.get("PYTHONPATH", "")
        self._logf = open(self.log, "wb")
        self.proc = subprocess.Popen(
            [sys.executable, "-m", "app.server"],
            cwd=str(ROOT), env=env,
            stdout=self._logf, stderr=subprocess.STDOUT)

    def wait_up(self, timeout: float = 30.0) -> None:
        deadline = time.time() + timeout
        last = None
        while time.time() < deadline:
            if self.proc.poll() is not None:
                self._dump_log()
                raise RuntimeError(f"服务进程提前退出 code={self.proc.returncode}")
            try:
                st, body = self.request("GET", "/api/health", timeout=2)
                if st == 200 and body.get("ok"):
                    return
            except Exception as e:  # 启动中
                last = e
                time.sleep(0.15)
        self._dump_log()
        raise RuntimeError(f"服务在 {timeout}s 内未就绪: {last}")

    def _dump_log(self) -> None:
        try:
            self._logf.flush()
            txt = self.log.read_text(errors="replace")
            print("  ---- server log tail ----")
            print("\n".join(txt.splitlines()[-25:]))
            print("  -------------------------")
        except OSError:
            pass

    def request(self, method: str, path: str,
                body: Optional[Dict[str, Any]] = None,
                raw_form: Optional[bytes] = None,
                timeout: float = 30.0,
                ctype: str = "application/json") -> Tuple[int, Any]:
        url = f"http://127.0.0.1:{self.port}{path}"
        data = None
        headers = {}
        if body is not None:
            data = json.dumps(body).encode()
            headers["Content-Type"] = "application/json"
        elif raw_form is not None:
            data = raw_form
            headers["Content-Type"] = ctype
        req = urllib.request.Request(url, data=data, headers=headers, method=method)
        try:
            with urllib.request.urlopen(req, timeout=timeout) as resp:
                raw = resp.read()
                try:
                    return resp.status, json.loads(raw.decode())
                except json.JSONDecodeError:
                    return resp.status, raw.decode(errors="replace")
        except urllib.error.HTTPError as e:
            raw = e.read()
            try:
                return e.code, json.loads(raw.decode())
            except json.JSONDecodeError:
                return e.code, raw.decode(errors="replace")

    def request_expect_death(self, method: str, path: str,
                             body: Optional[Dict[str, Any]] = None) -> str:
        """发请求，预期连接因 os._exit 中断。返回异常类型名。"""
        try:
            self.request(method, path, body=body, timeout=20)
            return "NO_ERROR"
        except (urllib.error.URLError, ConnectionError,
                http.client.HTTPException, TimeoutError, OSError) as e:
            return type(e).__name__

    def wait_exit(self, code: Optional[int] = None,
                  timeout: float = 12.0) -> int:
        deadline = time.time() + timeout
        while time.time() < deadline:
            rc = self.proc.poll()
            if rc is not None:
                if code is not None and rc != code:
                    self._dump_log()
                return rc
            time.sleep(0.1)
        self.proc.kill()
        raise RuntimeError("进程未在预期时间内退出")

    def kill9(self) -> None:
        self.proc.send_signal(signal.SIGKILL)
        self.proc.wait(timeout=10)

    def stop(self) -> None:
        if self.proc.poll() is None:
            self.proc.terminate()
            try:
                self.proc.wait(timeout=5)
            except subprocess.TimeoutExpired:
                self.proc.kill()
                self.proc.wait(timeout=5)
        self._logf.close()

    def wait_status(self, pred, timeout: float = 15.0):
        deadline = time.time() + timeout
        last = None
        while time.time() < deadline:
            try:
                st, body = self.request("GET", "/api/status", timeout=5)
                if st == 200:
                    last = body
                    if pred(body):
                        return body
            except Exception:
                pass
            time.sleep(0.05)
        raise AssertionError(f"等待状态条件超时，last={last}")


def write_read_check(srv: Server, b: int, text: str,
                     expected: Dict[int, str]) -> None:
    st, resp = srv.request("POST", f"/api/blocks/{b}/write", {"data": text})
    check(f"写入块 {b} 返回 200", st == 200 and resp.get("ok"), str(resp)[:160])
    expected[b] = text
    st, resp = srv.request("GET", f"/api/blocks/{b}")
    check(f"读回块 {b} 与已确认写入一致",
          st == 200 and resp.get("text") == text,
          f"got={resp.get('text') if isinstance(resp, dict) else resp!r}")


def check_all_expected(srv: Server, expected: Dict[int, str],
                      label: str) -> None:
    ok_all = True
    bad_detail = []
    for b in range(12):
        st, resp = srv.request("GET", f"/api/blocks/{b}")
        if st != 200 or resp.get("text") != expected[b]:
            ok_all = False
            bad_detail.append(
                f"块{b}: 期望 {expected[b]!r} 实得 {resp.get('text') if isinstance(resp, dict) else resp!r}")
    check(f"[{label}] 12 个块的已确认写入全部正确", ok_all,
          "；".join(bad_detail[:4]))


def direct_xor_check(data_root: Path, max_t: int = 5) -> None:
    """绕过应用，直接读盘上文件核对 t0..max_t 的 3+XOR。"""
    all_ok = True
    detail = []
    for t in range(max_t + 1):
        dps = [data_root / f"disk{j + 1}" / f"t{t}_d{j}.bin" for j in range(3)]
        pp = data_root / "disk4" / f"t{t}_p.bin"
        if not all(p.exists() for p in dps + [pp]):
            all_ok = False
            detail.append(f"t{t} 文件缺失")
            continue
        x = 0
        for p in dps:
            x ^= int.from_bytes(p.read_bytes(), "little")
        expected_p = x.to_bytes(BLOCK_SIZE, "little")
        actual_p = pp.read_bytes()
        if actual_p != expected_p:
            all_ok = False
            detail.append(f"t{t} XOR 不符")
    check("独立读盘重算 XOR：新条带 t0..t5 全部正确", all_ok, "；".join(detail))


def new_zero_blocks_check(srv: Server) -> None:
    zeros_ok = True
    for b in range(12, 18):
        st, resp = srv.request("GET", f"/api/blocks/{b}")
        if st != 200 or not resp.get("all_zero"):
            zeros_ok = False
    check("开放后块 12..17 均可读且为全零", zeros_ok)


# ---------------------------------------------------------------------------
# 场景 0：确定性暂停栅栏（迁移线程真的停在中途时，跨组读写）
# ---------------------------------------------------------------------------

def scenario_pause_barrier(base: Path) -> None:
    print("\n=== 场景0：暂停栅栏挂起迁移，期间跨组/同组写入 ===")
    data_root = base / "data0"
    srv = Server(data_root, delay_ms=0, tag="s0")
    try:
        srv.wait_up()
        expected = {b: f"pause-before-{b}" for b in range(12)}
        for b, text in expected.items():
            st, _ = srv.request("POST", f"/api/blocks/{b}/write",
                                 {"data": text})
            if st != 200:
                check(f"场景0 预写块{b}", False)
        check("场景0 12 块预写完成", True)

        st, arm = srv.request("POST", "/api/migrate/pause", {"after": 2})
        check("武装暂停点 after=2", st == 200 and arm.get("pause_after") == 2)

        result: Dict[str, Any] = {}

        def run_step():
            try:
                result["resp"] = srv.request(
                    "POST", "/api/migrate/step", {"group": "A"}, timeout=30)
            except Exception as e:  # noqa: BLE001
                result["exc"] = e

        th = threading.Thread(target=run_step)
        th.start()
        status = srv.wait_status(lambda x: x.get("paused") is True, timeout=10)
        check("迁移线程已挂起且恰好复制 2/6",
              status["paused"] is True
              and status["groups"][0]["copied_count"] == 2,
              f"copied={status['groups'][0]['copied_count']}")

        t0 = time.time()
        st, _ = srv.request("POST", "/api/blocks/9/write",
                            {"data": "pause-期间-B组写入"})
        lat = time.time() - t0
        check("挂起期间 B 组写入成功且不被阻塞(<1s)",
              st == 200 and lat < 1.0, f"{lat*1000:.0f}ms")
        expected[9] = "pause-期间-B组写入"

        write_read_check(srv, 0, "pause-期间-改写已复制块0", expected)

        st, _ = srv.request("POST", "/api/migrate/resume", {})
        check("释放栅栏", st == 200)
        th.join(timeout=15)
        check("迁移线程恢复并结束", not th.is_alive() and "exc" not in result,
              repr(result.get("exc", "")))
        st, rep = result.get("resp", (None, {}))
        check("暂停后续迁完成切换",
              st == 200 and rep.get("switched") is True, str(rep)[:160])
        check_all_expected(srv, expected, "暂停栅栏场景")
        st, resp = srv.request("GET", "/api/verify")
        check("暂停栅栏场景校验正确", resp["ok"])
        srv.stop()
    finally:
        srv.stop()


# ---------------------------------------------------------------------------
# 场景 1：迁移中写入 + after_block 断电续迁（主场景）
# ---------------------------------------------------------------------------

def scenario_concurrency_and_resume(base: Path) -> None:
    print("\n=== 场景1：迁移中并发写入 + 第4块后断电 + 重启续迁 ===")
    data_root = base / "data1"
    srv = Server(data_root, delay_ms=300, tag="s1")
    try:
        srv.wait_up()

        # --- 初始状态 ---
        st, status = srv.request("GET", "/api/status")
        check("初始 12 块 / 总 18 块",
              status["initial_logical_blocks"] == 12
              and status["total_logical_blocks"] == 18)
        check("每步上限 6 块", status["max_blocks_per_step"] == 6)
        check("新块初始锁定", status["new_blocks_unlocked"] is False)

        st, resp = srv.request("POST", "/api/blocks/12/write", {"data": "x"})
        check("未迁完时写块12被拒(423)", st == 423)
        st, resp = srv.request("GET", "/api/blocks/15")
        check("未迁完时读块15被拒(423)", st == 423)

        # --- 12 块都写入已确认数据 ---
        expected: Dict[int, str] = {}
        for b in range(12):
            text = f"init-{b:02d}-baseline-基线"
            st, resp = srv.request("POST", f"/api/blocks/{b}/write",
                                   {"data": text})
            check(f"初始写入块 {b}", st == 200 and resp.get("ok"))
            expected[b] = text

        st, resp = srv.request("GET", "/api/verify")
        check("迁移前 6 个旧 2+1 条带 XOR 全部正确",
              st == 200 and resp["ok"]
              and all(c["layout"] == "old" and c["ok"]
                      for c in resp["stripes"]),
              f"{len(resp.get('stripes', []))} 条带")

        # --- 网页 HTML 冒烟 + 表单写入 ---
        try:
            with urllib.request.urlopen(
                    f"http://127.0.0.1:{srv.port}/", timeout=10) as r:
                html = r.read().decode()
            check("首页 GET / 渲染 200 且含阵列内容",
                  r.status == 200 and "RAID" in html and "盘上校验" in html)
        except Exception as e:
            check("首页 GET / 渲染", False, repr(e))

        form = urllib.parse.urlencode(
            {"block": "2", "data": "form-表单写入-块2"}).encode()
        st, resp = srv.request("POST", "/web/blocks/write",
                               raw_form=form,
                               ctype="application/x-www-form-urlencoded")
        check("HTML 表单写入 /web/blocks/write 成功并跳详情",
              st == 200 and isinstance(resp, str) and "逻辑块 #2" in resp)
        expected[2] = "form-表单写入-块2"

        # --- A 组迁移在后台跑，期间插入并发写入 ---
        result: Dict[str, Any] = {}

        def run_step_a():
            try:
                result["resp"] = srv.request(
                    "POST", "/api/migrate/step", {"group": "A"}, timeout=30)
            except Exception as e:  # noqa: BLE001
                result["exc"] = e

        th = threading.Thread(target=run_step_a)
        th.start()

        status = srv.wait_status(
            lambda x: x["groups"][0]["state"] == "copying"
            and 1 <= x["groups"][0]["copied_count"] <= 4)
        ga = status["groups"][0]
        copied_block = ga["blocks"][ga["copied"].index(True)]
        uncopied_block = ga["copied"].index(False)
        uncopied_block = ga["blocks"][uncopied_block]

        t0 = time.time()
        st, resp = srv.request("POST", "/api/blocks/7/write",
                               {"data": "other-group-B-live-write"})
        other_latency = time.time() - t0
        check("迁移 A 期间其他组(B)块7写入成功", st == 200 and resp.get("ok"))
        check("其他组写入未被迁移阻塞(<2s)", other_latency < 2.0,
              f"{other_latency * 1000:.0f}ms")
        expected[7] = "other-group-B-live-write"

        write_read_check(srv, copied_block,
                         f"dirty-已复制后改写-{copied_block}", expected)
        write_read_check(srv, uncopied_block,
                         f"dirty-未复制时写入-{uncopied_block}", expected)

        th.join(timeout=20)
        check("A 组迁移线程正常结束", not th.is_alive() and "exc" not in result,
              repr(result.get("exc", "")))
        st, rep = result.get("resp", (None, {}))
        check("A 组一步迁满 6 块并切换",
              st == 200 and rep.get("switched") is True
              and sorted(rep.get("copied_now", [])) == [0, 1, 2, 3, 4, 5],
              str(rep)[:200])
        check("A 组回收了 9 个旧块文件",
              len(rep.get("reclaimed_files", [])) == 9,
              f"removed={len(rep.get('reclaimed_files', []))}")

        check_all_expected(srv, expected, "A切换后")
        st, resp = srv.request("GET", "/api/verify")
        layouts = {(c["layout"], c["stripe"]): c["ok"]
                   for c in resp["stripes"]}
        check("A 新条带 t0/t1 与 B 旧条带 s3/s4/s5 同时核对正确",
              resp["ok"]
              and layouts.get(("new", 0)) and layouts.get(("new", 1))
              and all(layouts.get(("old", s)) for s in (3, 4, 5)),
              str(layouts))

        check("A 旧块文件已从 disk1/2/4 的 old/ 回收",
              not (data_root / "disk1" / "old" / "s0_d0.bin").exists()
              and not (data_root / "disk2" / "old" / "s2_d1.bin").exists()
              and not (data_root / "disk4" / "old" / "s1_p.bin").exists())
        check("A 新条带文件已落盘",
              (data_root / "disk1" / "t0_d0.bin").exists()
              and (data_root / "disk4" / "t1_p.bin").exists())
        check("B 旧块文件仍在（其他组未受影响）",
              (data_root / "disk1" / "old" / "s3_d0.bin").exists())

        # --- B 组：先写一批“断电前已确认”的数据 ---
        for b in range(6, 12):
            text = f"precrash-{b}-acked-断电前确认"
            st, resp = srv.request("POST", f"/api/blocks/{b}/write",
                                   {"data": text})
            check(f"断电前重写 B 组块 {b}", st == 200 and resp.get("ok"))
            expected[b] = text

        st, arm = srv.request("POST", "/api/admin/arm-crash",
                              {"point": "after_block", "n": 4})
        check("武装 after_block n=4 断电点", st == 200 and arm.get("ok"))

        err_name = srv.request_expect_death(
            "POST", "/api/migrate/step", {"group": "B"})
        rc = srv.wait_exit(code=42)
        check("迁移 B 第4块后进程以 42 硬退出（模拟断电）",
              rc == 42 and err_name != "NO_ERROR",
              f"rc={rc}, client_exc={err_name}")

        # --- 断电现场（服务器已停，直接查文件） ---
        state = json.loads(
            (data_root / "state" / "migration_state.json").read_text())
        bs = state["groups"]["B"]
        check("断电检查点：B 组状态 copying 且恰好复制 4/6",
              bs["state"] == "copying" and sum(bs["copied"]) == 4,
              f"state={bs['state']} copied={bs['copied']}")
        check("新条带尚未写齐：t3 缺 block10/11 的数据",
              (data_root / "disk2" / "t2_d1.bin").exists()   # block7
              and (data_root / "disk3" / "t2_d2.bin").exists()  # block8
              and (data_root / "disk1" / "t3_d0.bin").exists()  # block9
              and not (data_root / "disk2" / "t3_d1.bin").exists()  # block10
              and not (data_root / "disk3" / "t3_d2.bin").exists())  # block11
        check("断电时新校验尚未生成（新条带未写齐）",
              not (data_root / "disk4" / "t2_p.bin").exists()
              and not (data_root / "disk4" / "t3_p.bin").exists())
        check("一次性武装文件触发后已删除",
              not (data_root / "state" / "crash_arm.json").exists())

        # --- 重启 ---
        srv.stop()
        srv = Server(data_root, delay_ms=120, tag="s1r")
        srv.wait_up()
        st, status = srv.request("GET", "/api/status")
        check("重启后识别 B 组 4/6 进度",
              status["groups"][1]["copied_count"] == 4
              and status["groups"][1]["state"] == "copying")

        check_all_expected(srv, expected, "断电重启后、续迁前")

        st, resp = srv.request("POST", "/api/migrate/step", {"group": "B"})
        check("续迁只跳过前4块、新迁最后2块",
              st == 200
              and sorted(resp.get("skipped_done", [])) == [6, 7, 8, 9]
              and sorted(resp.get("copied_now", [])) == [10, 11],
              str(resp)[:200])
        check("续迁完成切换", resp.get("switched") is True)

        check_all_expected(srv, expected, "B续迁完成")
        st, resp = srv.request("GET", "/api/verify")
        check("全部 t0..t3 新条带 XOR 正确", resp["ok"],
              str([(c['stripe'], c['ok']) for c in resp['stripes']]))

        st, status = srv.request("GET", "/api/status")
        check("两组完成后 6 个新块自动开放",
              status["new_blocks_unlocked"] is True
              and status["phase"] == "completed")
        new_zero_blocks_check(srv)

        write_read_check(srv, 12, "brand-new-block-12", expected)
        write_read_check(srv, 17, "brand-new-block-17", expected)
        # expected 只跟踪 0..11；删除这两个键避免后面 check_all 误用
        expected.pop(12, None)
        expected.pop(17, None)

        st, resp = srv.request("GET", "/api/verify")
        check("写入新块后 t4/t5 校验仍正确", resp["ok"])
        direct_xor_check(data_root)

        leftovers = list(data_root.glob("disk*/old/*"))
        check("盘上不存在任何旧块残留（本组旧块均已回收）",
              not leftovers, f"{len(leftovers)} 个残留")

        st, disks = srv.request("GET", "/api/disks")
        check("磁盘清单 API 列出四个持久目录",
              st == 200 and len(disks["disks"]) == 4
              and all(d["file_count"] > 0 for d in disks["disks"]))
        srv.stop()
    finally:
        srv.stop()


# ---------------------------------------------------------------------------
# 场景 2：after_parity_before_commit 断电点
# ---------------------------------------------------------------------------

def scenario_crash_after_parity(base: Path) -> None:
    print("\n=== 场景2：新校验写齐后、提交前断电，重启恢复 ===")
    data_root = base / "data2"
    srv = Server(data_root, delay_ms=50, tag="s2")
    try:
        srv.wait_up()
        expected: Dict[int, str] = {}
        for b in (0, 3, 6, 9, 11):
            text = f"paritypoint-{b}-已确认"
            st, _ = srv.request("POST", f"/api/blocks/{b}/write",
                                 {"data": text})
            check(f"场景2 写入块 {b}", st == 200)
            expected[b] = text
        for b in range(12):
            expected.setdefault(b, "")

        st, rep = srv.request("POST", "/api/migrate/step", {"group": "A"})
        check("场景2 A 组迁移完成", st == 200 and rep.get("switched"))

        srv.request("POST", "/api/admin/arm-crash",
                    {"point": "after_parity_before_commit"})
        err_name = srv.request_expect_death(
            "POST", "/api/migrate/step", {"group": "B"})
        rc = srv.wait_exit(code=42)
        check("校验后/提交前断电 rc=42", rc == 42 and err_name != "NO_ERROR",
              f"rc={rc} exc={err_name}")

        state = json.loads(
            (data_root / "state" / "migration_state.json").read_text())
        check("提交标记未写：B 仍为 copying",
              state["groups"]["B"]["state"] == "copying")
        check("但新校验文件已耐久落盘",
              (data_root / "disk4" / "t2_p.bin").exists()
              and (data_root / "disk4" / "t3_p.bin").exists())

        srv.stop()
        srv = Server(data_root, delay_ms=50, tag="s2r")
        srv.wait_up()
        check_all_expected(srv, expected, "场景2重启后")
        st, rep = srv.request("POST", "/api/migrate/step", {"group": "B"})
        check("场景2 续迁/最终对账并切换成功",
              st == 200 and rep.get("switched") is True, str(rep)[:200])
        check_all_expected(srv, expected, "场景2完成后")
        st, resp = srv.request("GET", "/api/verify")
        check("场景2 全部条带校验正确且新块开放",
              resp["ok"] and srv.request("GET", "/api/status")[1][
                  "new_blocks_unlocked"])
        direct_xor_check(data_root)
        srv.stop()
    finally:
        srv.stop()


# ---------------------------------------------------------------------------
# 场景 3：外部 SIGKILL -9（真实强杀，不经过应用断电钩子）
# ---------------------------------------------------------------------------

def scenario_sigkill(base: Path) -> None:
    print("\n=== 场景3：迁移途中 SIGKILL -9 强杀 + 重启续迁 ===")
    data_root = base / "data3"
    srv = Server(data_root, delay_ms=700, tag="s3")
    try:
        srv.wait_up()
        expected = {b: f"sigkill-baseline-{b}" for b in range(12)}
        for b, text in expected.items():
            st, _ = srv.request("POST", f"/api/blocks/{b}/write",
                                 {"data": text})
            if st != 200:
                check(f"场景3 预写块{b}", False, f"status={st}")
        check("场景3 12 块预写完成", True)

        result: Dict[str, Any] = {}

        def run_step():
            try:
                result["resp"] = srv.request(
                    "POST", "/api/migrate/step", {"group": "A"}, timeout=30)
            except Exception as e:  # noqa: BLE001
                result["exc"] = e

        th = threading.Thread(target=run_step)
        th.start()
        srv.wait_status(lambda x: x["groups"][0]["copied_count"] >= 1)

        # 已复制后再确认一笔写入（旧布局落盘，最终对账会带到新条带）
        st, _ = srv.request("POST", "/api/blocks/0/write",
                            {"data": "sigkill-中途确认写入-0"})
        check("强杀前中途写入块0已确认", st == 200)
        expected[0] = "sigkill-中途确认写入-0"

        srv.wait_status(lambda x: x["groups"][0]["copied_count"] >= 2)
        srv.kill9()
        th.join(timeout=5)
        check("SIGKILL 后迁移请求异常终止", "resp" not in result)

        srv.stop()
        srv = Server(data_root, delay_ms=50, tag="s3r")
        srv.wait_up()
        check_all_expected(srv, expected, "SIGKILL重启后")
        st, status = srv.request("GET", "/api/status")
        cc = status["groups"][0]["copied_count"]
        check("重启保留了部分复制进度(1..5/6)", 1 <= cc <= 5, f"copied={cc}")

        st, rep = srv.request("POST", "/api/migrate/step", {"group": "A"})
        check("SIGKILL 后续迁 A 成功",
              st == 200 and rep.get("switched") is True, str(rep)[:200])
        st, rep = srv.request("POST", "/api/migrate/step", {"group": "B"})
        check("随后 B 组也迁移成功", st == 200 and rep.get("switched") is True)
        check_all_expected(srv, expected, "SIGKILL场景全部完成")
        st, resp = srv.request("GET", "/api/verify")
        check("SIGKILL 场景最终校验全部正确", resp["ok"])
        direct_xor_check(data_root)
        srv.stop()
    finally:
        srv.stop()


# ---------------------------------------------------------------------------
# 场景 4：提交后/回收前断电，重启恢复负责补回收并开放新块
# ---------------------------------------------------------------------------

def scenario_crash_after_commit(base: Path) -> None:
    print("\n=== 场景4：切换已提交、旧块回收前断电，重启补回收 ===")
    data_root = base / "data4"
    srv = Server(data_root, delay_ms=0, tag="s4")
    try:
        srv.wait_up()
        expected = {b: f"commitpoint-{b}-已确认" for b in range(12)}
        for b, text in expected.items():
            st, _ = srv.request("POST", f"/api/blocks/{b}/write",
                                 {"data": text})
            if st != 200:
                check(f"场景4 预写块{b}", False)
        check("场景4 12 块预写完成", True)

        st, rep = srv.request("POST", "/api/migrate/step", {"group": "A"})
        check("场景4 A 组迁移完成", st == 200 and rep.get("switched"))

        srv.request("POST", "/api/admin/arm-crash",
                    {"point": "after_commit_before_reclaim"})
        err_name = srv.request_expect_death(
            "POST", "/api/migrate/step", {"group": "B"})
        rc = srv.wait_exit(code=42)
        check("提交后/回收前断电 rc=42", rc == 42 and err_name != "NO_ERROR",
              f"rc={rc} exc={err_name}")

        state = json.loads(
            (data_root / "state" / "migration_state.json").read_text())
        check("提交标记已落盘：B=committed",
              state["groups"]["B"]["state"] == "committed")
        check("断电时 B 旧块尚未来得及回收",
              (data_root / "disk1" / "old" / "s3_d0.bin").exists()
              and (data_root / "disk4" / "old" / "s5_p.bin").exists())

        srv.stop()
        srv = Server(data_root, delay_ms=0, tag="s4r")
        srv.wait_up()
        st, status = srv.request("GET", "/api/status")
        check("重启恢复自动补回收，两组 done 且新块开放",
              status["groups"][1]["state"] == "done"
              and status["new_blocks_unlocked"] is True
              and status["phase"] == "completed",
              f"B={status['groups'][1]['state']}")
        leftovers = list(data_root.glob("disk*/old/*"))
        check("恢复后旧块零残留", not leftovers, f"{len(leftovers)}")
        check_all_expected(srv, expected, "场景4重启恢复后")
        st, resp = srv.request("GET", "/api/verify")
        check("场景4 全部条带校验正确", resp["ok"])
        direct_xor_check(data_root)
        srv.stop()
    finally:
        srv.stop()


# ---------------------------------------------------------------------------
# 场景 5：增量备份标记 / 变化清单
# ---------------------------------------------------------------------------

def backup_query(srv: Server, marker: Optional[str] = None):
    path = "/api/backup/changes"
    if marker is not None:
        path += "?" + urllib.parse.urlencode({"marker": marker})
    return srv.request("GET", path)


def scenario_incremental_backup(base: Path) -> None:
    print("\n=== 场景5：增量备份标记/变化清单（交错写入、扩容、开放、重启） ===")
    data_root = base / "data5"
    srv = Server(data_root, delay_ms=250, tag="s5")
    try:
        srv.wait_up()

        # --- 首次查询：全部可读块 + 同时点标记 ---
        st, q0 = backup_query(srv)
        check("首次查询返回 200 且标记格式正确",
              st == 200 and q0.get("first_query") is True
              and str(q0.get("marker", "")).startswith("v1:"),
              str(q0)[:160])
        check("首次查询列出全部可读块 0..11（新块未开放）",
              q0.get("blocks") == list(range(12)),
              str(q0.get("blocks")))
        m0 = q0["marker"]

        # --- 写回原值也记；每块只列一次 ---
        for payload in ("alpha", "alpha", "beta"):
            b = 0 if payload == "alpha" else 3
            st, _ = srv.request("POST", f"/api/blocks/{b}/write",
                                 {"data": payload})
            check(f"增量场景写入块 {b}", st == 200)
        st, q1 = backup_query(srv, m0)
        check("自标记以来的成功写入按块去重列出 [0,3]",
              st == 200 and q1.get("blocks") == [0, 3],
              f"blocks={q1.get('blocks')}")
        check("写回原值也出现在变化清单（块0改两次、清单仍只列一次）",
              [(c["block"], c["seq"]) for c in q1.get("changes", [])]
              == [(0, 1), (3, 3)],
              str(q1.get("changes"))[:200])
        check("查询返回的 changes 每块首次出现一条",
              [c["block"] for c in q1.get("changes", [])] == [0, 3])
        m1 = q1["marker"]

        st, q1b = backup_query(srv, m1)
        check("用本轮新标记立刻再查，没有新变化",
              st == 200 and q1b.get("blocks") == [] and q1b["marker"] == m1)

        # 纯读取不产生变化记录
        srv.request("GET", "/api/blocks/5")
        srv.request("GET", "/api/blocks/6")
        st, q1c = backup_query(srv, m1)
        check("纯读取不进入变化清单", q1c.get("blocks") == [])

        # 旧标记仍可重复使用（历史流水保留）
        st, q1d = backup_query(srv, m0)
        check("旧标记可重复查询，结果一致", q1d.get("blocks") == [0, 3])

        # --- 扩容搬块不记 ---
        m2 = q1c["marker"]
        st, rep = srv.request("POST", "/api/migrate/step", {"group": "A"})
        check("增量场景 A 组迁移完成", st == 200 and rep.get("switched"))
        st, q2 = backup_query(srv, m2)
        check("A 组扩容搬 6 块后变化清单为空（搬块不记）",
              q2.get("blocks") == [],
              f"blocks={q2.get('blocks')}")
        m3 = q2["marker"]

        # --- 交错：B 组迁移进行中写入 ---
        result: Dict[str, Any] = {}

        def run_step_b():
            try:
                result["resp"] = srv.request(
                    "POST", "/api/migrate/step", {"group": "B"}, timeout=30)
            except Exception as e:  # noqa: BLE001
                result["exc"] = e

        th = threading.Thread(target=run_step_b)
        th.start()
        srv.wait_status(
            lambda x: x["groups"][1]["state"] == "copying"
            and x["groups"][1]["copied_count"] >= 1)
        st, _ = srv.request("POST", "/api/blocks/7/write",
                            {"data": "mid-migration-B7"})
        check("B 组迁移中写入块 7 成功", st == 200)
        th.join(timeout=25)
        check("增量场景 B 组迁移线程正常结束",
              not th.is_alive() and "exc" not in result,
              repr(result.get("exc", "")))
        st, rep = result.get("resp", (None, {}))
        check("B 组迁移完成并切换", st == 200 and rep.get("switched") is True)

        st, q3 = backup_query(srv, m3)
        changed = set(q3.get("blocks", []))
        check("交错清单含迁移中写入的块 7 和新开放的 12..17",
              {7, 12, 13, 14, 15, 16, 17} <= changed,
              f"changed={sorted(changed)}")
        check("清单不含仅因扩容搬块的 6,8,9,10,11",
              not ({6, 8, 9, 10, 11} & changed),
              f"changed={sorted(changed)}")
        open_entries = [c for c in q3.get("changes", [])
                        if c.get("kind") == "open"]
        check("6 个新块各列一次且共用同一条 open 流水序号",
              sorted(c["block"] for c in open_entries)
              == [12, 13, 14, 15, 16, 17]
              and len({c["seq"] for c in open_entries}) == 1,
              str(open_entries)[:240])
        m4 = q3["marker"]

        # --- 重启后旧标记仍可查到已确认写入 ---
        st, _ = srv.request("POST", "/api/blocks/10/write",
                            {"data": "before-restart-10"})
        check("重启前写入块 10 已确认", st == 200)
        srv.stop()
        srv = Server(data_root, delay_ms=0, tag="s5r")
        srv.wait_up()
        st, q4 = backup_query(srv, m4)
        check("重启后用旧标记仍查到已确认写入块 10",
              st == 200 and q4.get("blocks") == [10],
              f"blocks={q4.get('blocks')}")
        m5 = q4["marker"]
        st, q4b = backup_query(srv, m5)
        check("重启后本轮标记再查为空，且标记保持不变",
              q4b.get("blocks") == [] and q4b["marker"] == m5)

        st, _ = srv.request("POST", "/api/blocks/11/write",
                            {"data": "after-restart-11"})
        st, q5 = backup_query(srv, m5)
        check("重启后新写入用重启前的标记仍能查到",
              q5.get("blocks") == [11], f"blocks={q5.get('blocks')}")

        # 重启后首次查询列出 18 个可读块
        st, q6 = backup_query(srv)
        check("开放+重启后首次查询列出全部 18 个可读块",
              q6.get("blocks") == list(range(18)),
              f"count={q6.get('block_count')}")

        # --- 非法标记 ---
        for bad in ("garbage", "v1:zzzzzzzzzzzz:1", "v1:000000000000:1",
                    f"v1:{m0.split(':')[1]}:999999"):
            st, resp = backup_query(srv, bad)
            check(f"非法/越界标记被拒 400：{bad[:22]}", st == 400,
                  str(resp)[:140])

        # --- 网页查询页 ---
        try:
            qs = urllib.parse.urlencode({"marker": m5, "query": "1"})
            with urllib.request.urlopen(
                    f"http://127.0.0.1:{srv.port}/backup?{qs}",
                    timeout=10) as r:
                html = r.read().decode()
            check("增量备份网页 GET /backup 渲染 200 且含变化块 11",
                  r.status == 200 and "增量备份" in html and ">11<" in html)
        except Exception as e:  # noqa: BLE001
            check("增量备份网页渲染", False, repr(e))

        srv.stop()
    finally:
        srv.stop()


def scenario_backup_no_disk_scan() -> None:
    print("\n=== 场景6：增量查询不读盘块（进程内插桩核对） ===")
    import tempfile as _tempfile

    from app.storage import RaidStore

    root = Path(_tempfile.mkdtemp(prefix="raid-journal-"))
    store = RaidStore(root, migrate_delay=0)
    calls = {"n": 0}
    original = store._read_block_file

    def counting(*args, **kwargs):
        calls["n"] += 1
        return original(*args, **kwargs)

    store._read_block_file = counting  # type: ignore[method-assign]
    try:
        q0 = store.backup_changes()
        store.write_block(2, b"journal-x")
        store.write_block(2, b"journal-x")
        calls["n"] = 0
        q1 = store.backup_changes(q0["marker"])
        check("查询变化清单不触发任何盘块读取",
              calls["n"] == 0 and q1["blocks"] == [2],
              f"read_calls={calls['n']} blocks={q1['blocks']}")
        calls["n"] = 0
        q2 = store.backup_changes(q1["marker"])
        check("空结果查询同样不读盘块",
              calls["n"] == 0 and q2["blocks"] == [],
              f"read_calls={calls['n']}")

        # 进程内直接验证流水文件已持久化且可重放
        store2 = RaidStore(root, migrate_delay=0)
        q3 = store2.backup_changes(q0["marker"])
        check("重新实例化（模拟重启）后旧标记重放一致",
              q3["blocks"] == [2] and q3["marker"] == q1["marker"],
              f"blocks={q3['blocks']}")

        # 断电把流水尾行写成半行：重启后应丢弃半行，后续追加仍可解析
        jpath = root / "state" / "change_journal.jsonl"
        with open(jpath, "ab") as f:
            f.write(b'{"seq":999,"kind":"write","block":9')
        store3 = RaidStore(root, migrate_delay=0)
        check("半行尾记录被丢弃，不污染后续读取",
              store3.backup_changes(q0["marker"])["blocks"] == [2])
        m_torn = store3.backup_changes()["marker"]
        store3.write_block(4, b"after-torn-tail")
        store4 = RaidStore(root, migrate_delay=0)
        q4 = store4.backup_changes(m_torn)
        check("半行之后的新记录可正常持久化并重放",
              q4["blocks"] == [4], f"blocks={q4['blocks']}")

        # 崩溃窗口：开放状态已落盘、open 流水还没写，重启应补记
        root2 = Path(_tempfile.mkdtemp(prefix="raid-journal-open-"))
        s_open = RaidStore(root2, migrate_delay=0)
        before = s_open.backup_changes()
        s_open._provision_zero_blocks()
        with s_open._state_lock:
            s_open.state["new_blocks_unlocked"] = True
            s_open.state["phase"] = "completed"
            s_open._save_state()
        # 不重启直接查：可读集合取自流水快照（尚无 open 事件），与标记同一时点
        q_mid = s_open.backup_changes()
        check("可读集合与快照一致：open 流水未写时不提前列出 12..17",
              q_mid["blocks"] == list(range(12))
              and q_mid["readable_blocks"] == list(range(12)),
              f"blocks={q_mid['blocks']}")
        s_open2 = RaidStore(root2, migrate_delay=0)
        q_open = s_open2.backup_changes(before["marker"])
        check("重启补记“新块已开放但 open 流水缺失”的窗口",
              q_open["blocks"] == list(range(12, 18))
              and {c["kind"] for c in q_open["changes"]} == {"open"},
              f"blocks={q_open['blocks']}")
    finally:
        store._read_block_file = original  # type: ignore[method-assign]


# ---------------------------------------------------------------------------
# 场景7：写入与查询交错时，标记推进不丢任何一次成功写入
# ---------------------------------------------------------------------------

def scenario_backup_interleaved(base: Path) -> None:
    print("\n=== 场景7：写入与备份查询高频交错，标记链不丢块 ===")
    data_root = base / "data7"
    srv = Server(data_root, delay_ms=0, tag="s7")
    try:
        srv.wait_up()
        st, q = backup_query(srv)
        marker = q["marker"]
        written: set[int] = set()
        seen: set[int] = set()
        stop = threading.Event()
        errors: list[str] = []
        write_count = [0]

        def writer():
            i = 0
            while not stop.is_set():
                b = i % 12
                st, resp = srv.request(
                    "POST", f"/api/blocks/{b}/write",
                    {"data": f"interleave-{i}-{b}"}, timeout=10)
                if st != 200:
                    errors.append(f"write block {b} -> {st}")
                    return
                written.add(b)
                write_count[0] += 1
                i += 1

        th = threading.Thread(target=writer)
        th.start()
        queries = 0
        deadline = time.time() + 4.0
        while time.time() < deadline:
            st, q = backup_query(srv, marker)
            if st != 200:
                errors.append(f"query -> {st}")
                break
            seen.update(q["blocks"])
            marker = q["marker"]
            queries += 1
        stop.set()
        th.join(timeout=15)
        st, q = backup_query(srv, marker)
        seen.update(q["blocks"])
        marker = q["marker"]

        check("交错期间写入/查询均无错误", not errors, "；".join(errors[:3]))
        check("交错期间完成了多次写入与查询",
              write_count[0] >= 10 and queries >= 3,
              f"writes={write_count[0]} queries={queries}")
        check("所有成功写入的块都在某个标记区间内出现在清单中",
              written <= seen, f"missing={sorted(written - seen)}")
        st, q_empty = backup_query(srv, marker)
        check("终态清单已清空、链式标记可继续使用",
              q_empty["blocks"] == [] and q_empty["marker"] == marker)
        srv.stop()
    finally:
        srv.stop()


# ---------------------------------------------------------------------------
# 主入口
# ---------------------------------------------------------------------------

def main() -> int:
    print(f"Python {sys.version.split()[0]}  ROOT={ROOT}")
    try:
        import flask  # noqa
        print(f"Flask {flask.__version__} from {Path(flask.__file__).parent}")
    except ImportError:
        print("缺少 Flask；请先 pip install -r requirements.txt "
              "或带 PYTHONPATH 指向依赖目录")
        return 2

    base = Path(tempfile.mkdtemp(prefix="raid-selftest-"))
    print(f"自测数据目录：{base}（保留以便检查）")

    scenario_pause_barrier(base)
    scenario_concurrency_and_resume(base)
    scenario_crash_after_parity(base)
    scenario_crash_after_commit(base)
    scenario_sigkill(base)
    scenario_incremental_backup(base)
    scenario_backup_interleaved(base)
    scenario_backup_no_disk_scan()

    print("\n" + "=" * 64)
    print(f"结果：{PASS_COUNT} 通过，{FAIL_COUNT} 失败")
    if FAILURES:
        print("失败项：")
        for f in FAILURES:
            print(f"  - {f}")
        return 1
    print("全部自测通过 ✅")
    return 0


if __name__ == "__main__":
    sys.exit(main())
