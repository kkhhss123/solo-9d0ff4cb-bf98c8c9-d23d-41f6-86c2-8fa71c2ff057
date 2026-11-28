"""
RAID 扩容演练 —— 存储与迁移引擎（与 Web 框架无关）。

四个持久目录（DATA_ROOT 下）：
    disk1/  disk2/  disk3/   三块数据盘（扩容后 disk3 是新加入的数据盘）
    disk4/                  一块专用 XOR 校验盘

条带几何（定长逻辑块，BLOCK_SIZE 字节）：
    初始：12 个逻辑块，按 2 数据 + 1 校验 组成 6 个旧条带 s0..s5，
          只用 disk1/disk2（数据）和 disk4（校验）。
    目标：3 数据 + 1 校验 组成 6 个新条带 t0..t5。
          原 12 块重排进 t0..t3（每批 6 块，共 A/B 两个迁移组）；
          t4/t5 是 6 个全零新块（逻辑块 12..17），全部迁完才开放。

持久化与崩溃安全：
    * 所有块文件 / 状态文件均 “同目录临时文件 + fsync + rename + fsync目录”；
    * 迁移进度 migration_state.json 逐块落盘，重启后从已完成进度续迁；
    * 组切换前在组写锁内按旧盘内容做最终对账，保证已确认写入不丢；
    * 提交标记（committed）原子落盘后才删除旧块，崩溃在回收阶段也可重启补回收。
"""

from __future__ import annotations

import hmac
import hashlib
import json
import os
import re
import shutil
import tempfile
import threading
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

# ---------------------------------------------------------------------------
# 几何常量
# ---------------------------------------------------------------------------

BLOCK_SIZE = 4096
INITIAL_BLOCKS = 12
TOTAL_BLOCKS = 18
NEW_BLOCK_COUNT = TOTAL_BLOCKS - INITIAL_BLOCKS  # 6
MAX_BLOCKS_PER_STEP = 6

OLD_DATA_WIDTH = 2
NEW_DATA_WIDTH = 3

# 每个迁移组恰好 6 个逻辑块 = 3 个旧条带(2+1) = 2 个新条带(3+1)
GROUPS: List[Dict[str, Any]] = [
    {"id": "A", "blocks": list(range(0, 6)),
     "old_stripes": [0, 1, 2], "new_stripes": [0, 1]},
    {"id": "B", "blocks": list(range(6, 12)),
     "old_stripes": [3, 4, 5], "new_stripes": [2, 3]},
]
GROUP_BY_BLOCK: Dict[int, str] = {}
for _g in GROUPS:
    for _b in _g["blocks"]:
        GROUP_BY_BLOCK[_b] = _g["id"]

NEW_ZERO_STRIPES = [4, 5]

CRASH_POINTS = ("after_block", "new_data_before_parity",
                "after_parity_before_commit", "after_commit_before_reclaim")

# 增量备份变更流水：只记录“经 API 成功确认的数据写入”和“新块开放”两类事件。
# 迁移复制/对账/回收都不经过这里，因此扩容搬块不会出现在变更清单里。
JOURNAL_FILENAME = "change_journal.jsonl"
MARKER_PREFIX = "v1:"
MARKER_RE = re.compile(r"^v1:([0-9a-f]{12}):(\d+)$")


# ---------------------------------------------------------------------------
# 异常
# ---------------------------------------------------------------------------

class RaidError(Exception):
    """业务错误基类。"""

    http_status = 400


class InvalidBlock(RaidError):
    http_status = 404


class BlockLocked(RaidError):
    """扩容未完成，新块尚未开放。"""

    http_status = 423


class PayloadTooLarge(RaidError):
    http_status = 413


class MigrationBusy(RaidError):
    http_status = 409


class InvalidMarker(RaidError):
    """增量备份标记格式错误，或不是本阵列当前流水中的有效标记。"""


# ---------------------------------------------------------------------------
# 读写锁：迁移提交需要排他，普通读写共享
# ---------------------------------------------------------------------------

class ReadWriteLock:
    """写者优先的 RW 锁，避免持续读者让提交饿死。"""

    def __init__(self) -> None:
        self._cond = threading.Condition(threading.Lock())
        self._readers = 0
        self._writer = False
        self._writers_waiting = 0

    def read_acquire(self) -> None:
        with self._cond:
            while self._writer or self._writers_waiting > 0:
                self._cond.wait()
            self._readers += 1

    def read_release(self) -> None:
        with self._cond:
            self._readers -= 1
            if self._readers == 0:
                self._cond.notify_all()

    def write_acquire(self) -> None:
        with self._cond:
            self._writers_waiting += 1
            try:
                while self._writer or self._readers > 0:
                    self._cond.wait()
            finally:
                self._writers_waiting -= 1
            self._writer = True

    def write_release(self) -> None:
        with self._cond:
            self._writer = False
            self._cond.notify_all()


# ---------------------------------------------------------------------------
# 小工具
# ---------------------------------------------------------------------------

def _utc_now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def fsync_dir(path: os.PathLike | str) -> None:
    """fsync 目录，保证 rename/unlink 等目录项变更落盘。"""
    flags = os.O_RDONLY
    if hasattr(os, "O_DIRECTORY"):
        flags |= os.O_DIRECTORY
    fd = os.open(str(path), flags)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def atomic_write(path: Path, data: bytes) -> None:
    """同目录临时文件 + fsync + rename，目标文件要么是旧的完整内容要么是新的完整内容。"""
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp_name = tempfile.mkstemp(prefix=".tmp-", dir=str(path.parent))
    tmp_path = Path(tmp_name)
    try:
        with os.fdopen(fd, "wb") as f:
            f.write(data)
            f.flush()
            os.fsync(f.fileno())
        os.replace(tmp_path, path)
        fsync_dir(path.parent)
    except BaseException:
        try:
            tmp_path.unlink()
        except OSError:
            pass
        raise


def xor_blocks(blocks: List[bytes], block_size: int = BLOCK_SIZE) -> bytes:
    """等长块异或。用大整数异或，避免逐字节 Python 循环。"""
    if not blocks:
        return bytes(block_size)
    value = int.from_bytes(blocks[0], "little")
    for blk in blocks[1:]:
        value ^= int.from_bytes(blk, "little")
    return value.to_bytes(block_size, "little")


# ---------------------------------------------------------------------------
# 主存储
# ---------------------------------------------------------------------------

class RaidStore:
    def __init__(self, data_root: os.PathLike | str,
                 block_size: int = BLOCK_SIZE,
                 migrate_delay: float = 0.0) -> None:
        self.root = Path(data_root).resolve()
        self.block_size = block_size
        self.migrate_delay = max(0.0, float(migrate_delay))

        self.state_dir = self.root / "state"
        self.state_path = self.state_dir / "migration_state.json"
        self.arm_path = self.state_dir / "crash_arm.json"
        self.journal_path = self.state_dir / JOURNAL_FILENAME

        self._state_lock = threading.RLock()
        self._step_lock = threading.Lock()
        # 增量变更流水：内存索引 + 追加式 JSONL 持久化。查询只读内存，不扫盘块。
        # 用 RLock：开放新块时要在同一临界区里先落“已开放”状态、再追 open 事件，
        # 让查询永远看到一致的一刻。
        self._journal_lock = threading.RLock()
        self._journal: List[Dict[str, Any]] = []
        self._journal_seq = 0
        self._journal_uid = uuid.uuid4().hex[:12]
        self._open_recorded = False
        self._open_seq: Optional[int] = None
        self._stripe_locks: Dict[Tuple[str, int], threading.Lock] = {}
        self._stripe_locks_guard = threading.Lock()
        self._group_rw: Dict[str, ReadWriteLock] = {
            g["id"]: ReadWriteLock() for g in GROUPS
        }
        self._group_rw["C"] = ReadWriteLock()  # 新块 12..17

        self.crash_arm: Optional[Dict[str, Any]] = None
        self.state: Dict[str, Any] = {}

        # 确定性“迁移中”栅栏：复制完组内第 pause_after 块后阻塞迁移线程，
        # 直到 resume 或超时；期间 HTTP 其他请求/其他组读写照常。
        self._pause_after: Optional[int] = None
        self._pause_event: Optional[threading.Event] = None
        self.paused: bool = False

        self._initialize()

    # ---------------- 路径几何 ----------------

    def disk_dir(self, disk_index: int) -> Path:
        """disk_index: 1..4。"""
        return self.root / f"disk{disk_index}"

    def old_data_path(self, stripe: int, role: int) -> Path:
        # role 0 -> disk1(d0)，role 1 -> disk2(d1)
        return self.disk_dir(role + 1) / "old" / f"s{stripe}_d{role}.bin"

    def old_parity_path(self, stripe: int) -> Path:
        return self.disk_dir(4) / "old" / f"s{stripe}_p.bin"

    def new_data_path(self, stripe: int, role: int) -> Path:
        # role 0 -> disk1，role 1 -> disk2，role 2 -> disk3
        return self.disk_dir(role + 1) / f"t{stripe}_d{role}.bin"

    def new_parity_path(self, stripe: int) -> Path:
        return self.disk_dir(4) / f"t{stripe}_p.bin"

    def group_of_block(self, n: int) -> str:
        if n in GROUP_BY_BLOCK:
            return GROUP_BY_BLOCK[n]
        return "C"

    def uses_new_layout(self, group_id: str) -> bool:
        if group_id == "C":
            return True
        with self._state_lock:
            return self.state["groups"][group_id]["state"] in ("committed", "done")

    def locate_block(self, n: int) -> Dict[str, Any]:
        """返回逻辑块当前对应的物理位置（供网页展示）。"""
        self._validate_block_number(n)
        gid = self.group_of_block(n)
        new_layout = self.uses_new_layout(gid)
        if new_layout:
            t, j = divmod(n, NEW_DATA_WIDTH)
            return {
                "layout": "new", "group": gid, "stripe": t, "role": j,
                "data_path": str(self.new_data_path(t, j)),
                "parity_path": str(self.new_parity_path(t)),
                "data_disk": f"disk{j + 1}", "parity_disk": "disk4",
            }
        s, role = divmod(n, OLD_DATA_WIDTH)
        return {
            "layout": "old", "group": gid, "stripe": s, "role": role,
            "data_path": str(self.old_data_path(s, role)),
            "parity_path": str(self.old_parity_path(s)),
            "data_disk": f"disk{role + 1}", "parity_disk": "disk4",
        }

    # ---------------- 初始化 / 恢复 ----------------

    def _initialize(self) -> None:
        for i in range(1, 5):
            self.disk_dir(i).mkdir(parents=True, exist_ok=True)
            (self.disk_dir(i) / "old").mkdir(parents=True, exist_ok=True)
        self.state_dir.mkdir(parents=True, exist_ok=True)

        self._cleanup_temp_files()
        self._load_crash_arm()
        self._load_journal()

        if self.state_path.exists():
            with open(self.state_path, "r", encoding="utf-8") as f:
                self.state = json.load(f)
            self._recover()
        else:
            self.state = self._initial_state()
            self._create_initial_array()
            self._save_state()

    def _initial_state(self) -> Dict[str, Any]:
        return {
            "version": 1,
            "block_size": self.block_size,
            "created_at": _utc_now(),
            "phase": "ready",  # ready | migrating | completed
            "max_blocks_per_step": MAX_BLOCKS_PER_STEP,
            "initial_logical_blocks": INITIAL_BLOCKS,
            "total_logical_blocks": TOTAL_BLOCKS,
            "groups": {
                g["id"]: {
                    "state": "pending",  # pending | copying | committed | done
                    "copied": [False] * len(g["blocks"]),
                }
                for g in GROUPS
            },
            "new_blocks_unlocked": False,
        }

    def _create_initial_array(self) -> None:
        """建立 6 个旧 2+1 条带，12 个逻辑块初始全零，校验也为零。"""
        zero_data = bytes(self.block_size)
        zero_parity = bytes(self.block_size)
        for s in range(INITIAL_BLOCKS // OLD_DATA_WIDTH):  # 0..5
            atomic_write(self.old_data_path(s, 0), zero_data)
            atomic_write(self.old_data_path(s, 1), zero_data)
            atomic_write(self.old_parity_path(s), zero_parity)

    def _cleanup_temp_files(self) -> None:
        """清理崩溃残留的 .tmp-* 文件（rename 协议下不会影响已提交文件）。"""
        for i in range(1, 5):
            for folder in (self.disk_dir(i), self.disk_dir(i) / "old"):
                if not folder.exists():
                    continue
                for p in folder.glob(".tmp-*"):
                    try:
                        p.unlink()
                    except OSError:
                        pass

    def _save_state(self) -> None:
        """调用方一般已持有 _state_lock；原子写整个状态文件。"""
        payload = json.dumps(self.state, ensure_ascii=False, indent=2)
        atomic_write(self.state_path, payload.encode("utf-8"))

    def _recover(self) -> None:
        """重启恢复：补完 已提交但未回收 / 全部完成但未开放新块 两个窗口。"""
        changed = False
        for gdef in GROUPS:
            gid = gdef["id"]
            gs = self.state["groups"][gid]
            if gs.get("state") == "committed":
                self._reclaim_old_files(gdef)
                gs["state"] = "done"
                gs["recovered_at"] = _utc_now()
                changed = True
        if all(self.state["groups"][g["id"]]["state"] == "done" for g in GROUPS):
            if not self.state.get("new_blocks_unlocked"):
                self._provision_zero_blocks()
                self.state["new_blocks_unlocked"] = True
                self.state["phase"] = "completed"
                self.state["completed_at"] = _utc_now()
                changed = True
        if changed:
            with self._state_lock:
                self._save_state()
        # 启动后补记 open 事件（例如上次恰在“开放状态已落盘、流水未写”的窗口断电）
        self._sync_open_record()

    def _provision_zero_blocks(self) -> None:
        """创建 t4/t5：6 个全零新块 + 全零异或校验。"""
        zero = bytes(self.block_size)
        for t in NEW_ZERO_STRIPES:
            for j in range(NEW_DATA_WIDTH):
                p = self.new_data_path(t, j)
                if not p.exists():
                    atomic_write(p, zero)
            pp = self.new_parity_path(t)
            if not pp.exists():
                atomic_write(pp, zero)

    # ---------------- 增量备份变更流水 ----------------
    #
    # 只记两类事件：
    #   write  —— 经 write_block() 成功确认（数据+XOR 已 fsync）的逻辑块写入，
    #             写回原值同样记一条；
    #   open   —— 6 个新块 12..17 首次开放读写。
    # 迁移的复制、最终对账、重算校验、旧块回收都不经过这里，所以“扩容搬块不记”。
    #
    # 持久化是追加式 JSONL，每条 append 后 fsync；标记 = v1:<流水uid>:<序号>。
    # 查询只读内存流水（初始化时一次性载入），不扫任何盘块。

    def _journal_append_line(self, obj: Dict[str, Any]) -> None:
        """在 _journal_lock 内追加一行并 fsync（调用方负责加锁与 seq 赋值）。"""
        line = json.dumps(obj, ensure_ascii=False, separators=(",", ":")) + "\n"
        created = not self.journal_path.exists()
        with open(self.journal_path, "ab") as f:
            f.write(line.encode("utf-8"))
            f.flush()
            os.fsync(f.fileno())
        if created:
            fsync_dir(self.state_dir)

    def _load_journal(self) -> None:
        """启动时载入变更流水；跳过崩溃留下的半行/坏行。"""
        uid: Optional[str] = None
        records: List[Dict[str, Any]] = []
        trailing_partial = False
        if self.journal_path.exists():
            try:
                raw = self.journal_path.read_bytes()
            except OSError:
                raw = b""
            trailing_partial = bool(raw) and not raw.endswith(b"\n")
            for line in raw.split(b"\n"):
                if not line.strip():
                    continue
                try:
                    rec = json.loads(line.decode("utf-8"))
                except (UnicodeDecodeError, json.JSONDecodeError):
                    continue  # 只可能是断电时写到一半的尾行
                if not isinstance(rec, dict):
                    continue
                if rec.get("kind") == "journal_header":
                    u = rec.get("uid")
                    if isinstance(u, str) and re.fullmatch(r"[0-9a-f]{12}", u):
                        uid = u
                    continue
                seq = rec.get("seq")
                if isinstance(seq, int) and seq > 0:
                    records.append(rec)
            if trailing_partial:
                # 半行若原样保留，下一次 append 会与它粘连成一条坏行，
                # 连累后面的新记录；这里直接截到最后一个完整换行。
                cut = raw.rfind(b"\n") + 1
                try:
                    with open(self.journal_path, "r+b") as f:
                        f.truncate(cut)
                        f.flush()
                        os.fsync(f.fileno())
                except OSError:
                    pass
        if uid is None:
            uid = uuid.uuid4().hex[:12]
            self._journal_append_line({
                "kind": "journal_header", "uid": uid,
                "created_at": _utc_now(),
            })
        records.sort(key=lambda r: r["seq"])
        # 同序号重复（理论上不会出现）保留先出现者
        dedup: List[Dict[str, Any]] = []
        seen = set()
        for rec in records:
            if rec["seq"] in seen:
                continue
            seen.add(rec["seq"])
            dedup.append(rec)
        self._journal = dedup
        self._journal_seq = dedup[-1]["seq"] if dedup else 0
        self._journal_uid = uid
        self._open_recorded = any(r.get("kind") == "open" for r in dedup)
        self._open_seq = next(
            (r["seq"] for r in dedup if r.get("kind") == "open"), None)

    def _append_change(self, record: Dict[str, Any]) -> Dict[str, Any]:
        with self._journal_lock:
            self._journal_seq += 1
            rec = {"seq": self._journal_seq, "ts": _utc_now(), **record}
            self._journal_append_line(rec)
            self._journal.append(rec)
            return dict(rec)

    def _record_write(self, n: int, padded: bytes, payload_len: int) -> None:
        """在已确认写入返回前调用：写流水并 fsync。"""
        self._append_change({
            "kind": "write",
            "block": n,
            "bytes": payload_len,
            "sha256": self._sha256(padded),
        })

    def _sync_open_record(self) -> None:
        """新块已开放但流水里还没有 open 事件时补记（含崩溃在两步之间的情况）。"""
        with self._state_lock:
            unlocked = bool(self.state.get("new_blocks_unlocked"))
        if not unlocked:
            return
        with self._journal_lock:
            self._sync_open_record_locked()

    @staticmethod
    def _make_marker(uid: str, seq: int) -> str:
        return f"{MARKER_PREFIX}{uid}:{seq}"

    def _parse_marker(self, marker: str) -> int:
        text = (marker or "").strip()
        m = MARKER_RE.fullmatch(text)
        if not m:
            raise InvalidMarker(
                "标记格式应为 v1:<12位流水ID>:<序号>，或留空做首次查询")
        uid, seq_text = m.group(1), m.group(2)
        with self._journal_lock:
            current_uid = self._journal_uid
            head_seq = self._journal_seq
        if uid != current_uid:
            raise InvalidMarker("该标记不属于当前阵列的变更流水（流水ID不一致）")
        seq = int(seq_text)
        if seq > head_seq:
            raise InvalidMarker(
                f"标记序号 {seq} 超过当前流水尾 {head_seq}，不是本阵列已发出的标记")
        return seq

    def backup_changes(self, marker: Optional[str] = None) -> Dict[str, Any]:
        """增量备份查询：返回自标记以来成功写入/新开放的逻辑块（每块只列一次）。

        清单与新标记在同一个流水锁内取样，属于同一时点；查询不读盘块。
        首次查询（marker 为空）返回全部可读块。
        """
        first = not (marker or "").strip()
        prev_seq = 0 if first else self._parse_marker(marker or "")

        with self._journal_lock:
            snapshot_seq = self._journal_seq
            uid = self._journal_uid
            records = [dict(r) for r in self._journal
                       if prev_seq < r["seq"] <= snapshot_seq]
            # 可读集合也从同一流水快照推导：open 事件在快照内才算 12..17 已开放，
            # 避免与清单/新标记之间出现时点缝隙。
            open_seq = self._open_seq
            unlocked = open_seq is not None and open_seq <= snapshot_seq

        readable = list(range(INITIAL_BLOCKS + (NEW_BLOCK_COUNT if unlocked else 0)))
        new_marker = self._make_marker(uid, snapshot_seq)

        if first:
            return {
                "ok": True,
                "first_query": True,
                "previous_marker": None,
                "marker": new_marker,
                "snapshot_seq": snapshot_seq,
                "blocks": readable,
                "block_count": len(readable),
                "changes": [],
                "readable_blocks": readable,
            }

        # 每块只保留第一次使其进入清单的事件
        picked: Dict[int, Dict[str, Any]] = {}
        for rec in records:  # 已按 seq 升序
            if rec.get("kind") == "write":
                b = rec.get("block")
                candidates = [b] if isinstance(b, int) else []
            elif rec.get("kind") == "open":
                candidates = [b for b in rec.get("blocks", [])
                              if isinstance(b, int)]
            else:
                candidates = []
            for b in candidates:
                if b in picked:
                    continue
                picked[b] = {
                    "block": b,
                    "kind": rec.get("kind"),
                    "seq": rec.get("seq"),
                    "ts": rec.get("ts"),
                }
                if rec.get("kind") == "write":
                    picked[b]["bytes"] = rec.get("bytes")
                    picked[b]["sha256"] = rec.get("sha256")
        changes = [picked[b] for b in sorted(picked)]
        return {
            "ok": True,
            "first_query": False,
            "previous_marker": marker,
            "marker": new_marker,
            "snapshot_seq": snapshot_seq,
            "blocks": sorted(picked),
            "block_count": len(picked),
            "changes": changes,
            "readable_blocks": readable,
        }


    # ---------------- 崩溃注入 ----------------

    def _load_crash_arm(self) -> None:
        if not self.arm_path.exists():
            self.crash_arm = None
            return
        try:
            arm = json.loads(self.arm_path.read_text(encoding="utf-8"))
            if arm.get("point") not in CRASH_POINTS:
                raise ValueError("bad point")
            if arm["point"] == "after_block":
                n = int(arm.get("n"))
                if not 1 <= n <= MAX_BLOCKS_PER_STEP:
                    raise ValueError("bad n")
                arm["n"] = n
            self.crash_arm = arm
        except (OSError, ValueError, KeyError, json.JSONDecodeError):
            # 武装文件损坏不应阻止启动
            self.crash_arm = None
            try:
                self.arm_path.unlink()
                fsync_dir(self.state_dir)
            except OSError:
                pass

    def arm_crash(self, point: str, n: Optional[int] = None) -> Dict[str, Any]:
        if point not in CRASH_POINTS:
            raise RaidError(f"未知断电点: {point}")
        arm: Dict[str, Any] = {"point": point, "armed_at": _utc_now()}
        if point == "after_block":
            if n is None or not 1 <= int(n) <= MAX_BLOCKS_PER_STEP:
                raise RaidError("after_block 需要 1..6 的 n")
            arm["n"] = int(n)
        payload = json.dumps(arm, ensure_ascii=False, indent=2).encode("utf-8")
        with self._state_lock:
            atomic_write(self.arm_path, payload)
            self.crash_arm = arm
        return arm

    def disarm_crash(self) -> None:
        with self._state_lock:
            self.crash_arm = None
            try:
                self.arm_path.unlink()
            except FileNotFoundError:
                pass
            try:
                fsync_dir(self.state_dir)
            except OSError:
                pass

    def _maybe_crash(self, point: str, n: Optional[int] = None) -> None:
        arm = self.crash_arm
        if not arm or arm.get("point") != point:
            return
        if point == "after_block" and arm.get("n") != n:
            return
        # 一次性武装：先持久删除武装文件，再立即硬退出（模拟断电，不做任何清理）
        try:
            self.arm_path.unlink()
            fsync_dir(self.state_dir)
        except OSError:
            pass
        self.crash_arm = None
        os._exit(42)

    def immediate_power_cut(self) -> None:
        """红色按钮：立刻杀死本进程，由重启策略/测试脚本重新拉起。"""
        os._exit(43)

    # ---------------- 迁移暂停栅栏（确定性演示/测试） ----------------

    def arm_pause(self, after: int) -> Dict[str, Any]:
        after = int(after)
        if not 1 <= after <= MAX_BLOCKS_PER_STEP:
            raise RaidError(f"after 必须是 1..{MAX_BLOCKS_PER_STEP}")
        self._pause_after = after
        self._pause_event = threading.Event()
        self.paused = False
        return {"pause_after": after}

    def resume_pause(self) -> Dict[str, Any]:
        ev = self._pause_event
        self._pause_after = None
        self._pause_event = None
        self.paused = False
        if ev is not None:
            ev.set()
        return {"resumed": True}

    def _wait_at_pause_barrier(self, idx1: int) -> None:
        ev = self._pause_event
        if ev is None or self._pause_after != idx1:
            return
        self.paused = True
        try:
            ev.wait(timeout=120)  # 安全超时，避免永久挂住迁移
        finally:
            self.paused = False
            self._pause_after = None
            self._pause_event = None

    # ---------------- 读 / 写 ----------------

    def _validate_block_number(self, n: int) -> None:
        if not isinstance(n, int) or not 0 <= n < TOTAL_BLOCKS:
            raise InvalidBlock(f"块号必须是 0..{TOTAL_BLOCKS - 1} 的整数")

    def _check_new_block_unlocked(self, n: int) -> None:
        if n >= INITIAL_BLOCKS and not self.state.get("new_blocks_unlocked"):
            done = sum(
                1 for g in GROUPS
                if self.state["groups"][g["id"]]["state"] == "done"
            )
            raise BlockLocked(
                f"块 {n} 属于扩容后的 6 个新块，全部条带迁移完成后才开放"
                f"（当前完成组 {done}/{len(GROUPS)}）"
            )

    def _stripe_lock(self, key: Tuple[str, int]) -> threading.Lock:
        with self._stripe_locks_guard:
            lk = self._stripe_locks.get(key)
            if lk is None:
                lk = threading.Lock()
                self._stripe_locks[key] = lk
            return lk

    @staticmethod
    def _read_block_file(path: Path, block_size: int,
                         missing_as_zero: bool = True) -> bytes:
        try:
            with open(path, "rb") as f:
                data = f.read()
        except FileNotFoundError:
            if missing_as_zero:
                return bytes(block_size)
            raise
        if len(data) < block_size:
            data = data + bytes(block_size - len(data))
        elif len(data) > block_size:
            data = data[:block_size]
        return data

    def read_block(self, n: int) -> bytes:
        self._validate_block_number(n)
        with self._state_lock:
            self._check_new_block_unlocked(n)
        gid = self.group_of_block(n)
        rw = self._group_rw[gid]
        rw.read_acquire()
        try:
            if self.uses_new_layout(gid):
                t, j = divmod(n, NEW_DATA_WIDTH)
                path = self.new_data_path(t, j)
            else:
                s, role = divmod(n, OLD_DATA_WIDTH)
                path = self.old_data_path(s, role)
            return self._read_block_file(path, self.block_size)
        finally:
            rw.read_release()

    def write_block(self, n: int, payload: bytes) -> Dict[str, Any]:
        self._validate_block_number(n)
        if not isinstance(payload, (bytes, bytearray)):
            raise RaidError("payload 必须是 bytes")
        if len(payload) > self.block_size:
            raise PayloadTooLarge(
                f"写入 {len(payload)} 字节超过定长块 {self.block_size} 字节")
        with self._state_lock:
            self._check_new_block_unlocked(n)
        data = bytes(payload) + bytes(self.block_size - len(payload))

        gid = self.group_of_block(n)
        rw = self._group_rw[gid]
        rw.read_acquire()  # 与迁移提交互斥；与其他组完全并行
        try:
            if self.uses_new_layout(gid):
                t, j = divmod(n, NEW_DATA_WIDTH)
                with self._stripe_lock(("new", t)):
                    atomic_write(self.new_data_path(t, j), data)
                    stripes = [
                        self._read_block_file(self.new_data_path(t, k),
                                             self.block_size)
                        for k in range(NEW_DATA_WIDTH)
                    ]
                    parity = xor_blocks(stripes, self.block_size)
                    atomic_write(self.new_parity_path(t), parity)
                # 数据+XOR 均 fsync 后才记增量流水，记完才向调用方确认成功
                self._record_write(n, data, len(payload))
                return {"layout": "new", "stripe": t, "role": j,
                        "bytes": len(payload)}

            s, role = divmod(n, OLD_DATA_WIDTH)
            with self._stripe_lock(("old", s)):
                atomic_write(self.old_data_path(s, role), data)
                d0 = self._read_block_file(self.old_data_path(s, 0),
                                           self.block_size)
                d1 = self._read_block_file(self.old_data_path(s, 1),
                                           self.block_size)
                parity = xor_blocks([d0, d1], self.block_size)
                atomic_write(self.old_parity_path(s), parity)
            self._record_write(n, data, len(payload))
            return {"layout": "old", "stripe": s, "role": role,
                    "bytes": len(payload)}
        finally:
            rw.read_release()

    # ---------------- 迁移 ----------------

    def _find_group(self, group_id: Optional[str]) -> Tuple[Dict[str, Any], Dict[str, Any]]:
        if group_id is not None:
            for g in GROUPS:
                if g["id"] == group_id:
                    return g, self.state["groups"][g["id"]]
            raise RaidError(f"没有迁移组 {group_id}（可选 A/B）")
        for g in GROUPS:
            if self.state["groups"][g["id"]]["state"] != "done":
                return g, self.state["groups"][g["id"]]
        return GROUPS[-1], self.state["groups"][GROUPS[-1]["id"]]

    def migrate_step(self, group_id: Optional[str] = None) -> Dict[str, Any]:
        """执行一个迁移步：最多搬 MAX_BLOCKS_PER_STEP 个块并完成该组切换/回收。"""
        if not self._step_lock.acquire(blocking=False):
            raise MigrationBusy("已有一个迁移步骤在执行")
        report: Dict[str, Any] = {
            "max_blocks_per_step": MAX_BLOCKS_PER_STEP,
            "copied_now": [], "skipped_done": [],
            "switched": False, "reclaimed_files": [],
        }
        try:
            with self._state_lock:
                gdef, gs = self._find_group(group_id)
                gid = gdef["id"]
                report["group"] = gid
                if gs["state"] == "done":
                    report["already_done"] = True
                    return report
                if gs["state"] == "pending":
                    gs["state"] = "copying"
                    gs["started_at"] = _utc_now()
                    self.state["phase"] = "migrating"
                    self._save_state()

            blocks: List[int] = gdef["blocks"]
            copied_flags: List[bool] = gs["copied"]

            # 1) 逐块搬迁 + 逐块检查点（每步最多 6 块）
            migrated_this_step = 0
            for idx, b in enumerate(blocks):
                if copied_flags[idx]:
                    report["skipped_done"].append(b)
                    continue
                if migrated_this_step >= MAX_BLOCKS_PER_STEP:
                    report["cap_reached"] = True
                    break
                self._copy_one_block(gdef, idx, b)
                migrated_this_step += 1
                report["copied_now"].append(b)

                if self.migrate_delay:
                    time.sleep(self.migrate_delay)
                # 确定性暂停栅栏（若武装）
                self._wait_at_pause_barrier(idx + 1)
                # 断电点：第 n 块刚写完检查点之后
                self._maybe_crash("after_block", n=idx + 1)

            with self._state_lock:
                all_copied = all(self.state["groups"][gid]["copied"])
            report["all_copied"] = all_copied

            # 2) 6 块齐了才允许切换
            if all_copied:
                self._finalize_group(gdef, report)
            return report
        finally:
            self._step_lock.release()

    def _copy_one_block(self, gdef: Dict[str, Any], idx: int, b: int) -> None:
        old_s, old_role = divmod(b, OLD_DATA_WIDTH)
        new_t, new_role = divmod(b, NEW_DATA_WIDTH)
        with self._stripe_lock(("old", old_s)):
            data = self._read_block_file(
                self.old_data_path(old_s, old_role), self.block_size)
            # 直接写目标新位置（提交前映射仍指向旧位置，半成品文件不会被读）
            atomic_write(self.new_data_path(new_t, new_role), data)
        with self._state_lock:
            self.state["groups"][gdef["id"]]["copied"][idx] = True
            self._save_state()

    def _finalize_group(self, gdef: Dict[str, Any],
                        report: Dict[str, Any]) -> None:
        gid = gdef["id"]
        rw = self._group_rw[gid]
        rw.write_acquire()  # 等本组所有在途读写结束，并挡住新读写
        try:
            with self._state_lock:
                gs = self.state["groups"][gid]
                if gs["state"] in ("committed", "done"):
                    report["already_committed"] = True
                    removed = self._reclaim_old_files(gdef)
                    report["reclaimed_files"] = removed
                    if gs["state"] == "committed":
                        gs["state"] = "done"
                        self._save_state()
                    self._maybe_finish_expansion()
                    return

            # 2a) 锁内最终对账：旧盘是已确认写入的唯一真相，全部刷新到新文件，
            #     这样“已复制后又被在线改写”的块也不会丢更新。
            for b in gdef["blocks"]:
                old_s, old_role = divmod(b, OLD_DATA_WIDTH)
                new_t, new_role = divmod(b, NEW_DATA_WIDTH)
                data = self._read_block_file(
                    self.old_data_path(old_s, old_role), self.block_size)
                atomic_write(self.new_data_path(new_t, new_role), data)

            self._maybe_crash("new_data_before_parity")

            # 2b) 按最新数据重算两条新 3+1 条带的校验
            for t in gdef["new_stripes"]:
                ds = [
                    self._read_block_file(self.new_data_path(t, j),
                                         self.block_size)
                    for j in range(NEW_DATA_WIDTH)
                ]
                atomic_write(self.new_parity_path(t),
                             xor_blocks(ds, self.block_size))

            self._maybe_crash("after_parity_before_commit")

            # 2c) 原子提交切换点：此后读写全部走新条带
            with self._state_lock:
                gs = self.state["groups"][gid]
                gs["state"] = "committed"
                gs["committed_at"] = _utc_now()
                self._save_state()
            report["switched"] = True

            self._maybe_crash("after_commit_before_reclaim")

            # 2d) 回收本组旧条带文件
            removed = self._reclaim_old_files(gdef)
            report["reclaimed_files"] = removed
            with self._state_lock:
                gs = self.state["groups"][gid]
                gs["state"] = "done"
                gs["reclaimed_at"] = _utc_now()
                gs["reclaimed_files"] = removed
                self._save_state()

            self._maybe_finish_expansion()
        finally:
            rw.write_release()

    def _reclaim_old_files(self, gdef: Dict[str, Any]) -> List[str]:
        """删除本组 3 个旧条带在 disk1/disk2/disk4 上的全部旧块。幂等。"""
        removed: List[str] = []
        old_dirs = set()
        for s in gdef["old_stripes"]:
            targets = [self.old_data_path(s, 0),
                       self.old_data_path(s, 1),
                       self.old_parity_path(s)]
            for p in targets:
                try:
                    rel = str(p.relative_to(self.root))
                except ValueError:
                    rel = str(p)
                try:
                    p.unlink()
                    removed.append(rel)
                except FileNotFoundError:
                    pass
                old_dirs.add(p.parent)
        for d in old_dirs:
            try:
                fsync_dir(d)
            except OSError:
                pass
            try:
                d.rmdir()  # 空了就删掉 old/ 目录；非空（别组还在迁）则保留
                fsync_dir(d.parent)
            except OSError:
                pass
        return removed

    def _maybe_finish_expansion(self) -> bool:
        with self._state_lock:
            all_done = all(
                self.state["groups"][g["id"]]["state"] == "done" for g in GROUPS)
            if not all_done or self.state.get("new_blocks_unlocked"):
                return False
        # 先备好 6 个全零新块和零校验，再在同一个流水锁临界区里
        # “落开放状态 → 追 open 事件”：查询要么看到开放前的清单，
        # 要么看到“已开放且 12..17 出现在清单中”，不会看到半截。
        self._provision_zero_blocks()
        with self._journal_lock:
            with self._state_lock:
                self.state["new_blocks_unlocked"] = True
                self.state["phase"] = "completed"
                self.state["completed_at"] = _utc_now()
                self._save_state()
            # 6 个新块开放这一刻写入增量流水（每个新块只列一次）
            self._sync_open_record_locked()
        return True

    def _sync_open_record_locked(self) -> None:
        """调用方已持有 _journal_lock：若已开放而流水缺 open 事件则补写。"""
        with self._state_lock:
            unlocked = bool(self.state.get("new_blocks_unlocked"))
        if not unlocked or self._open_recorded:
            return
        self._journal_seq += 1
        rec = {
            "seq": self._journal_seq,
            "ts": _utc_now(),
            "kind": "open",
            "blocks": [INITIAL_BLOCKS + i for i in range(NEW_BLOCK_COUNT)],
        }
        self._journal_append_line(rec)
        self._journal.append(rec)
        self._open_recorded = True
        self._open_seq = rec["seq"]

    # ---------------- 状态 / 核对 / 磁盘清单 ----------------

    def status(self) -> Dict[str, Any]:
        with self._state_lock:
            state = json.loads(json.dumps(self.state))  # 深拷贝
        with self._journal_lock:
            journal_seq = self._journal_seq
            journal_marker = self._make_marker(self._journal_uid, journal_seq)
            journal_events = len(self._journal)
        groups = []
        done_groups = 0
        copied_total = 0
        for gdef in GROUPS:
            gs = state["groups"][gdef["id"]]
            cc = sum(1 for x in gs["copied"] if x)
            copied_total += cc
            if gs["state"] == "done":
                done_groups += 1
            groups.append({
                "id": gdef["id"],
                "blocks": gdef["blocks"],
                "old_stripes": gdef["old_stripes"],
                "new_stripes": gdef["new_stripes"],
                "state": gs["state"],
                "copied": gs["copied"],
                "copied_count": cc,
                "block_count": len(gdef["blocks"]),
            })
        return {
            "pid": os.getpid(),
            "block_size": self.block_size,
            "initial_logical_blocks": INITIAL_BLOCKS,
            "total_logical_blocks": TOTAL_BLOCKS,
            "new_block_count": NEW_BLOCK_COUNT,
            "max_blocks_per_step": MAX_BLOCKS_PER_STEP,
            "phase": state.get("phase"),
            "new_blocks_unlocked": bool(state.get("new_blocks_unlocked")),
            "done_groups": done_groups,
            "group_count": len(GROUPS),
            "copied_total": copied_total,
            "migration_blocks": INITIAL_BLOCKS,
            "groups": groups,
            "crash_arm": self.crash_arm,
            "paused": bool(self.paused),
            "pause_after": self._pause_after,
            "data_root": str(self.root),
            "change_journal": {
                "marker": journal_marker,
                "seq": journal_seq,
                "events": journal_events,
                "path": str(self.journal_path),
            },
        }

    def _file_info(self, path: Path) -> Dict[str, Any]:
        exists = path.exists() and path.is_file()
        size = path.stat().st_size if exists else None
        return {
            "path": str(path),
            "relative_path": str(path.relative_to(self.root))
            if self._is_relative(path, self.root) else str(path),
            "exists": exists,
            "size": size,
            "size_ok": size == self.block_size,
        }

    @staticmethod
    def _is_relative(path: Path, root: Path) -> bool:
        try:
            path.relative_to(root)
            return True
        except ValueError:
            return False

    def _check_stripe(self, layout: str, stripe: int,
                      logical_blocks: List[int]) -> Dict[str, Any]:
        if layout == "old":
            data_paths = [self.old_data_path(stripe, j)
                          for j in range(OLD_DATA_WIDTH)]
            parity_path = self.old_parity_path(stripe)
            width = OLD_DATA_WIDTH
        else:
            data_paths = [self.new_data_path(stripe, j)
                          for j in range(NEW_DATA_WIDTH)]
            parity_path = self.new_parity_path(stripe)
            width = NEW_DATA_WIDTH

        infos = [self._file_info(p) for p in data_paths]
        pinfo = self._file_info(parity_path)
        all_present = all(i["exists"] and i["size_ok"] for i in infos) \
            and pinfo["exists"] and pinfo["size_ok"]

        data_bytes = [self._read_block_file(p, self.block_size)
                      for p in data_paths]
        expected = xor_blocks(data_bytes, self.block_size)
        actual = self._read_block_file(parity_path, self.block_size,
                                      missing_as_zero=True)
        parity_ok = hmac.compare_digest(expected, actual)
        ok = bool(all_present and parity_ok)

        return {
            "layout": layout,
            "stripe": stripe,
            "width": width,
            "logical_blocks": logical_blocks,
            "data_files": infos,
            "parity_file": pinfo,
            "all_files_present": all_present,
            "xor_ok": parity_ok,
            "ok": ok,
            "parity_sha256": self._sha256(actual),
            "parity_hex_head": actual[:32].hex(),
            "expected_parity_sha256": self._sha256(expected),
        }

    @staticmethod
    def _sha256(data: bytes) -> str:
        import hashlib
        return hashlib.sha256(data).hexdigest()

    def verify(self) -> Dict[str, Any]:
        """按当前映射核对所有应在线的条带（直接读盘上文件重算 XOR）。"""
        checks: List[Dict[str, Any]] = []
        with self._state_lock:
            unlocked = bool(self.state.get("new_blocks_unlocked"))
        for gdef in GROUPS:
            new_layout = self.uses_new_layout(gdef["id"])
            if new_layout:
                for t in gdef["new_stripes"]:
                    checks.append(self._check_stripe(
                        "new", t, [3 * t + j for j in range(3)]))
            else:
                for s in gdef["old_stripes"]:
                    checks.append(self._check_stripe(
                        "old", s, [2 * s, 2 * s + 1]))
        if unlocked:
            for t in NEW_ZERO_STRIPES:
                checks.append(self._check_stripe(
                    "new", t, [3 * t + j for j in range(3)]))
        return {
            "ok": all(c["ok"] for c in checks),
            "checked_at": _utc_now(),
            "stripes": checks,
        }

    def parity_detail(self, layout: str, stripe: int) -> Dict[str, Any]:
        allow_old = {s for g in GROUPS for s in g["old_stripes"]}
        allow_new = {t for g in GROUPS for t in g["new_stripes"]}
        if layout == "old" and stripe in allow_old:
            p = self.old_parity_path(stripe)
            dps = [self.old_data_path(stripe, j)
                   for j in range(OLD_DATA_WIDTH)]
        elif layout == "new" and stripe in allow_new | set(NEW_ZERO_STRIPES):
            p = self.new_parity_path(stripe)
            dps = [self.new_data_path(stripe, j)
                   for j in range(NEW_DATA_WIDTH)]
        else:
            raise InvalidBlock("条带不在可核对范围内")
        actual = self._read_block_file(p, self.block_size)
        expected = xor_blocks(
            [self._read_block_file(x, self.block_size) for x in dps],
            self.block_size)
        return {
            "layout": layout, "stripe": stripe,
            "parity_path": str(p),
            "parity_exists": p.exists(),
            "parity_hex": actual.hex(),
            "expected_hex": expected.hex(),
            "match": hmac.compare_digest(actual, expected),
            "sha256": self._sha256(actual),
        }

    def disks(self) -> Dict[str, Any]:
        disks = []
        for i in range(1, 5):
            d = self.disk_dir(i)
            role = {1: "数据盘 d0", 2: "数据盘 d1",
                    3: "新数据盘 d2", 4: "XOR 校验盘 P"}[i]
            files = []
            total_bytes = 0
            for p in sorted(d.rglob("*")):
                if not p.is_file() or p.name.startswith(".tmp-"):
                    continue
                st = p.stat()
                total_bytes += st.st_size
                files.append({
                    "relative_path": str(p.relative_to(d)),
                    "size": st.st_size,
                    "blocks_on_disk": round(st.st_size / self.block_size, 3),
                })
            usage = None
            try:
                u = shutil.disk_usage(d)
                usage = {"total": u.total, "free": u.free, "used": u.used}
            except OSError:
                pass
            disks.append({"index": i, "role": role, "path": str(d),
                          "files": files, "file_count": len(files),
                          "apparent_bytes": total_bytes, "usage": usage})
        return {"block_size": self.block_size, "disks": disks}
