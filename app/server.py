"""RAID 扩容演练 Flask 应用。

环境变量：
    DATA_ROOT          四个盘目录 + state 目录的父目录（默认 ./data-demo）
    PORT               监听端口（默认 5000）
    MIGRATE_DELAY_MS   每搬一块后的停顿，便于演示/自测“迁移中写入”
"""

from __future__ import annotations

import os
import sys
from pathlib import Path
from typing import Any, Dict

from flask import (Flask, jsonify, redirect, render_template, request,
                   url_for)

if __package__ in (None, ""):  # 兼容直接 `python app/server.py`
    sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
    from app.storage import (BLOCK_SIZE, TOTAL_BLOCKS, RaidError, RaidStore,
                             InvalidBlock, InvalidMarker, BlockLocked,
                             MigrationBusy, PayloadTooLarge)
else:
    from .storage import (BLOCK_SIZE, TOTAL_BLOCKS, RaidError, RaidStore,
                          InvalidBlock, InvalidMarker, BlockLocked,
                          MigrationBusy, PayloadTooLarge)


def create_app(data_root: str | os.PathLike | None = None) -> Flask:
    app = Flask(__name__)
    app.secret_key = os.environ.get("SECRET_KEY", "raid-drill-secret")

    root = data_root or os.environ.get("DATA_ROOT") or str(
        Path.cwd() / "data-demo")
    delay_ms = float(os.environ.get("MIGRATE_DELAY_MS", "0"))
    store = RaidStore(root, migrate_delay=delay_ms / 1000.0)
    app.config["STORE"] = store
    app.config["JSON_AS_ASCII"] = False

    # ------------------------------------------------------------------
    # 错误处理
    # ------------------------------------------------------------------

    def _error_payload(err: Exception, status: int) -> tuple[Any, int]:
        return jsonify({"ok": False, "error": str(err),
                        "error_type": type(err).__name__}), status

    @app.errorhandler(InvalidBlock)
    def _h_invalid(e):  # noqa: ANN001
        if request.path.startswith("/api/"):
            return _error_payload(e, 404)
        return render_template("error.html", message=str(e), code=404), 404

    @app.errorhandler(InvalidMarker)
    def _h_invalid_marker(e):  # noqa: ANN001
        if request.path.startswith("/api/"):
            return _error_payload(e, 400)
        return render_template("error.html", message=str(e), code=400), 400

    @app.errorhandler(BlockLocked)
    def _h_locked(e):  # noqa: ANN001
        if request.path.startswith("/api/") or request.is_json:
            return _error_payload(e, 423)
        return render_template("error.html", message=str(e), code=423), 423

    @app.errorhandler(PayloadTooLarge)
    def _h_large(e):  # noqa: ANN001
        if request.path.startswith("/api/") or request.is_json:
            return _error_payload(e, 413)
        return render_template("error.html", message=str(e), code=413), 413

    @app.errorhandler(MigrationBusy)
    def _h_busy(e):  # noqa: ANN001
        if request.path.startswith("/api/") or request.is_json:
            return _error_payload(e, 409)
        return render_template("error.html", message=str(e), code=409), 409

    @app.errorhandler(RaidError)
    def _h_raid(e):  # noqa: ANN001
        if request.path.startswith("/api/") or request.is_json:
            return _error_payload(e, getattr(e, "http_status", 400))
        return render_template("error.html", message=str(e), code=400), 400

    @app.errorhandler(ValueError)
    def _h_value_error(e):  # noqa: ANN001 - 例如坏 hex
        if request.path.startswith("/api/") or request.is_json:
            return jsonify({"ok": False, "error": str(e),
                            "error_type": "ValueError"}), 400
        return render_template("error.html", message=str(e), code=400), 400

    @app.errorhandler(Exception)
    def _h_unexpected(e):  # noqa: ANN001
        from werkzeug.exceptions import HTTPException
        if isinstance(e, HTTPException):
            if request.path.startswith("/api/"):
                return jsonify({"ok": False, "error": e.description,
                                "error_type": e.name}), e.code or 500
            return render_template("error.html",
                                   message=e.description,
                                   code=e.code or 500), e.code or 500
        app.logger.exception("unhandled error")
        if request.path.startswith("/api/"):
            return jsonify({"ok": False, "error": repr(e),
                            "error_type": type(e).__name__}), 500
        return render_template("error.html",
                               message=f"服务器内部错误: {e}", code=500), 500

    # ------------------------------------------------------------------
    # 页面
    # ------------------------------------------------------------------

    @app.get("/")
    def index():
        status = store.status()
        verify = store.verify()
        disks = store.disks()
        return render_template("index.html",
                               status=status, verify=verify, disks=disks,
                               block_size=BLOCK_SIZE,
                               total_blocks=TOTAL_BLOCKS)

    @app.get("/blocks/<int:n>")
    def block_detail(n: int):
        loc = store.locate_block(n)
        locked_new = n >= store.status()["initial_logical_blocks"] \
            and not store.status()["new_blocks_unlocked"]
        text = hex_view = None
        if not locked_new:
            raw = store.read_block(n)
            hex_view = raw.hex()
            text = raw.rstrip(b"\x00").decode("utf-8", errors="replace")
        parity = store.parity_detail(loc["layout"], loc["stripe"])
        return render_template("block.html", n=n, loc=loc, text=text,
                               hex_view=hex_view, parity=parity,
                               locked_new=locked_new,
                               block_size=BLOCK_SIZE)

    @app.get("/backup")
    def backup_page():
        """增量备份查询页：值班员粘贴上次保存的标记，拿到变化块清单。"""
        marker = request.args.get("marker") or ""
        result = None
        error = None
        if request.args.get("query") == "1" or marker:
            try:
                result = store.backup_changes(marker)
            except RaidError as e:  # 标记非法/不属于本阵列
                error = str(e)
        return render_template("backup.html", marker=marker,
                               result=result, error=error,
                               status=store.status(),
                               total_blocks=TOTAL_BLOCKS,
                               block_size=BLOCK_SIZE)

    @app.post("/web/blocks/write")
    def web_write():
        try:
            n = int(request.form.get("block", ""))
        except (TypeError, ValueError):
            raise InvalidBlock("块号必须是整数")
        text = request.form.get("data", "")
        raw = text.encode("utf-8")
        store.write_block(n, raw)
        return redirect(url_for("block_detail", n=n, written=1))

    @app.post("/web/migrate/step")
    def web_migrate_step():
        gid = request.form.get("group") or None
        try:
            rep = store.migrate_step(gid)
            msg = (f"组 {rep.get('group')}：新迁 {rep.get('copied_now')}，"
                   f"跳过已完成 {rep.get('skipped_done')}，"
                   f"切换={rep.get('switched')}，"
                   f"回收 {len(rep.get('reclaimed_files', []))} 个旧文件")
        except MigrationBusy as e:
            msg = f"迁移忙：{e}"
        return redirect(url_for("index", msg=msg))

    @app.post("/web/migrate/pause")
    def web_migrate_pause():
        after = int(request.form.get("after", "2"))
        store.arm_pause(after)
        return redirect(url_for("index",
                                msg=f"已武装暂停栅栏：迁移复制第 {after} 块后挂起"))

    @app.post("/web/migrate/resume")
    def web_migrate_resume():
        store.resume_pause()
        return redirect(url_for("index", msg="已释放暂停栅栏，迁移继续"))

    @app.post("/web/crash/arm")
    def web_arm_crash():
        point = request.form.get("point", "after_block")
        n_raw = request.form.get("n") or "3"
        n = int(n_raw) if point == "after_block" else None
        store.arm_crash(point, n)
        return redirect(url_for("index",
                                msg=f"已武装断电点 {point} n={n}，下次迁移触发"))

    @app.post("/web/crash/disarm")
    def web_disarm():
        store.disarm_crash()
        return redirect(url_for("index", msg="已解除断电武装"))

    @app.post("/web/admin/halt")
    def web_halt():
        # 响应可能来不及发出进程就退出；浏览器会显示连接失败，这正是预期
        store.immediate_power_cut()
        return "power cut", 500  # 实际上走不到

    # ------------------------------------------------------------------
    # JSON API
    # ------------------------------------------------------------------

    @app.get("/api/health")
    def api_health():
        return jsonify({"ok": True, "pid": os.getpid()})

    @app.get("/api/status")
    def api_status():
        return jsonify({"ok": True, **store.status()})

    @app.get("/api/verify")
    def api_verify():
        return jsonify({"ok": True, **store.verify()})

    @app.get("/api/disks")
    def api_disks():
        return jsonify({"ok": True, **store.disks()})

    @app.get("/api/parity")
    def api_parity():
        layout = request.args.get("layout", "")
        try:
            stripe = int(request.args.get("stripe", ""))
        except (TypeError, ValueError):
            raise InvalidBlock("stripe 必须是整数")
        return jsonify({"ok": True,
                        **store.parity_detail(layout, stripe)})

    @app.get("/api/blocks/<int:n>")
    def api_read_block(n: int):
        loc = store.locate_block(n)
        raw = store.read_block(n)
        return jsonify({
            "ok": True, "block": n, "size": len(raw),
            "hex": raw.hex(),
            "text": raw.rstrip(b"\x00").decode("utf-8", errors="replace"),
            "all_zero": not any(raw),
            "location": loc,
        })

    @app.post("/api/blocks/<int:n>/write")
    def api_write_block(n: int):
        if request.is_json:
            body = request.get_json(silent=True) or {}
            if "hex" in body:
                payload = bytes.fromhex(str(body["hex"]))
            else:
                payload = str(body.get("data", "")).encode("utf-8")
        else:
            payload = request.get_data()
        result = store.write_block(n, payload)
        return jsonify({"ok": True, "block": n, **result})

    @app.get("/api/backup/changes")
    def api_backup_changes():
        """增量备份：?marker=... 取此后变化的块；不带 marker 首次查询全部可读块。

        返回中的 marker 是本清单同一时点的新标记，供下一轮使用。
        """
        marker = request.args.get("marker")
        return jsonify(store.backup_changes(marker))

    @app.post("/api/migrate/step")
    def api_migrate_step():
        body: Dict[str, Any] = request.get_json(silent=True) or {}
        gid = body.get("group") or request.args.get("group")
        rep = store.migrate_step(gid)
        return jsonify({"ok": True, **rep})

    @app.post("/api/migrate/pause")
    def api_migrate_pause():
        body = request.get_json(silent=True) or {}
        after = int(body.get("after", 2))
        return jsonify({"ok": True, **store.arm_pause(after)})

    @app.post("/api/migrate/resume")
    def api_migrate_resume():
        return jsonify({"ok": True, **store.resume_pause()})

    @app.post("/api/admin/arm-crash")
    def api_arm_crash():
        body = request.get_json(silent=True) or {}
        arm = store.arm_crash(body.get("point", "after_block"),
                              body.get("n"))
        return jsonify({"ok": True, "armed": arm})

    @app.post("/api/admin/disarm")
    def api_disarm():
        store.disarm_crash()
        return jsonify({"ok": True})

    @app.post("/api/admin/halt")
    def api_halt():
        # 先尝试刷一下响应不可能；直接硬退出
        sys.stdout.flush()
        store.immediate_power_cut()
        return jsonify({"ok": True})  # pragma: no cover

    @app.context_processor
    def inject_globals():
        return {"TOTAL_BLOCKS": TOTAL_BLOCKS}

    return app


app = create_app()


def main() -> None:
    port = int(os.environ.get("PORT", "5000"))
    host = os.environ.get("HOST", "0.0.0.0")
    # 不开 reloader / debug，避免双进程与 os._exit 语义混乱
    app.run(host=host, port=port, threaded=True,
            debug=False, use_reloader=False)


if __name__ == "__main__":
    main()
