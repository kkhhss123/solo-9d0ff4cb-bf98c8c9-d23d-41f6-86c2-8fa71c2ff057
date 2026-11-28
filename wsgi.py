"""WSGI 入口：gunicorn 'wsgi:app' 或 waitress 均可加载。

注意：演练的迁移锁是单进程内锁，多 worker 会破坏互斥，
请使用单进程 + 多线程（例如 gunicorn -w 1 --threads 16 -k gthread）。
"""

from app.server import app

application = app
__all__ = ["app", "application"]
