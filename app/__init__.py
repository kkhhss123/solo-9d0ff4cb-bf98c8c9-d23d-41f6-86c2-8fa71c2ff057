"""RAID 扩容演练应用包。

只暴露惰性工厂，避免 ``python -m app.server`` 时包初始化反向导入
server 造成模块二次执行。需要 WSGI 实例时用 ``wsgi:app``。
"""


def create_app(data_root=None):  # noqa: ANN001
    from .server import create_app as _create_app
    return _create_app(data_root)
