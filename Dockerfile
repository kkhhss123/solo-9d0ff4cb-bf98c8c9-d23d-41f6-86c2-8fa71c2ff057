FROM python:3.11-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    DATA_ROOT=/data \
    PORT=5000 \
    HOST=0.0.0.0

WORKDIR /app

COPY requirements.txt ./
RUN pip install --no-cache-dir -r requirements.txt

COPY app ./app
COPY selftest.py wsgi.py vm_load.py ./

# disk1..disk4 = 三块数据盘 + 一块校验盘；state = 迁移检查点
RUN mkdir -p /data/disk1 /data/disk2 /data/disk3 /data/disk4 /data/state

EXPOSE 5000

HEALTHCHECK --interval=5s --timeout=4s --start-period=5s --retries=10 \
  CMD python -c "import json,urllib.request,sys; r=urllib.request.urlopen('http://127.0.0.1:5000/api/health',timeout=3); sys.exit(0 if json.load(r).get('ok') else 1)"

CMD ["python", "-m", "app.server"]
