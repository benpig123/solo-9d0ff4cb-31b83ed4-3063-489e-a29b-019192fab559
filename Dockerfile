FROM python:3.11-slim

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    PIP_NO_CACHE_DIR=1 \
    DRILL_HOST=0.0.0.0 \
    DRILL_PORT=8000 \
    DRILL_DATA_DIR=/data

WORKDIR /app

# 先装依赖，利用 Docker 层缓存
COPY requirements.txt /app/requirements.txt
RUN pip install --no-cache-dir -r /app/requirements.txt

# 拷贝应用代码与自测脚本
COPY drill /app/drill
COPY scripts /app/scripts

# 数据卷：两份分片库、coordinator.db、retired/ 归档都在这里
RUN mkdir -p /data/retired
VOLUME ["/data"]

EXPOSE 8000

HEALTHCHECK --interval=5s --timeout=3s --start-period=8s --retries=10 \
    CMD python -c "import urllib.request,sys; sys.exit(0 if urllib.request.urlopen('http://127.0.0.1:8000/api/health', timeout=3).status==200 else 1)"

# 本地演练使用 Flask 内置服务器（threaded），足以支撑交错请求；
# 如需生产级 WSGI 可在 compose 中覆盖 command 为 gunicorn。
CMD ["python", "-m", "drill.server"]
