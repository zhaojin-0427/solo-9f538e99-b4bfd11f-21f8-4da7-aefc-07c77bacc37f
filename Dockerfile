# 镜像卷服务：纯 Python 标准库，无第三方依赖
FROM python:3.11-slim

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    IV_HOST=0.0.0.0 \
    IV_PORT=8080 \
    IV_DATA_DIR=/data

WORKDIR /srv
COPY app /srv/app

# 数据卷目录（稀疏镜像 + sidecar 元数据 + spool 临时件）
RUN mkdir -p /data && useradd -r -u 10001 appuser && chown -R appuser:appuser /data /srv
USER appuser
VOLUME ["/data"]
EXPOSE 8080

HEALTHCHECK --interval=10s --timeout=3s --retries=5 \
    CMD python -c "import os,urllib.request,sys; sys.exit(0 if urllib.request.urlopen('http://127.0.0.1:8080/health', timeout=2).status==200 else 1)"

ENTRYPOINT ["python", "-m", "app"]
