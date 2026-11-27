FROM python:3.12-slim AS base

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1 \
    VIGIL_DATA_DIR=/data

WORKDIR /app

COPY requirements.txt ./
RUN pip install --no-cache-dir -r requirements.txt

COPY . .

# 非 root 运行；数据目录挂载卷，权限交给运行用户
RUN useradd --create-home --uid 10001 vigil \
    && mkdir -p /data \
    && chown -R vigil:vigil /data /app
USER vigil

EXPOSE 8080
VOLUME ["/data"]

HEALTHCHECK --interval=15s --timeout=3s --start-period=10s --retries=3 \
  CMD python -c "import urllib.request,sys; \
sys.exit(0) if urllib.request.urlopen('http://127.0.0.1:8080/api/v1/healthz', timeout=2).status == 200 else sys.exit(1)"

CMD ["uvicorn", "vigil.main:create_app", "--factory", "--host", "0.0.0.0", "--port", "8080", "--proxy-headers"]
