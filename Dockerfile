FROM node:26-bookworm-slim AS frontend

WORKDIR /build

COPY dashboard/package*.json ./

RUN npm ci --no-audit --no-fund

COPY dashboard/ ./

RUN npm run build


FROM python:3.15-slim AS runtime

ENV PYTHONDONTWRITEBYTECODE=1
ENV PYTHONUNBUFFERED=1
ENV AWS_EC2_METADATA_DISABLED=true

WORKDIR /app

COPY requirements.txt ./

RUN pip install --no-cache-dir -r requirements.txt

COPY src/ ./src/
COPY data/source/ ./data/source/

COPY --from=frontend /build/dist ./dashboard/dist

RUN groupadd --system cloudphoenix && \
    useradd --system --create-home \
    --gid cloudphoenix cloudphoenix && \
    mkdir -p /app/logs && \
    chown cloudphoenix:cloudphoenix /app/logs

USER cloudphoenix

EXPOSE 8000

HEALTHCHECK --interval=30s --timeout=5s \
    CMD python -c "import urllib.request; urllib.request.urlopen('http://127.0.0.1:8000/api/health', timeout=3)"

CMD ["python", "-m", "uvicorn", "src.api:app", "--host", "0.0.0.0", "--port", "8000"]
