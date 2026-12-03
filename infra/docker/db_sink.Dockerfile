# Kafka -> Neon consumer. Build from the repo root.
FROM python:3.12-slim
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1 PIP_NO_CACHE_DIR=1 PIP_DISABLE_PIP_VERSION_CHECK=1
WORKDIR /app

COPY infra/docker/constraints.txt infra/docker/stream.requirements.txt ./
RUN pip install -r stream.requirements.txt -c constraints.txt

COPY streaming/ streaming/
COPY config/ config/

RUN useradd --system --uid 10001 --no-create-home app && mkdir .state && chown app .state
USER app
CMD ["python", "-m", "streaming.consumers.db_sink"]
