# One image for all three producers; the command picks one:
#   docker run <image> python -m streaming.producers.wikipedia
FROM python:3.12-slim
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1 PIP_NO_CACHE_DIR=1 PIP_DISABLE_PIP_VERSION_CHECK=1
WORKDIR /app

COPY infra/docker/constraints.txt infra/docker/stream.requirements.txt ./
RUN pip install -r stream.requirements.txt -c constraints.txt

COPY streaming/ streaming/
COPY config/ config/

# .state holds the resume cursors; owned by the app user so a mounted volume is writable
RUN useradd --system --uid 10001 --no-create-home app && mkdir .state && chown app .state
USER app
CMD ["python", "-m", "streaming.producers.bluesky"]
