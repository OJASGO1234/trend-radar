# FastAPI backend. Build from the repo root:  docker build -f infra/docker/api.Dockerfile .
FROM python:3.12-slim
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1 PIP_NO_CACHE_DIR=1 PIP_DISABLE_PIP_VERSION_CHECK=1
WORKDIR /app

# Dependencies first: this layer is reused until a requirements file changes.
COPY infra/docker/constraints.txt infra/docker/api.requirements.txt ./
RUN pip install -r api.requirements.txt -c constraints.txt

COPY api/ api/
# the Text-to-SQL prompt is built from the dbt docs of the marts
COPY dbt/models/marts/_marts.yml dbt/models/marts/_marts.yml

RUN useradd --system --uid 10001 --no-create-home app
USER app
EXPOSE 8000
CMD ["uvicorn", "api.main:app", "--host", "0.0.0.0", "--port", "8000"]
