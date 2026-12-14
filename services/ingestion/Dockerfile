FROM python:3.11-slim

WORKDIR /app

COPY pyproject.toml ./
COPY packages ./packages
COPY services ./services
COPY tools ./tools
COPY config ./config

RUN pip install --no-cache-dir . && mkdir -p /data

ENV TELEMETRY_CONFIG_ROOT=/app/config
ENV TELEMETRY_POLICY_ID=cold_storage_policy
ENV TELEMETRY_DB_PATH=/data/telemetry.db

EXPOSE 8001

CMD ["uvicorn", "ingestion.main:create_app", "--factory", "--host", "0.0.0.0", "--port", "8001"]
