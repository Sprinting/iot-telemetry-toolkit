FROM python:3.11-slim

WORKDIR /app

COPY pyproject.toml ./
COPY packages ./packages
COPY services/simulator ./services/simulator
COPY config ./config

RUN pip install --no-cache-dir .

ENV TELEMETRY_CONFIG_ROOT=/app/config

EXPOSE 8000

CMD ["uvicorn", "simulator.main:app", "--host", "0.0.0.0", "--port", "8000"]
