# syntax=docker/dockerfile:1

# wheels for the package and its dependencies, for both images
FROM python:3.13-slim AS builder
WORKDIR /src
COPY pyproject.toml LICENSE ./
COPY src ./src
RUN pip wheel --no-cache-dir --wheel-dir /wheels ".[service,client]"

FROM python:3.13-slim AS base
ENV PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1 PATH=/opt/dead/bin:$PATH
RUN useradd --system --uid 10001 --no-create-home dead && python -m venv /opt/dead

# DEAD plus the HTTP client, the spot-check example and the demo observer (demo/compose.yaml)
FROM base AS demo
RUN --mount=type=bind,from=builder,source=/wheels,target=/wheels \
    pip install --no-cache-dir --no-index --find-links /wheels "dead-entropy-service[service,client]"
WORKDIR /app
COPY examples ./examples
COPY demo/observe.py ./demo/
USER 10001

# the service, the default target
FROM base AS runtime
RUN --mount=type=bind,from=builder,source=/wheels,target=/wheels \
    pip install --no-cache-dir --no-index --find-links /wheels "dead-entropy-service[service]"
USER 10001
EXPOSE 8000
# /health answers 503 when DEAD is degraded, which marks the container unhealthy
ENV DEAD_HEALTH_URL=http://127.0.0.1:8000/health
HEALTHCHECK --interval=10s --timeout=3s --start-period=5s --retries=2 \
    CMD ["python", "-c", "import os, urllib.request; urllib.request.urlopen(os.environ['DEAD_HEALTH_URL'], timeout=2)"]
CMD ["dead-service", "--host", "0.0.0.0", "--port", "8000"]
