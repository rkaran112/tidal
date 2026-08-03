# Shared image for the generator and consumer services.
FROM python:3.11-slim

ENV PYTHONUNBUFFERED=1 \
    UV_SYSTEM_PYTHON=1 \
    UV_PROJECT_ENVIRONMENT=/usr/local

# uv for fast, reproducible installs.
COPY --from=ghcr.io/astral-sh/uv:latest /uv /uvx /bin/

WORKDIR /app
COPY pyproject.toml ./
COPY tidal ./tidal
COPY README.md ./
RUN uv pip install --system .

# Overridden by the compose service command.
CMD ["python", "-m", "tidal.consumer"]
