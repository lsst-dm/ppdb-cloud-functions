FROM python:3.13-slim

WORKDIR /app

# Prevent Python from writing .pyc files and buffer stdout/stderr
ENV PYTHONDONTWRITEBYTECODE=1
ENV PYTHONUNBUFFERED=1

COPY --from=ghcr.io/astral-sh/uv:0.13.14 /uv /usr/local/bin/uv

COPY pyproject.toml uv.lock ./

ENV UV_PYTHON_DOWNLOADS=never
ENV PATH="/app/.venv/bin:$PATH"

# Install Git for dax-ppdb repository
RUN apt-get update && \
    apt-get install -y --no-install-recommends git && \
    uv sync --locked --no-dev --no-cache && \
    apt-get purge -y --auto-remove git && \
    rm -rf /var/lib/apt/lists/*

COPY main.py ./

CMD ["python", "main.py"]
