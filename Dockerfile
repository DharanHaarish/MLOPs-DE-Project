FROM python:3.10-slim

WORKDIR /app

COPY --from=ghcr.io/astral-sh/uv:latest /uv /usr/local/bin/uv

COPY pyproject.toml uv.lock ./

RUN uv sync

COPY fetch_dump.py ./
COPY .env ./

CMD ["uv", "run", "python", "fetch_dump.py"]