FROM python:3.12-slim

COPY --from=ghcr.io/astral-sh/uv:latest /uv /uvx /bin/

ENV DAGSTER_HOME=/opt/dagster/dagster_home \
    UV_LINK_MODE=copy \
    UV_COMPILE_BYTECODE=1

RUN mkdir -p "$DAGSTER_HOME"

WORKDIR /opt/dagster/app

# Dependances d'abord pour profiter du cache de build
COPY pyproject.toml uv.lock ./
RUN uv sync --frozen --group dev --no-install-project

COPY . .
RUN uv sync --frozen --group dev

EXPOSE 3000

CMD ["uv", "run", "dagster", "dev", "-m", "arxiv_pipeline.definitions", "-h", "0.0.0.0", "-p", "3000"]
