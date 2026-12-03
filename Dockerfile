# syntax=docker/dockerfile:1.7

# ---- builder ---------------------------------------------------------------
FROM python:3.15-slim AS builder

ENV PIP_DISABLE_PIP_VERSION_CHECK=1 \
    PIP_NO_CACHE_DIR=1

WORKDIR /build

COPY pyproject.toml README.md ./
COPY src ./src

RUN python -m venv /opt/venv \
 && /opt/venv/bin/pip install --upgrade pip \
 && /opt/venv/bin/pip install .

# ---- runtime ---------------------------------------------------------------
FROM python:3.15-slim AS runtime

ENV PATH="/opt/venv/bin:$PATH" \
    PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    DAGSTER_HOME=/app/.dagster_home \
    STRATUS_LOG_CONSOLE=0

# Run unprivileged: nothing in this image needs root.
RUN useradd --create-home --uid 10001 stratus

WORKDIR /app

COPY --from=builder /opt/venv /opt/venv
COPY dbt ./dbt
COPY scripts ./scripts

RUN mkdir -p /app/data /app/.dagster_home && chown -R stratus:stratus /app

USER stratus

HEALTHCHECK --interval=30s --timeout=5s --start-period=10s --retries=3 \
    CMD stratus version || exit 1

ENTRYPOINT ["stratus"]
CMD ["--help"]
