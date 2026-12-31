FROM python:3.12-slim
ENV PYTHONPATH=/app/src UV_PROJECT_ENVIRONMENT=/opt/venv PATH="/opt/venv/bin:$PATH" \
    OMP_NUM_THREADS=1 OPENBLAS_NUM_THREADS=1 MKL_NUM_THREADS=1 RAYON_NUM_THREADS=2 \
    TOKIO_WORKER_THREADS=2 PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1 \
    DAGSTER_HOME=/state/dagster DBT_SEND_ANONYMOUS_USAGE_STATS=false \
    STREAMLIT_BROWSER_GATHER_USAGE_STATS=false DO_NOT_TRACK=1
WORKDIR /app
COPY pyproject.toml uv.lock ./
RUN --mount=type=cache,target=/root/.cache/uv pip install --no-cache-dir uv==0.14.0 \
    && uv sync --locked --no-python-downloads && useradd --uid 10001 --create-home pulse \
    && mkdir -p /state/dagster && printf 'telemetry:\n  enabled: false\n' >/state/dagster/dagster.yaml \
    && chown -R pulse:pulse /state
COPY src/ src/
COPY dbt/ dbt/
COPY tests/ tests/
COPY infra/ infra/
USER pulse
CMD ["python", "-m", "cloudpulse", "--help"]
