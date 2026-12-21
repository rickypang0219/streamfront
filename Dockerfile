FROM ghcr.io/astral-sh/uv:0.13.1-python3.14-trixie-slim

ENV UV_PYTHON_DOWNLOADS=never PYTHONUNBUFFERED=1
WORKDIR /app

COPY pyproject.toml uv.lock ./
RUN uv sync --locked --no-install-project
COPY proofs/cases.csv proofs/composition.csv proofs/traces.csv ./proofs/
COPY foundation_model ./foundation_model
COPY examples ./examples
COPY showcase ./showcase

CMD ["/bin/sh", "-c", "/app/.venv/bin/python -m pytest -v && /app/.venv/bin/python -m showcase.evaluate_scorecard"]
