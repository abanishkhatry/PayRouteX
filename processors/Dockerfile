FROM python:3.12-slim

COPY --from=ghcr.io/astral-sh/uv:0.7.8 /uv /usr/local/bin/uv
WORKDIR /srv

# Libraries first: they change rarely, so Docker can reuse this layer when only code changes.
COPY pyproject.toml uv.lock .python-version ./
RUN uv sync --locked --no-dev --no-cache

COPY app ./app

# Run without root rights. /data is created here so the ledger volume gets the same owner.
RUN useradd --system processor && install -d -o processor /data
USER processor

ENV PYTHONUNBUFFERED=1
EXPOSE 9000
CMD [".venv/bin/uvicorn", "app.main:create_app", "--factory", "--host", "0.0.0.0", "--port", "9000"]
