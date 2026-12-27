# One image, two jobs: Compose runs it as the API and, with another command, as the migrations.
FROM python:3.12-slim

COPY --from=ghcr.io/astral-sh/uv:0.7.8 /uv /usr/local/bin/uv
WORKDIR /srv

# Libraries first: they change rarely, so Docker can reuse this layer when only code changes.
COPY pyproject.toml uv.lock .python-version ./
RUN uv sync --locked --no-dev --no-cache

COPY alembic.ini ./
COPY migrations ./migrations
COPY app ./app

# Run without root rights.
RUN useradd --system payroutex
USER payroutex

# PYTHONPATH lets Alembic, which starts from its own folder, import `app`.
ENV PYTHONUNBUFFERED=1 PYTHONPATH=/srv
EXPOSE 8000
CMD [".venv/bin/uvicorn", "app.main:create_app", "--factory", "--host", "0.0.0.0", "--port", "8000"]
