FROM python:3.12-slim-bookworm
WORKDIR /app
COPY constraints.txt pyproject.toml alembic.ini ./
COPY src src
COPY migrations migrations
RUN pip install --no-cache-dir -c constraints.txt . && useradd --create-home app
USER app
CMD ["uvicorn", "fraudstream.api.main:app", "--host", "0.0.0.0", "--port", "8000", "--no-access-log"]
