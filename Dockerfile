FROM python:3.12-slim

# No .pyc clutter; unbuffered logs so `docker compose logs` is live.
ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1

WORKDIR /srv

# Dependencies first: this layer is cached until requirements.txt changes.
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY app ./app
# Needed to run `alembic upgrade head` at startup.
COPY alembic.ini .
COPY alembic ./alembic
COPY docker-entrypoint.sh .
RUN chmod +x docker-entrypoint.sh \
    && useradd --system --no-create-home appuser
USER appuser

EXPOSE 8000
ENTRYPOINT ["./docker-entrypoint.sh"]
