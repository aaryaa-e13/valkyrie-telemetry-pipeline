# VALKYRIE exporter image (monitoring/exporter), also used by the alert log.
# Build context: repository root (see docker-compose.yml).
FROM python:3.11.18-slim-bookworm

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    PIP_NO_CACHE_DIR=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1 \
    ARROW_DEFAULT_MEMORY_POOL=system \
    MALLOC_ARENA_MAX=2

WORKDIR /app

COPY requirements/simulator.txt requirements/warehouse.txt requirements/exporter.txt requirements/
RUN pip install -r requirements/exporter.txt

COPY common/ common/
COPY monitoring/ monitoring/

# uid 1000 = the usual WSL user, who owns ./data and the alert log's folder.
RUN useradd --uid 1000 --create-home appuser
USER appuser

ENTRYPOINT ["python", "-m", "monitoring.exporter.main"]
