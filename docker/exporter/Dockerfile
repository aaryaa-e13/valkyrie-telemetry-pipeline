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

# The id of whoever runs make, because the container writes into their folders (D10.10). 0 is root,
# who is here already. Without --no-log-init a very large id makes a huge file in the image.
ARG APP_UID=1000
RUN [ "$APP_UID" = 0 ] || useradd --no-log-init --uid "$APP_UID" --create-home appuser
USER ${APP_UID}

ENTRYPOINT ["python", "-m", "monitoring.exporter.main"]
