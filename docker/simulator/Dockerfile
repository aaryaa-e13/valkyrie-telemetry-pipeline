# VALKYRIE simulator image.
# Build context: repository root (see docker-compose.yml).
FROM python:3.11.18-slim-bookworm

# Unbuffered output so logs appear immediately; no .pyc files in the image.
ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    PIP_NO_CACHE_DIR=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1

WORKDIR /app

# Install dependencies first so this layer is cached when only code changes.
COPY requirements/simulator.txt requirements/simulator.txt
RUN pip install -r requirements/simulator.txt

COPY common/ common/
COPY simulator/ simulator/

# The id of whoever runs make, because the container writes into their folders (D10.10). 0 is root,
# who is here already. Without --no-log-init a very large id makes a huge file in the image.
ARG APP_UID=1000
RUN [ "$APP_UID" = 0 ] || useradd --no-log-init --uid "$APP_UID" --create-home appuser
RUN mkdir -p /app/manifests && chown "$APP_UID" /app/manifests
USER ${APP_UID}

ENTRYPOINT ["python", "-m", "simulator.main"]
CMD ["--config", "simulator/config.yaml"]
