FROM python:3.12-slim

ENV PYTHONUNBUFFERED=1 \
    MARIONETTE_HOST=0.0.0.0 \
    MARIONETTE_PORT=8080 \
    MARIONETTE_REDIS_URL=redis://redis:6379/0 \
    MARIONETTE_REDIS_PREFIX=marionette \
    MARIONETTE_WORKSPACE_ID=hosted-demo

WORKDIR /app
COPY pyproject.toml README.md ./
COPY src ./src
RUN pip install --no-cache-dir ".[redis]"

EXPOSE 8080
HEALTHCHECK --interval=30s --timeout=5s --start-period=10s --retries=3 \
  CMD python -c "import json, os, urllib.request; urllib.request.urlopen(f'http://127.0.0.1:{os.environ.get(\"MARIONETTE_PORT\", \"8080\")}/health', timeout=3).read()"

CMD ["sh", "-c", "test -n \"$MARIONETTE_AUTH_TOKEN\" && exec marionette-satellite serve --host \"$MARIONETTE_HOST\" --port \"$MARIONETTE_PORT\" --executor local --storage-root /app/.marionette-satellite --auth-token \"$MARIONETTE_AUTH_TOKEN\" --redis-url \"$MARIONETTE_REDIS_URL\" --redis-prefix \"$MARIONETTE_REDIS_PREFIX\" --workspace-id \"$MARIONETTE_WORKSPACE_ID\" --venv managed"]
