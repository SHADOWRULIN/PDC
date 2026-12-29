FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    HOST=0.0.0.0 \
    PORT=8080 \
    MAX_WORKERS=4

WORKDIR /app

# Create a non-root user for container security best practices.
RUN useradd --create-home --shell /bin/false appuser

COPY --chown=appuser:appuser cloud_parallel_microservice.py .

USER appuser

EXPOSE 8080

# Built-in stdlib healthcheck (no curl/wget needed inside slim image).
HEALTHCHECK --interval=30s --timeout=3s --start-period=5s --retries=3 \
    CMD python -c "import os, urllib.request; port = os.environ.get('PORT', '8080'); urllib.request.urlopen(f'http://127.0.0.1:{port}/health', timeout=2).read()"

CMD ["python", "cloud_parallel_microservice.py", "--mode", "serve"]