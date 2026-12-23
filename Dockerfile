FROM python:3.11-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PORT=8000 \
    ENABLE_EVAL_HOOKS=true \
    WEBHOOK_SECRET=whsec_aiopen_r2_test

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY app ./app
COPY scripts ./scripts
COPY tests ./tests
COPY README.md ARCHITECTURE.md ./

EXPOSE 8000

CMD ["sh", "-c", "gunicorn app.main:wsgi_app --bind 0.0.0.0:${PORT:-8000} --worker-class gthread --workers 1 --threads 64 --timeout 0 --graceful-timeout 30"]
