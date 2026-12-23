FROM python:3.11-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PORT=8000 \
    ENABLE_EVAL_HOOKS=true \
    WEBHOOK_SECRET=whsec_aiopen_r2_test

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY gunicorn.conf.py ./
COPY app ./app
COPY scripts ./scripts
COPY tests ./tests
COPY README.md ARCHITECTURE.md ./

EXPOSE 8000

CMD ["gunicorn", "-c", "gunicorn.conf.py", "app.main:wsgi_app"]