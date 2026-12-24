import os

bind = f"0.0.0.0:{os.getenv('PORT', '8000')}"
worker_class = "gthread"
workers = 1
threads = 64
timeout = 0
graceful_timeout = 30
keepalive = 75
