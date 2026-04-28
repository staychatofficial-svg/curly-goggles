"""
Gunicorn config — keeps webhook workers alive long enough for CX + RAG + Gemini.

Railway and some hosts ignore Procfile flags; use this file with:
  gunicorn -c gunicorn.conf.py main:app

Override: GUNICORN_TIMEOUT, GUNICORN_GRACEFUL_TIMEOUT, WEB_CONCURRENCY
"""
import os

_port = os.environ.get("PORT", "10000")
bind = f"0.0.0.0:{_port}"
# Webhook: Dialogflow CX + cold RAG/FAISS + Gemini can exceed 120s on first hit.
timeout = int(os.environ.get("GUNICORN_TIMEOUT", "300"))
graceful_timeout = int(os.environ.get("GUNICORN_GRACEFUL_TIMEOUT", "60"))
workers = int(os.environ.get("WEB_CONCURRENCY", "1"))
worker_class = "sync"
accesslog = "-"
errorlog = "-"
capture_output = True
