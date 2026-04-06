# app/config.py
import logging
import os

# Logging configuration
LOG_LEVEL = os.getenv("LOG_LEVEL", "INFO")
LOG_FORMAT = "%(asctime)s [%(levelname)s] %(name)s: %(message)s"

def setup_logging():
    logging.basicConfig(
        level=getattr(logging, LOG_LEVEL),
        format=LOG_FORMAT
    )

# Application settings
APP_TITLE = "Kubernetes Pod Monitor"
APP_VERSION = "4.1.0"
APP_DESCRIPTION = "Real-time pod monitoring dashboard using SSE"

# Kubernetes settings
K8S_NAMESPACE = os.getenv("K8S_NAMESPACE", "monitoring")
WATCH_TIMEOUT_SECONDS = 120
METRICS_POLL_INTERVAL_SECONDS = 5

# Server settings
HOST = "0.0.0.0"
PORT = 8000
WORKERS = 1  # Must be 1 for thread-safe shared state
