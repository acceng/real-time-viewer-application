# main.py
import uvicorn
from fastapi import FastAPI

# Import dari package app
from app.config import setup_logging, HOST, PORT, WORKERS, APP_TITLE, APP_VERSION, APP_DESCRIPTION
from app.state import state
from app.services import PodWatcher, MetricsPoller
from app.api import router

setup_logging()

app = FastAPI(
    title=APP_TITLE,
    version=APP_VERSION,
    description=APP_DESCRIPTION
)

app.include_router(router)

@app.on_event("startup")
async def on_startup():
    watcher = PodWatcher()
    poller = MetricsPoller()
    watcher.start()
    poller.start()

if __name__ == "__main__":
    uvicorn.run(
        "main:app",
        host=HOST,
        port=PORT,
        workers=WORKERS,
        log_level="info"
    )