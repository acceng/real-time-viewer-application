# app/api/routes.py
import json
import asyncio
from queue import Empty
from typing import AsyncGenerator

from fastapi import APIRouter
from fastapi.responses import StreamingResponse, HTMLResponse, JSONResponse

from app.config import APP_TITLE, APP_VERSION, APP_DESCRIPTION
from app.state import state
from app.models import HealthResponse
from app.ui.dashboard import UI_HTML

router = APIRouter()


@router.get("/stream")
async def sse_stream() -> StreamingResponse:
    """Server-Sent Events endpoint for real-time pod updates."""
    
    async def event_generator() -> AsyncGenerator[str, None]:
        # Send initial snapshot of all known pods
        with state.pods_lock:
            for key, pod_data in state.pods.items():
                output = pod_data.copy()
                with state.metrics_lock:
                    if key in state.metrics_cache:
                        output["cpu_usage"] = state.metrics_cache[key]["cpu_usage"]
                        output["mem_usage"] = state.metrics_cache[key]["mem_usage"]
                yield f" {json.dumps(output)}\n\n"
        
        # Stream real-time updates from queue
        while True:
            try:
                data = state.update_queue.get_nowait()
                key = data.get("_key") or f"{data['namespace']}/{data['name']}"
                output = data.copy()
                
                with state.metrics_lock:
                    if key in state.metrics_cache:
                        output["cpu_usage"] = state.metrics_cache[key]["cpu_usage"]
                        output["mem_usage"] = state.metrics_cache[key]["mem_usage"]
                
                yield f" {json.dumps(output)}\n\n"
            except Empty:
                await asyncio.sleep(0.1)  # Yield to event loop
    
    return StreamingResponse(
        event_generator(),
        media_type="text/event-stream",
        headers={
            "Cache-Control": "no-cache",
            "Connection": "keep-alive",
            "X-Accel-Buffering": "no"  # Disable Nginx buffering
        }
    )


@router.get("/api/health", response_model=HealthResponse)
async def health_check() -> JSONResponse:
    """Health check endpoint for monitoring and debugging."""
    with state.pods_lock:
        pod_count = len(state.pods)
    with state.metrics_lock:
        metrics_count = len(state.metrics_cache)
    
    status_value = "ok" if not state.watch_error and pod_count > 0 else "degraded"
    
    return JSONResponse({
        "pods_tracked": pod_count,
        "metrics_cached": metrics_count,
        "queue_size": state.update_queue.qsize(),
        "watch_error": state.watch_error,
        "metrics_error": state.metrics_error,
        "watch_started": state.watch_started,
        "status": status_value
    })


@router.get("/", response_class=HTMLResponse)
async def get_ui() -> HTMLResponse:
    """Serve the dashboard UI."""
    return HTMLResponse(content=UI_HTML)
