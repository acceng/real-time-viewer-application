# app/models.py
from dataclasses import dataclass, field
from typing import Optional, Dict, Any
from datetime import datetime
from pydantic import BaseModel, Field


@dataclass
class PodInfo:
    """Represents simplified pod information for UI display."""
    namespace: str
    name: str
    status: str
    node: str
    restarts: int
    age: str
    event: str
    has_resources: bool
    cpu_usage: str = "N/A"
    mem_usage: str = "N/A"
    
    @property
    def key(self) -> str:
        return f"{self.namespace}/{self.name}"
    
    def to_dict(self) -> Dict[str, Any]:
        """Convert to dictionary for JSON serialization."""
        return {
            "namespace": self.namespace,
            "name": self.name,
            "status": self.status,
            "node": self.node,
            "restarts": self.restarts,
            "age": self.age,
            "event": self.event,
            "has_resources": self.has_resources,
            "cpu_usage": self.cpu_usage,
            "mem_usage": self.mem_usage,
        }


@dataclass
class MetricData:
    """Parsed metric data for a single pod."""
    cpu_usage: str
    mem_usage: str
    
    def to_dict(self) -> Dict[str, str]:
        """Convert to dictionary for caching."""
        return {
            "cpu_usage": self.cpu_usage,
            "mem_usage": self.mem_usage
        }


class HealthResponse(BaseModel):
    """Response schema for health check endpoint (Pydantic for FastAPI)."""
    pods_tracked: int = Field(..., description="Number of pods being tracked")
    metrics_cached: int = Field(..., description="Number of pods with cached metrics")
    queue_size: int = Field(..., description="Pending updates in queue")
    watch_error: Optional[str] = Field(None, description="Error from pod watcher")
    metrics_error: Optional[str] = Field(None, description="Error from metrics fetcher")
    watch_started: bool = Field(..., description="Whether watcher has started")
    status: str = Field(..., description="Overall health status: ok/degraded")