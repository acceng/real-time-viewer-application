# app/state.py
import threading
from queue import Queue
from typing import Dict, Any, Optional

class PodMonitorState:
    """
    Thread-safe state management for pod data and metrics.
    Singleton pattern recommended for global access.
    """
    
    _instance = None
    _lock = threading.Lock()
    
    def __new__(cls):
        if cls._instance is None:
            with cls._lock:
                if cls._instance is None:
                    cls._instance = super().__new__(cls)
                    cls._instance._initialize()
        return cls._instance
    
    def _initialize(self):
        # Pod state
        self.pods: Dict[str, Dict[str, Any]] = {}
        self.pods_lock = threading.Lock()
        self.update_queue: Queue = Queue()
        self.watch_error: Optional[str] = None
        self.watch_started: bool = False
        
        # Metrics state
        self.metrics_cache: Dict[str, Dict[str, str]] = {}
        self.metrics_lock = threading.Lock()
        self.metrics_error: Optional[str] = None
    
    def reset(self):
        """Reset state - useful for testing"""
        with self.pods_lock:
            self.pods.clear()
        with self.metrics_lock:
            self.metrics_cache.clear()
        self.update_queue = Queue()
        self.watch_error = None
        self.watch_started = False
        self.metrics_error = None

# Global state instance
state = PodMonitorState()