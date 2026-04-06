# app/services/pod_watcher.py
import time
import logging
from typing import Optional
from kubernetes import client, watch
from kubernetes.client.rest import ApiException
from kubernetes.client.models import V1Pod

from app.config import WATCH_TIMEOUT_SECONDS
from app.state import state
from app.services.k8s_client import KubernetesClient
from app.utils import ResourceChecker
from app.models import PodInfo

logger = logging.getLogger(__name__)


class PodWatcher:
    """Watches Kubernetes pods for changes and updates shared state."""
    
    def __init__(self):
        self._running = False
    
    def _extract_pod_info(self, pod: V1Pod, event_type: str) -> PodInfo:
        """Extract relevant information from a V1Pod object."""
        metadata = pod.metadata
        status = pod.status
        spec = pod.spec
        
        name = metadata.name if metadata else "unknown"
        namespace = metadata.namespace if metadata else "default"
        
        # Parse creation timestamp
        creation_time = metadata.creation_timestamp if metadata else None
        age = creation_time.strftime("%Y-%m-%d %H:%M:%S") if creation_time else "N/A"
        
        # Count container restarts
        restarts = 0
        if status and status.container_statuses:
            restarts = sum(
                cs.restart_count or 0 
                for cs in status.container_statuses
            )
        
        # Check resource requirements
        has_resources = all(
            ResourceChecker.has_complete_resources(c.resources)
            for c in (spec.containers or []) if c.resources
        ) if spec and spec.containers else False
        
        return PodInfo(
            namespace=namespace,
            name=name,
            status=status.phase if status and status.phase else "Unknown",
            node=spec.node_name if spec and spec.node_name else "pending",
            restarts=restarts,
            age=age,
            event=event_type,
            has_resources=has_resources,
        )
    
    def _process_event(self, event: dict) -> None:
        """Process a single watch event and update shared state."""
        pod = event["object"]
        event_type = event["type"]
        
        if not pod.metadata or not pod.metadata.name:
            return
        
        pod_info = self._extract_pod_info(pod, event_type)
        key = pod_info.key
        
        # Update shared state with thread safety
        with state.pods_lock:
            if event_type in ("ADDED", "MODIFIED"):
                state.pods[key] = pod_info.to_dict()
            elif event_type == "DELETED":
                state.pods.pop(key, None)
        
        # Queue for SSE streaming
        state.update_queue.put_nowait(pod_info.to_dict())
    
    def _run_watch_loop(self) -> None:
        """Main watch loop - handles reconnection and error recovery."""
        KubernetesClient.initialize()
        v1_api = client.CoreV1Api()
        
        # Verify initial permissions
        if not KubernetesClient.verify_permissions(v1_api, "pods", ["list", "watch"]):
            state.watch_error = "RBAC: insufficient permissions to list/watch pods"
            return
        
        watch_instance = watch.Watch()
        
        while True:
            try:
                logger.info("Starting pod watch stream")
                state.watch_error = None
                state.watch_started = True
                
                for event in watch_instance.stream(
                    v1_api.list_pod_for_all_namespaces,
                    timeout_seconds=WATCH_TIMEOUT_SECONDS
                ):
                    self._process_event(event)
                    
            except ApiException as e:
                state.watch_error = f"Watch API error: {e}"
                logger.warning(f"Watch interrupted: {e}")
                time.sleep(3)  # Backoff before reconnect
            except Exception as e:
                state.watch_error = f"Watch loop error: {e}"
                logger.error(f"Watch loop error: {e}", exc_info=True)
                time.sleep(3)
    
    def start(self) -> None:
        """Start the watcher in a background thread."""
        import threading
        thread = threading.Thread(
            target=self._run_watch_loop,
            daemon=True,
            name="pod-watcher"
        )
        thread.start()
        logger.info("Pod watcher thread started")