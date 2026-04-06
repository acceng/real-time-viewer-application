# app/services/metrics_fetcher.py
import time
import logging
from typing import Dict, Optional
from kubernetes import client
from kubernetes.client.rest import ApiException

from app.config import METRICS_POLL_INTERVAL_SECONDS
from app.state import state
from app.services.k8s_client import KubernetesClient
from app.utils import ResourceParser
from app.models import MetricData

logger = logging.getLogger(__name__)


class MetricsFetcher:
    """Fetches and parses pod metrics from Kubernetes Metrics Server."""
    
    @staticmethod
    def fetch() -> Dict[str, Dict[str, str]]:
        """
        Fetch current pod metrics from Metrics Server.
        Returns dict with pod key -> {cpu_usage, mem_usage}
        """
        KubernetesClient.initialize()
        custom_api = client.CustomObjectsApi()
        
        metrics_list = custom_api.list_cluster_custom_object(
            group="metrics.k8s.io",
            version="v1beta1",
            plural="pods"
        )
        
        result = {}
        for item in metrics_list.get("items", []):
            namespace = item["metadata"]["namespace"]
            name = item["metadata"]["name"]
            key = f"{namespace}/{name}"
            
            total_cpu = 0.0
            total_memory = 0.0
            
            for container in item.get("containers", []):
                usage = container.get("usage", {})
                total_cpu += ResourceParser.parse_cpu_to_millicores(usage.get("cpu", "0"))
                total_memory += ResourceParser.parse_memory_to_mib(usage.get("memory", "0"))
            
            # FIX: Return plain dict, not Pydantic model
            result[key] = {
                "cpu_usage": f"{total_cpu:.1f}m",
                "mem_usage": f"{total_memory:.1f}Mi"
            }
        
        return result


class MetricsPoller:
    """Periodically fetches metrics and updates the shared cache."""
    
    def __init__(self, interval: int = None):
        self.interval = interval or METRICS_POLL_INTERVAL_SECONDS
    
    def _run_poll_loop(self) -> None:
        """Main polling loop - runs in background thread."""
        while True:
            try:
                metrics = MetricsFetcher.fetch()
                
                # Update cache with thread safety
                with state.metrics_lock:
                    state.metrics_cache.clear()
                    # FIX: metrics already returns plain dict, no need to_dict()
                    state.metrics_cache.update(metrics)
                    state.metrics_error = None
                    
            except ApiException as e:
                if e.status == 404:
                    state.metrics_error = "Metrics Server not installed"
                elif e.status == 503:
                    state.metrics_error = "Metrics Server not ready (503)"
                else:
                    state.metrics_error = f"Metrics API error: {e}"
                logger.warning(f"Metrics fetch error: {e}")
            except Exception as e:
                state.metrics_error = f"Metrics fetch error: {e}"
                logger.error(f"Metrics polling error: {e}", exc_info=True)
            
            time.sleep(self.interval)
    
    def start(self) -> None:
        """Start the poller in a background thread."""
        import threading
        thread = threading.Thread(
            target=self._run_poll_loop,
            daemon=True,
            name="metrics-poller"
        )
        thread.start()
        logger.info("Metrics poller thread started")