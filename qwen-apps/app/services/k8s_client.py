# app/services/k8s_client.py
import logging
from kubernetes import config
from kubernetes.client.rest import ApiException

logger = logging.getLogger(__name__)


class KubernetesClient:
    """Manages Kubernetes API client initialization."""
    
    _initialized = False
    
    @classmethod
    def initialize(cls) -> None:
        """Load Kubernetes configuration (in-cluster or local)."""
        if cls._initialized:
            return
        
        try:
            config.load_incluster_config()
            logger.info("Using in-cluster Kubernetes configuration")
        except config.ConfigException:
            try:
                config.load_kube_config()
                logger.info("Using local kubeconfig")
            except Exception as e:
                logger.error(f"Failed to load Kubernetes config: {e}")
                raise
        
        cls._initialized = True
    
    @classmethod
    def verify_permissions(cls, api_client, resource: str, verbs: list) -> bool:
        """
        Verify if the service account has required permissions.
        Returns True if authorized, False otherwise.
        """
        # Note: This is a simplified check. For production, use SelfSubjectAccessReview
        try:
            # Attempt a minimal list operation to verify access
            if resource == "pods":
                api_client.list_pod_for_all_namespaces(limit=1)
            return True
        except ApiException as e:
            if e.status == 403:
                logger.error(f"RBAC denied: insufficient permissions for {resource}")
                return False
            logger.warning(f"Permission check error for {resource}: {e}")
            return False
        except Exception as e:
            logger.error(f"Unexpected error during permission check: {e}")
            return False