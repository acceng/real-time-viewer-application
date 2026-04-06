# app/utils.py
from typing import Dict
from kubernetes.client.models import V1ResourceRequirements


class ResourceParser:
    """Utility class for parsing Kubernetes resource quantities."""
    
    CPU_MULTIPLIERS = {
        "n": 1e-9,  # nano
        "u": 1e-6,  # micro
        "m": 1e-3,  # milli
        "": 1,      # core
    }
    
    MEMORY_MULTIPLIERS = {
        "Ki": 1024,
        "Mi": 1024 ** 2,
        "Gi": 1024 ** 3,
        "Ti": 1024 ** 4,
        "Pi": 1024 ** 5,
        "Ei": 1024 ** 6,
        # Decimal suffixes (rarely used in K8s)
        "k": 1000,
        "M": 1000 ** 2,
        "G": 1000 ** 3,
        "T": 1000 ** 4,
    }
    
    @classmethod
    def parse_cpu_to_millicores(cls, value: str) -> float:
        """Convert CPU string (e.g., '500m', '1', '100n') to millicores."""
        if not value:
            return 0.0
        
        value = value.strip()
        
        # Handle numeric-only values (cores)
        if value.replace(".", "").isdigit():
            return float(value) * 1000
        
        # Handle suffixed values
        for suffix, multiplier in cls.CPU_MULTIPLIERS.items():
            if value.endswith(suffix):
                numeric_part = value[:-len(suffix)] if suffix else value
                try:
                    return float(numeric_part) * multiplier * 1000
                except ValueError:
                    return 0.0
        return 0.0
    
    @classmethod
    def parse_memory_to_mib(cls, value: str) -> float:
        """Convert memory string (e.g., '256Mi', '1Gi') to MiB."""
        if not value:
            return 0.0
        
        value = value.strip()
        
        # Handle plain bytes
        if value.isdigit():
            return int(value) / (1024 ** 2)
        
        # Handle suffixed values
        for suffix, multiplier in cls.MEMORY_MULTIPLIERS.items():
            if value.endswith(suffix):
                numeric_part = value[:-len(suffix)]
                try:
                    bytes_value = float(numeric_part) * multiplier
                    return bytes_value / (1024 ** 2)  # Convert to MiB
                except ValueError:
                    return 0.0
        return 0.0


class ResourceChecker:
    """Validates resource requirements configuration."""
    
    @staticmethod
    def has_complete_resources(resources: V1ResourceRequirements) -> bool:
        """
        Check if resources have both requests and limits for CPU and memory.
        """
        if not resources:
            return False
        
        requests = resources.requests or {}
        limits = resources.limits or {}
        
        # Check requests
        if not requests.get("cpu") or not requests.get("memory"):
            return False
        
        # Check limits
        if not limits.get("cpu") or not limits.get("memory"):
            return False
        
        return True