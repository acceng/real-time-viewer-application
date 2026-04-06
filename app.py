import os
import json
import time
import asyncio
import threading
import logging
import csv
import io
from queue import Queue, Empty
from typing import Dict, Any, Optional
from fastapi import FastAPI, Query, HTTPException
from fastapi.responses import StreamingResponse, HTMLResponse, JSONResponse
from fastapi.middleware.cors import CORSMiddleware
from kubernetes import client, config, watch
from kubernetes.client.rest import ApiException
from kubernetes.client.models import V1ResourceRequirements
from datetime import datetime

# Setup logging
logging.basicConfig(level=logging.INFO, format='%(asctime)s [%(levelname)s] %(message)s')
logger = logging.getLogger(__name__)

app = FastAPI(title="K8s Pod Monitor (SSE + Patch)", version="6.0.0")
app.add_middleware(CORSMiddleware, allow_origins=["*"], allow_methods=["*"], allow_headers=["*"])

# Shared state
pods: Dict[str, Dict[str, Any]] = {}
pods_lock = threading.Lock()
update_queue: Queue = Queue()
watch_error: str = ""
watch_started: bool = False

metrics_cache: Dict[str, Dict[str, str]] = {}
metrics_lock = threading.Lock()
metrics_error: str = ""

# Global K8s clients
v1_apps_client = None
v1_core_client = None

def init_k8s_clients():
    """Inisialisasi client Kubernetes di main thread"""
    global v1_apps_client, v1_core_client
    try:
        config.load_incluster_config()
        logger.info("✅ Using in-cluster config")
    except config.ConfigException:
        config.load_kube_config()
        logger.info("🔑 Using local kubeconfig")
    
    v1_core_client = client.CoreV1Api()
    v1_apps_client = client.AppsV1Api()
    logger.info("✅ Kubernetes clients initialized")
    return True

def get_parent_workload(obj) -> Optional[Dict[str, str]]:
    """Mendeteksi parent workload dari Pod melalui ownerReferences"""
    if not obj.metadata or not obj.metadata.owner_references:
        return None
    for owner in obj.metadata.owner_references:
        if owner.kind in ["Deployment", "StatefulSet", "DaemonSet"]:
            return {"kind": owner.kind, "name": owner.name}
    return None

def check_resources(obj) -> bool:
    """
    Cek apakah semua container sudah punya requests & limits.
    Return True = Resource Policy = Yes
    Return False = Resource Policy = No (tampilkan tombol Add)
    """
    containers = obj.spec.containers or []
    if not containers:
        return False
    for c in containers:
        res: Optional[V1ResourceRequirements] = c.resources
        if res is None:
            return False
        if not res.requests or not res.limits:
            return False
    return True

def fetch_metrics_thread():
    """Background thread: Fetch CPU/Memory dari Metrics Server setiap 5 detik"""
    global metrics_error
    try:
        custom_api = client.CustomObjectsApi()
    except Exception as e:
        metrics_error = f"Metrics client init failed: {e}"
        logger.error(f"⚠️ Metrics client error: {e}")
        return

    while True:
        try:
            metrics_list = custom_api.list_cluster_custom_object(
                group="metrics.k8s.io", version="v1beta1", plural="pods"
            )
            current_metrics = {}
            for item in metrics_list.get('items', []):
                ns = item['metadata']['namespace']
                name = item['metadata']['name']
                key = f"{ns}/{name}"
                total_cpu, total_mem = 0.0, 0.0
                for c in item.get('containers', []):
                    usage = c.get('usage', {})
                    cpu_str = usage.get('cpu', '0n')
                    if cpu_str.endswith('n'): total_cpu += int(cpu_str[:-1]) / 1e6
                    elif cpu_str.endswith('u'): total_cpu += int(cpu_str[:-1]) / 1e3
                    elif cpu_str.endswith('m'): total_cpu += float(cpu_str[:-1])
                    else: total_cpu += float(cpu_str)
                    mem_str = usage.get('memory', '0Ki')
                    if mem_str.endswith('Ki'): total_mem += int(mem_str[:-2]) / 1024
                    elif mem_str.endswith('Mi'): total_mem += int(mem_str[:-2])
                    elif mem_str.endswith('Gi'): total_mem += int(mem_str[:-2]) * 1024
                    elif mem_str.isdigit(): total_mem += int(mem_str) / (1024**2)
                    else: total_mem += 0
                current_metrics[key] = {
                    "cpu_usage": f"{total_cpu:.1f}m",
                    "mem_usage": f"{total_mem:.1f}Mi"
                }
            with metrics_lock:
                metrics_cache.clear()
                metrics_cache.update(current_metrics)
                metrics_error = ""
        except ApiException as e:
            if e.status == 404:
                metrics_error = "Metrics Server not installed"
            elif e.status == 503:
                metrics_error = "Metrics Server not ready (503)"
            else:
                metrics_error = f"Metrics API error: {e}"
        except Exception as e:
            metrics_error = f"Metrics loop error: {e}"
            logger.error(f"⚠️ Metrics loop: {e}")
        time.sleep(5)

def watch_pods():
    """Background thread: Watch perubahan state pod secara real-time"""
    global watch_error, watch_started
    
    if v1_core_client is None:
        watch_error = "K8s client not initialized"
        logger.error("⛔ Watch failed: K8s client not initialized")
        return

    try:
        logger.info("🔍 Testing pod list permission...")
        v1_core_client.list_pod_for_all_namespaces(limit=1)
        logger.info("✅ Pod watch permission granted")
    except ApiException as e:
        if e.status == 403:
            watch_error = f"RBAC: forbidden (403) - {e.body}"
            logger.error(f"⛔ RBAC error: {e.body}")
        else:
            watch_error = f"Pod API error: {e}"
            logger.error(f"⚠️ Pod API error: {e}")
        return
    except Exception as e:
        watch_error = f"Pod client error: {e}"
        logger.error(f"⚠️ Pod client error: {e}")
        return

    w = watch.Watch()
    while True:
        try:
            logger.info("👀 Starting pod watch stream...")
            watch_error = ""
            watch_started = True
            
            for event in w.stream(v1_core_client.list_pod_for_all_namespaces, timeout_seconds=120):
                obj = event["object"]
                event_type = event["type"]
                if not obj.metadata or not obj.metadata.name:
                    continue
                
                key = f"{obj.metadata.namespace}/{obj.metadata.name}"
                parent = get_parent_workload(obj)
                
                pod_data = {
                    "namespace": obj.metadata.namespace,
                    "name": obj.metadata.name,
                    "status": obj.status.phase or "Unknown",
                    "node": obj.spec.node_name or "pending",
                    "event": event_type,
                    "has_resources": check_resources(obj),  # False = tampilkan tombol Add
                    "cpu_usage": "N/A",
                    "mem_usage": "N/A",
                    "workload_kind": parent["kind"] if parent else "Standalone Pod",
                    "workload_name": parent["name"] if parent else "N/A",
                    "container_name": obj.spec.containers[0].name if obj.spec.containers else "unknown"
                }
                
                with pods_lock:
                    if event_type in ("ADDED", "MODIFIED"):
                        pods[key] = pod_data
                    elif event_type == "DELETED":
                        pods.pop(key, None)
                
                update_queue.put_nowait(pod_data)
                
        except ApiException as e:
            watch_error = f"Watch API error: {e}"
            logger.warning(f"⚠️ Watch interrupted: {e}")
            time.sleep(3)
        except Exception as e:
            watch_error = f"Watch loop error: {e}"
            logger.error(f"⚠️ Watch loop error: {e}")
            time.sleep(3)

@app.on_event("startup")
async def startup():
    init_k8s_clients()
    t_watch = threading.Thread(target=watch_pods, daemon=True, name="watch-pods")
    t_metrics = threading.Thread(target=fetch_metrics_thread, daemon=True, name="fetch-metrics")
    t_watch.start()
    t_metrics.start()
    logger.info("🚀 Pod Monitor threads started")

@app.get("/stream")
async def sse_stream(namespace: Optional[str] = Query(None)):
    async def event_generator():
        with pods_lock:
            for key, pod in pods.items():
                if namespace and pod["namespace"] != namespace:
                    continue
                pod_out = pod.copy()
                with metrics_lock:
                    if key in metrics_cache:
                        pod_out["cpu_usage"] = metrics_cache[key]["cpu_usage"]
                        pod_out["mem_usage"] = metrics_cache[key]["mem_usage"]
                yield f"data: {json.dumps(pod_out)}\n\n"
        while True:
            try:
                data = update_queue.get_nowait()
                if namespace and data["namespace"] != namespace:
                    continue
                key = f"{data['namespace']}/{data['name']}"
                data_out = data.copy()
                with metrics_lock:
                    if key in metrics_cache:
                        data_out["cpu_usage"] = metrics_cache[key]["cpu_usage"]
                        data_out["mem_usage"] = metrics_cache[key]["mem_usage"]
                yield f"data: {json.dumps(data_out)}\n\n"
            except Empty:
                await asyncio.sleep(0.1)
    return StreamingResponse(
        event_generator(),
        media_type="text/event-stream",
        headers={
            "Cache-Control": "no-cache",
            "Connection": "keep-alive",
            "X-Accel-Buffering": "no"
        }
    )

@app.post("/api/workload/patch-resources")
async def patch_workload_resources(
    namespace: str,
    workload_kind: str,
    workload_name: str,
    container_name: str,
    request_cpu: str,
    request_memory: str,
    limit_cpu: str,
    limit_memory: str
):
    """
    Patch resource limits pada parent workload (Deployment/StatefulSet/DaemonSet).
    Pod akan restart otomatis dengan resource policy baru.
    """
    if v1_apps_client is None:
        raise HTTPException(status_code=500, detail="K8s client not initialized")
    
    try:
        def parse_cpu(val):
            if val.endswith('m'): return val
            return f"{val}m"
        
        def parse_memory(val):
            if val.endswith('Mi') or val.endswith('Gi') or val.endswith('Ki'): return val
            return f"{val}Mi"
        
        resources = {
            "requests": {
                "cpu": parse_cpu(request_cpu),
                "memory": parse_memory(request_memory)
            },
            "limits": {
                "cpu": parse_cpu(limit_cpu),
                "memory": parse_memory(limit_memory)
            }
        }
        
        if workload_kind == "Deployment":
            body = {"spec": {"template": {"spec": {"containers": [{"name": container_name, "resources": resources}]}}}}
            v1_apps_client.patch_namespaced_deployment(name=workload_name, namespace=namespace, body=body)
        elif workload_kind == "StatefulSet":
            body = {"spec": {"template": {"spec": {"containers": [{"name": container_name, "resources": resources}]}}}}
            v1_apps_client.patch_namespaced_stateful_set(name=workload_name, namespace=namespace, body=body)
        elif workload_kind == "DaemonSet":
            body = {"spec": {"template": {"spec": {"containers": [{"name": container_name, "resources": resources}]}}}}
            v1_apps_client.patch_namespaced_daemon_set(name=workload_name, namespace=namespace, body=body)
        else:
            raise HTTPException(status_code=400, detail=f"Unsupported workload kind: {workload_kind}")
        
        logger.info(f"✅ Patched {workload_kind}/{workload_name} in {namespace}")
        return {"status": "success", "message": f"Resource policy updated for {workload_kind}/{workload_name}. Pod will restart automatically."}
        
    except ApiException as e:
        logger.error(f"⛔ Patch failed: {e.body}")
        raise HTTPException(status_code=e.status, detail=f"Kubernetes API error: {e.reason}")
    except Exception as e:
        logger.error(f"⛔ Patch error: {e}")
        raise HTTPException(status_code=500, detail=str(e))

@app.get("/api/export/csv")
async def export_csv(namespace: Optional[str] = Query(None)):
    with pods_lock:
        pod_list = list(pods.values())
    if namespace:
        pod_list = [p for p in pod_list if p["namespace"] == namespace]
    with metrics_lock:
        for pod in pod_list:
            key = f"{pod['namespace']}/{pod['name']}"
            if key in metrics_cache:
                pod["cpu_usage"] = metrics_cache[key]["cpu_usage"]
                pod["mem_usage"] = metrics_cache[key]["mem_usage"]
    pod_list.sort(key=lambda x: (x["namespace"], x["name"]))
    output = io.StringIO()
    writer = csv.writer(output)
    writer.writerow([
        "Namespace", "Pod Name", "Status", "Node", "Workload Kind", "Workload Name",
        "Resource Policy (Req/Lim)", "CPU Usage", "Memory Usage", "Exported At"
    ])
    exported_at = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    for p in pod_list:
        writer.writerow([
            p["namespace"], p["name"], p["status"], p["node"],
            p.get("workload_kind", "N/A"), p.get("workload_name", "N/A"),
            "Yes" if p["has_resources"] else "No",
            p["cpu_usage"], p["mem_usage"], exported_at
        ])
    output.seek(0)
    filename = f"k8s-pods{'-' + namespace if namespace else ''}-{datetime.now().strftime('%Y%m%d-%H%M%S')}.csv"
    return StreamingResponse(
        iter([output.getvalue()]),
        media_type="text/csv",
        headers={"Content-Disposition": f"attachment; filename={filename}"}
    )

@app.get("/api/namespaces")
async def get_namespaces():
    with pods_lock:
        namespaces = sorted(set(pod["namespace"] for pod in pods.values()))
    return {"namespaces": namespaces}

@app.get("/api/health")
async def health_check():
    with pods_lock: pod_count = len(pods)
    with metrics_lock: metrics_count = len(metrics_cache)
    return JSONResponse({
        "pods_tracked": pod_count,
        "metrics_cached": metrics_count,
        "queue_size": update_queue.qsize(),
        "watch_error": watch_error or None,
        "metrics_error": metrics_error or None,
        "watch_started": watch_started,
        "status": "ok" if not watch_error and pod_count > 0 else "degraded"
    })

@app.get("/", response_class=HTMLResponse)
async def get_ui():
    return HTMLResponse(content=UI_HTML)

UI_HTML = """<!DOCTYPE html>
<html lang="id">
<head>
    <meta charset="UTF-8">
    <meta name="viewport" content="width=device-width, initial-scale=1.0">
    <title>K8s Pod Monitor (SSE)</title>
    <style>
        :root { --bg: #0b1120; --card: #151f32; --text: #e2e8f0; --muted: #94a3b8; --accent: #38bdf8; --border: #1e293b; --success: #22c55e; --warn: #f59e0b; --error: #ef4444; }
        * { box-sizing: border-box; }
        body { margin: 0; font-family: system-ui, -apple-system, sans-serif; background: var(--bg); color: var(--text); line-height: 1.5; }
        header { background: var(--card); padding: 1rem 1.5rem; border-bottom: 1px solid var(--border); display: flex; justify-content: space-between; align-items: center; flex-wrap: wrap; gap: 0.5rem; }
        h1 { margin: 0; font-size: 1.25rem; font-weight: 600; }
        .status-badge { display: inline-flex; align-items: center; gap: 0.5rem; padding: 0.25rem 0.75rem; border-radius: 999px; font-size: 0.8rem; font-weight: 500; background: #1e293b; border: 1px solid var(--border); }
        .dot { width: 8px; height: 8px; border-radius: 50%; background: var(--muted); }
        .dot.live { background: var(--success); box-shadow: 0 0 0 2px rgba(34,197,94,0.3); animation: pulse 2s infinite; }
        .dot.error { background: var(--error); }
        @keyframes pulse { 0%, 100% { opacity: 1; } 50% { opacity: 0.5; } }
        .container { max-width: 1600px; margin: 1.5rem auto; padding: 0 1rem; }
        .controls { display: flex; gap: 0.75rem; margin-bottom: 1rem; flex-wrap: wrap; align-items: center; }
        .controls select, .controls button { padding: 0.5rem 1rem; border-radius: 0.375rem; border: 1px solid var(--border); background: var(--card); color: var(--text); font-size: 0.9rem; cursor: pointer; }
        .controls select:hover, .controls button:hover { border-color: var(--accent); }
        .controls button { background: var(--accent); color: #0b1120; font-weight: 500; border: none; }
        .controls button:disabled { opacity: 0.5; cursor: not-allowed; }
        table { width: 100%; border-collapse: collapse; background: var(--card); border-radius: 0.5rem; overflow: hidden; border: 1px solid var(--border); }
        th, td { padding: 0.75rem 1rem; text-align: left; border-bottom: 1px solid var(--border); white-space: nowrap; }
        th { background: #0f172a; font-weight: 500; color: var(--muted); position: sticky; top: 0; z-index: 1; }
        tr:hover { background: #1e293b; }
        code { background: #0f172a; padding: 0.15rem 0.4rem; border-radius: 0.25rem; font-size: 0.85em; color: var(--accent); }
        .status { font-weight: 500; text-transform: capitalize; }
        .status.Running { color: var(--success); }
        .status.Pending { color: var(--warn); }
        .status.Failed, .status.Error, .status.CrashLoopBackOff { color: var(--error); }
        .badge { padding: 2px 8px; border-radius: 4px; font-size: 0.75em; font-weight: 600; }
        .badge-yes { background: rgba(34,197,94,0.15); color: #4ade80; border: 1px solid #4ade80; }
        .badge-no { background: rgba(239,68,68,0.15); color: #f87171; border: 1px solid #f87171; }
        .metric { font-family: 'SF Mono', Monaco, monospace; color: var(--accent); }
        .empty { text-align: center; padding: 2rem; color: var(--muted); }
        .error-box { background: rgba(239,68,68,0.1); border: 1px solid var(--error); border-radius: 0.5rem; padding: 1rem; margin: 1rem 0; color: #fca5a5; font-size: 0.9rem; }
        .warn-box { background: rgba(245,158,11,0.1); border: 1px solid var(--warn); border-radius: 0.5rem; padding: 1rem; margin: 1rem 0; color: #fcd34d; font-size: 0.9rem; }
        footer { text-align: center; padding: 1.5rem; color: var(--muted); font-size: 0.8rem; border-top: 1px solid var(--border); margin-top: 2rem; }
        .modal-overlay { position: fixed; top: 0; left: 0; right: 0; bottom: 0; background: rgba(0,0,0,0.7); display: none; justify-content: center; align-items: center; z-index: 1000; }
        .modal-overlay.active { display: flex; }
        .modal { background: var(--card); border: 1px solid var(--border); border-radius: 0.5rem; padding: 1.5rem; width: 90%; max-width: 500px; box-shadow: 0 20px 50px rgba(0,0,0,0.5); }
        .modal h2 { margin: 0 0 1rem 0; font-size: 1.25rem; color: var(--text); }
        .modal-form { display: grid; grid-template-columns: 1fr 1fr; gap: 1rem; }
        .form-group { display: flex; flex-direction: column; gap: 0.5rem; }
        .form-group label { font-size: 0.85rem; color: var(--muted); }
        .form-group input { padding: 0.5rem; border: 1px solid var(--border); border-radius: 0.375rem; background: var(--bg); color: var(--text); font-size: 0.9rem; }
        .form-group input:focus { outline: none; border-color: var(--accent); }
        .modal-actions { display: flex; gap: 0.75rem; margin-top: 1.5rem; justify-content: flex-end; }
        .modal-actions button { padding: 0.5rem 1.5rem; border-radius: 0.375rem; border: none; font-weight: 500; cursor: pointer; }
        .btn-cancel { background: var(--border); color: var(--text); }
        .btn-submit { background: var(--success); color: #0b1120; }
        .btn-submit:disabled { opacity: 0.5; cursor: not-allowed; }
        .modal-info { background: rgba(56,189,248,0.1); border: 1px solid var(--accent); border-radius: 0.375rem; padding: 0.75rem; margin-bottom: 1rem; font-size: 0.85rem; color: var(--accent); }
        .action-btn { padding: 0.35rem 0.75rem; border-radius: 0.25rem; border: none; font-size: 0.75rem; font-weight: 500; cursor: pointer; }
        .btn-add-policy { background: var(--warn); color: #0b1120; }
        .btn-add-policy:hover { opacity: 0.9; }
        @media (max-width: 768px) { table { font-size: 0.85rem; } th, td { padding: 0.5rem 0.75rem; } .controls { flex-direction: column; align-items: stretch; } .modal-form { grid-template-columns: 1fr; } }
    </style>
</head>
<body>
    <header>
        <h1>🐳 Kubernetes Pod Monitor</h1>
        <span class="status-badge"><span id="statusDot" class="dot"></span><span id="statusText">Connecting...</span></span>
    </header>
    <div class="container">
        <div id="errorBox" class="error-box" style="display:none;"></div>
        <div id="warnBox" class="warn-box" style="display:none;"></div>
        <div class="controls">
            <select id="namespaceFilter" title="Filter by namespace">
                <option value="">🌐 All Namespaces</option>
            </select>
            <button id="exportBtn" onclick="exportCSV()">📥 Export CSV</button>
            <span id="podCount" style="color: var(--muted); font-size: 0.9rem; margin-left: auto;"></span>
        </div>
        <table>
            <thead>
                <tr>
                    <th>Namespace</th>
                    <th>Pod Name</th>
                    <th>Status</th>
                    <th>Node</th>
                    <th>Workload Status</th>
                    <th>Resource Policy</th>
                    <th>CPU Usage</th>
                    <th>Memory Usage</th>
                    <th>Action</th>
                </tr>
            </thead>
            <tbody id="podTable"></tbody>
        </table>
        <div id="emptyState" class="empty" style="display:none;">⏳ Menunggu data pod...</div>
    </div>
    <footer>SSE • Auto-reconnect • <a href="/api/health" style="color:var(--accent)" target="_blank">/api/health</a></footer>

    <!-- Modal Popup untuk Add Resource Policy -->
    <div id="resourceModal" class="modal-overlay">
        <div class="modal">
            <h2>🔧 Add Resource Policy</h2>
            <div class="modal-info">
                <strong>Note:</strong> Pod tidak dapat dimodifikasi langsung. Resource policy akan diterapkan ke 
                <span id="modalWorkloadKind" style="font-weight:600"></span> 
                <span id="modalWorkloadName" style="font-weight:600"></span>. 
                Pod akan restart otomatis setelah submit.
            </div>
            <form id="resourceForm" class="modal-form">
                <input type="hidden" id="modalNamespace">
                <input type="hidden" id="modalWorkloadKindInput">
                <input type="hidden" id="modalWorkloadNameInput">
                <input type="hidden" id="modalContainerName">
                <div class="form-group">
                    <label>Request CPU (e.g., 100m)</label>
                    <input type="text" id="requestCpu" placeholder="100m" required pattern="[0-9]+m?">
                </div>
                <div class="form-group">
                    <label>Request Memory (e.g., 128Mi)</label>
                    <input type="text" id="requestMemory" placeholder="128Mi" required pattern="[0-9]+(Mi|Gi|Ki)?">
                </div>
                <div class="form-group">
                    <label>Limit CPU (e.g., 500m)</label>
                    <input type="text" id="limitCpu" placeholder="500m" required pattern="[0-9]+m?">
                </div>
                <div class="form-group">
                    <label>Limit Memory (e.g., 512Mi)</label>
                    <input type="text" id="limitMemory" placeholder="512Mi" required pattern="[0-9]+(Mi|Gi|Ki)?">
                </div>
            </form>
            <div class="modal-actions">
                <button type="button" class="btn-cancel" onclick="closeModal()">Cancel</button>
                <button type="button" class="btn-submit" id="submitResourceBtn" onclick="submitResourcePolicy()">Submit</button>
            </div>
        </div>
    </div>

    <script>
        const tableBody = document.getElementById('podTable');
        const emptyState = document.getElementById('emptyState');
        const errorBox = document.getElementById('errorBox');
        const warnBox = document.getElementById('warnBox');
        const statusDot = document.getElementById('statusDot');
        const statusText = document.getElementById('statusText');
        const namespaceFilter = document.getElementById('namespaceFilter');
        const exportBtn = document.getElementById('exportBtn');
        const podCount = document.getElementById('podCount');
        const resourceModal = document.getElementById('resourceModal');
        const submitResourceBtn = document.getElementById('submitResourceBtn');
        const podMap = new Map();
        let currentNamespace = "";
        let evtSource = null;

        async function loadNamespaces() {
            try {
                const res = await fetch('/api/namespaces');
                const data = await res.json();
                namespaceFilter.innerHTML = '<option value="">🌐 All Namespaces</option>';
                data.namespaces.forEach(ns => {
                    const opt = document.createElement('option');
                    opt.value = ns;
                    opt.textContent = ns;
                    namespaceFilter.appendChild(opt);
                });
            } catch (e) { console.warn('⚠️ Failed to load namespaces:', e); }
        }

        function connectSSE(ns = "") {
            if (evtSource) evtSource.close();
            const url = ns ? `/stream?namespace=${encodeURIComponent(ns)}` : '/stream';
            evtSource = new EventSource(url);
            evtSource.onopen = () => { 
                statusDot.className = 'dot live'; 
                statusText.textContent = 'Live' + (ns ? ` • ${ns}` : ''); 
            };
            evtSource.onerror = () => { 
                statusDot.className = 'dot error'; 
                statusText.textContent = 'Disconnected'; 
            };
            evtSource.onmessage = (e) => {
                try {
                    const p = JSON.parse(e.data);
                    const key = `${p.namespace}/${p.name}`;
                    if (p.event === 'DELETED') podMap.delete(key);
                    else podMap.set(key, p);
                    renderTable();
                } catch (err) { console.error('❌ Parse error:', err, e.data); }
            };
        }

        namespaceFilter.addEventListener('change', (e) => {
            currentNamespace = e.target.value;
            connectSSE(currentNamespace);
            renderTable();
        });

        async function exportCSV() {
            exportBtn.disabled = true;
            exportBtn.textContent = '⏳ Exporting...';
            const url = currentNamespace 
                ? `/api/export/csv?namespace=${encodeURIComponent(currentNamespace)}`
                : '/api/export/csv';
            window.location.href = url;
            setTimeout(() => { exportBtn.textContent = '📥 Export CSV'; exportBtn.disabled = false; }, 2000);
        }

        // ✅ Buka Modal saat tombol "Add Resource Policy" diklik
        function openModal(pod) {
            document.getElementById('modalNamespace').value = pod.namespace;
            document.getElementById('modalWorkloadKindInput').value = pod.workload_kind;
            document.getElementById('modalWorkloadNameInput').value = pod.workload_name;
            document.getElementById('modalContainerName').value = pod.container_name;
            document.getElementById('modalWorkloadKind').textContent = pod.workload_kind;
            document.getElementById('modalWorkloadName').textContent = pod.workload_name;
            document.getElementById('requestCpu').value = '100m';
            document.getElementById('requestMemory').value = '128Mi';
            document.getElementById('limitCpu').value = '500m';
            document.getElementById('limitMemory').value = '512Mi';
            resourceModal.classList.add('active');
        }

        function closeModal() {
            resourceModal.classList.remove('active');
        }

        // ✅ Submit Resource Policy ke Backend
        async function submitResourcePolicy() {
            submitResourceBtn.disabled = true;
            submitResourceBtn.textContent = '⏳ Applying...';
            const payload = {
                namespace: document.getElementById('modalNamespace').value,
                workload_kind: document.getElementById('modalWorkloadKindInput').value,
                workload_name: document.getElementById('modalWorkloadNameInput').value,
                container_name: document.getElementById('modalContainerName').value,
                request_cpu: document.getElementById('requestCpu').value,
                request_memory: document.getElementById('requestMemory').value,
                limit_cpu: document.getElementById('limitCpu').value,
                limit_memory: document.getElementById('limitMemory').value
            };
            try {
                const res = await fetch('/api/workload/patch-resources', {
                    method: 'POST',
                    headers: { 'Content-Type': 'application/json' },
                    body: JSON.stringify(payload)
                });
                const data = await res.json();
                if (res.ok) {
                    alert('✅ ' + data.message);
                    closeModal();
                } else {
                    alert('❌ Error: ' + (data.detail || 'Failed to patch workload'));
                }
            } catch (e) {
                alert('❌ Network error: ' + e.message);
            } finally {
                submitResourceBtn.disabled = false;
                submitResourceBtn.textContent = 'Submit';
            }
        }

        setInterval(async () => {
            try {
                const res = await fetch('/api/health');
                const data = await res.json();
                if (data.watch_error && !data.watch_error.includes('interrupted')) {
                    errorBox.style.display = 'block';
                    errorBox.innerHTML = `<strong>⛔ Watch Error:</strong><br>${data.watch_error}`;
                } else { errorBox.style.display = 'none'; }
                if (data.metrics_error && data.metrics_error.includes('not ready')) {
                    warnBox.style.display = 'block';
                    warnBox.innerHTML = `<strong>⚠️ Metrics Warning:</strong><br>Metrics Server belum ready.`;
                } else { warnBox.style.display = 'none'; }
            } catch(e) {}
        }, 5000);

        // ✅ LOGIKA: Tampilkan tombol "Add Resource Policy" jika Resource Policy = No
        function renderTable() {
            tableBody.innerHTML = '';
            const filteredPods = currentNamespace 
                ? Array.from(podMap.values()).filter(p => p.namespace === currentNamespace)
                : Array.from(podMap.values());
            if (filteredPods.length === 0) { 
                emptyState.style.display = 'block'; 
                podCount.textContent = '';
                return; 
            }
            emptyState.style.display = 'none';
            podCount.textContent = `📊 ${filteredPods.length} pod${filteredPods.length>1?'s':''} displayed`;
            const sorted = filteredPods.sort((a,b) => a.namespace.localeCompare(b.namespace) || a.name.localeCompare(b.name));
            const frag = document.createDocumentFragment();
            for (const p of sorted) {
                const row = document.createElement('tr');
                
                // Badge Resource Policy
                const badge = p.has_resources 
                    ? '<span class="badge badge-yes">Yes</span>' 
                    : '<span class="badge badge-no">No</span>';
                
                // Workload Status (kosong sesuai request)
                const workloadStatus = '-';
                
                // ✅ LOGIKA ACTION BUTTON:
                // Jika Resource Policy = No (has_resources = false) DAN ada parent workload
                // → Tampilkan tombol "Add Resource Policy"
                let actionHtml = '-';
                if (!p.has_resources && p.workload_kind !== 'Standalone Pod') {
                    actionHtml = `<button class="action-btn btn-add-policy" onclick='openModal(${JSON.stringify(p).replace(/'/g, "&#39;")})'>➕ Add Resource Policy</button>`;
                } else if (p.has_resources) {
                    // Resource Policy = Yes → tidak perlu action
                    actionHtml = '<span style="color:var(--muted);font-size:0.75rem">Already configured</span>';
                } else if (p.workload_kind === 'Standalone Pod') {
                    // Standalone Pod → tidak bisa patch
                    actionHtml = '<span style="color:var(--muted);font-size:0.75rem">No parent workload</span>';
                }
                
                row.innerHTML = `
                    <td><code>${p.namespace}</code></td>
                    <td><strong>${p.name}</strong></td>
                    <td class="status ${p.status}">${p.status}</td>
                    <td>${p.node}</td>
                    <td style="color:var(--muted)">${workloadStatus}</td>
                    <td>${badge}</td>
                    <td class="metric">${p.cpu_usage}</td>
                    <td class="metric">${p.mem_usage}</td>
                    <td>${actionHtml}</td>
                `;
                frag.appendChild(row);
            }
            tableBody.appendChild(frag);
        }

        loadNamespaces().then(() => { connectSSE(); renderTable(); });
    </script>
</body>
</html>"""

if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=8000, workers=1)
