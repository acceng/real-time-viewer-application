# app/ui/dashboard.py

UI_HTML = """<!DOCTYPE html>
<html lang="id">
<head>
    <meta charset="UTF-8">
    <meta name="viewport" content="width=device-width, initial-scale=1.0">
    <title>Kubernetes Pod Monitor</title>
    <style>
        :root {
            --bg: #0b1120;
            --card: #151f32;
            --text: #e2e8f0;
            --muted: #94a3b8;
            --accent: #38bdf8;
            --border: #1e293b;
            --success: #22c55e;
            --warn: #f59e0b;
            --error: #ef4444;
        }
        * { box-sizing: border-box; margin: 0; padding: 0; }
        body {
            font-family: system-ui, -apple-system, sans-serif;
            background: var(--bg);
            color: var(--text);
            line-height: 1.5;
        }
        header {
            background: var(--card);
            padding: 1rem 1.5rem;
            border-bottom: 1px solid var(--border);
            display: flex;
            justify-content: space-between;
            align-items: center;
            flex-wrap: wrap;
            gap: 0.5rem;
        }
        h1 { font-size: 1.25rem; font-weight: 600; }
        .status-badge {
            display: inline-flex;
            align-items: center;
            gap: 0.5rem;
            padding: 0.25rem 0.75rem;
            border-radius: 999px;
            font-size: 0.8rem;
            font-weight: 500;
            background: #1e293b;
            border: 1px solid var(--border);
        }
        .dot { width: 8px; height: 8px; border-radius: 50%; background: var(--muted); }
        .dot.live {
            background: var(--success);
            box-shadow: 0 0 0 2px rgba(34,197,94,0.3);
            animation: pulse 2s infinite;
        }
        .dot.error { background: var(--error); }
        @keyframes pulse { 0%, 100% { opacity: 1; } 50% { opacity: 0.5; } }
        .container { max-width: 1600px; margin: 1.5rem auto; padding: 0 1rem; }
        table {
            width: 100%;
            border-collapse: collapse;
            background: var(--card);
            border-radius: 0.5rem;
            overflow: hidden;
            border: 1px solid var(--border);
        }
        th, td {
            padding: 0.75rem 1rem;
            text-align: left;
            border-bottom: 1px solid var(--border);
            white-space: nowrap;
        }
        th {
            background: #0f172a;
            font-weight: 500;
            color: var(--muted);
            position: sticky;
            top: 0;
            z-index: 1;
        }
        tr:hover { background: #1e293b; }
        code {
            background: #0f172a;
            padding: 0.15rem 0.4rem;
            border-radius: 0.25rem;
            font-size: 0.85em;
            color: var(--accent);
        }
        .status { font-weight: 500; text-transform: capitalize; }
        .status.Running { color: var(--success); }
        .status.Pending { color: var(--warn); }
        .status.Failed, .status.Error, .status.CrashLoopBackOff { color: var(--error); }
        .badge {
            padding: 2px 8px;
            border-radius: 4px;
            font-size: 0.75em;
            font-weight: 600;
        }
        .badge-yes {
            background: rgba(34,197,94,0.15);
            color: #4ade80;
            border: 1px solid #4ade80;
        }
        .badge-no {
            background: rgba(239,68,68,0.15);
            color: #f87171;
            border: 1px solid #f87171;
        }
        .metric {
            font-family: 'SF Mono', Monaco, monospace;
            color: var(--accent);
        }
        .empty {
            text-align: center;
            padding: 2rem;
            color: var(--muted);
        }
        .error-box {
            background: rgba(239,68,68,0.1);
            border: 1px solid var(--error);
            border-radius: 0.5rem;
            padding: 1rem;
            margin: 1rem 0;
            color: #fca5a5;
            font-size: 0.9rem;
        }
        .warn-box {
            background: rgba(245,158,11,0.1);
            border: 1px solid var(--warn);
            border-radius: 0.5rem;
            padding: 1rem;
            margin: 1rem 0;
            color: #fcd34d;
            font-size: 0.9rem;
        }
        footer {
            text-align: center;
            padding: 1.5rem;
            color: var(--muted);
            font-size: 0.8rem;
            border-top: 1px solid var(--border);
            margin-top: 2rem;
        }
    </style>
</head>
<body>
    <header>
        <h1>Kubernetes Pod Monitor</h1>
        <span class="status-badge">
            <span id="statusDot" class="dot"></span>
            <span id="statusText">Connecting...</span>
        </span>
    </header>
    <div class="container">
        <div id="errorBox" class="error-box" style="display:none;"></div>
        <div id="warnBox" class="warn-box" style="display:none;"></div>
        <table>
            <thead>
                <tr>
                    <th>Namespace</th>
                    <th>Pod Name</th>
                    <th>Status</th>
                    <th>Node</th>
                    <th>Restarts</th>
                    <th>Resource Policy</th>
                    <th>CPU</th>
                    <th>Memory</th>
                    <th>Age</th>
                </tr>
            </thead>
            <tbody id="podTable"></tbody>
        </table>
        <div id="emptyState" class="empty" style="display:none;">Waiting for pod data...</div>
    </div>
    <footer>
        SSE Stream | Auto-reconnect | 
        <a href="/api/health" style="color:var(--accent)" target="_blank">/api/health</a>
    </footer>
    <script>
        const tableBody = document.getElementById('podTable');
        const emptyState = document.getElementById('emptyState');
        const errorBox = document.getElementById('errorBox');
        const warnBox = document.getElementById('warnBox');
        const statusDot = document.getElementById('statusDot');
        const statusText = document.getElementById('statusText');
        const podMap = new Map();
        
        const evtSource = new EventSource('/stream');
        
        evtSource.onopen = function() {
            statusDot.className = 'dot live';
            statusText.textContent = 'Live';
            console.log('SSE connected');
        };
        
        evtSource.onerror = function() {
            statusDot.className = 'dot error';
            statusText.textContent = 'Disconnected';
            console.warn('SSE connection error');
        };
        
        evtSource.onmessage = function(e) {
            try {
                const p = JSON.parse(e.data);
                const key = p.namespace + '/' + p.name;
                if (p.event === 'DELETED') {
                    podMap.delete(key);
                } else {
                    podMap.set(key, p);
                }
                renderTable();
            } catch (err) {
                console.error('Parse error:', err, e.data);
            }
        };
        
        setInterval(async function() {
            try {
                const res = await fetch('/api/health');
                const data = await res.json();
                if (data.watch_error && !data.watch_error.includes('interrupted')) {
                    errorBox.style.display = 'block';
                    errorBox.innerHTML = '<strong>Watch Error:</strong><br>' + data.watch_error;
                } else {
                    errorBox.style.display = 'none';
                }
                if (data.metrics_error && data.metrics_error.includes('not ready')) {
                    warnBox.style.display = 'block';
                    warnBox.innerHTML = '<strong>Metrics Warning:</strong><br>Metrics Server not ready. CPU/Memory will show N/A.';
                } else if (data.metrics_error && !data.metrics_error.includes('not installed')) {
                    warnBox.style.display = 'block';
                    warnBox.innerHTML = '<strong>Metrics Warning:</strong><br>' + data.metrics_error;
                } else {
                    warnBox.style.display = 'none';
                }
            } catch(e) {}
        }, 5000);
        
        function renderTable() {
            tableBody.innerHTML = '';
            if (podMap.size === 0) {
                emptyState.style.display = 'block';
                return;
            }
            emptyState.style.display = 'none';
            
            const sorted = Array.from(podMap.values()).sort(function(a, b) {
                if (a.namespace !== b.namespace) return a.namespace.localeCompare(b.namespace);
                return a.name.localeCompare(b.name);
            });
            
            const frag = document.createDocumentFragment();
            for (const p of sorted) {
                const row = document.createElement('tr');
                const badge = p.has_resources 
                    ? '<span class="badge badge-yes">Yes</span>' 
                    : '<span class="badge badge-no">No</span>';
                row.innerHTML = 
                    '<td><code>' + p.namespace + '</code></td>' +
                    '<td><strong>' + p.name + '</strong></td>' +
                    '<td class="status ' + p.status + '">' + p.status + '</td>' +
                    '<td>' + p.node + '</td>' +
                    '<td style="color:' + (p.restarts > 0 ? '#f87171' : 'inherit') + '">' + p.restarts + '</td>' +
                    '<td>' + badge + '</td>' +
                    '<td class="metric">' + p.cpu_usage + '</td>' +
                    '<td class="metric">' + p.mem_usage + '</td>' +
                    '<td style="color:var(--muted)">' + p.age + '</td>';
                frag.appendChild(row);
            }
            tableBody.appendChild(frag);
        }
    </script>
</body>
</html>"""