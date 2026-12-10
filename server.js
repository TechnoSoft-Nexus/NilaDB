const http = require("http");
const fs = require("fs");
const path = require("path");
const crypto = require("crypto");

const PORT = process.env.PORT || 8080;
const LOG_PATH = path.join(__dirname, "niladb.log");
const PROJECTS_PATH = path.join(__dirname, "niladb.projects.json");

// Load or initialize multi-tenant project registry
let registry = { projects: {} };
if (fs.existsSync(PROJECTS_PATH)) {
  registry = JSON.parse(fs.readFileSync(PROJECTS_PATH, "utf8"));
} else {
  const defaultService = "nl_service_" + crypto.randomBytes(16).toString("hex");
  const defaultPublic = "nl_anon_" + crypto.randomBytes(12).toString("hex");
  registry.projects["default"] = {
    id: "default",
    name: "Admin Workspace",
    serviceKey: defaultService,
    publicKey: defaultPublic,
    createdAt: new Date().toISOString(),
  };
  fs.writeFileSync(PROJECTS_PATH, JSON.stringify(registry, null, 2));
}

function saveRegistry() {
  fs.writeFileSync(PROJECTS_PATH, JSON.stringify(registry, null, 2));
}

const store = new Map();
const meters = new Map();
const subscribers = new Set();

function scopeKey(projectId, ns) {
  return `${projectId}:${ns}`;
}

function meterFor(projectId, ns) {
  const sk = scopeKey(projectId, ns);
  if (!meters.has(sk)) meters.set(sk, { reads: 0, writes: 0, bytes: 0 });
  return meters.get(sk);
}

function namespaceFor(projectId, ns) {
  const sk = scopeKey(projectId, ns);
  if (!store.has(sk)) store.set(sk, new Map());
  return store.get(sk);
}

// Replay WAL on startup
if (fs.existsSync(LOG_PATH)) {
  const rows = fs.readFileSync(LOG_PATH, "utf8").split("\n").filter(Boolean);
  for (const row of rows) {
    try {
      const { op, pid = "default", ns, key, val } = JSON.parse(row);
      const db = namespaceFor(pid, ns);
      const m = meterFor(pid, ns);
      if (op === "PUT") {
        if (db.has(key)) m.bytes -= Buffer.byteLength(key + JSON.stringify(db.get(key)));
        db.set(key, val);
        m.bytes += Buffer.byteLength(key + JSON.stringify(val));
      } else if (op === "DEL" && db.has(key)) {
        m.bytes -= Buffer.byteLength(key + JSON.stringify(db.get(key)));
        db.delete(key);
      }
    } catch (_) {}
  }
}

function broadcast(pid, ns, event) {
  const payload = `data: ${JSON.stringify(event)}\n\n`;
  for (const client of subscribers) {
    if (client.pid === pid && client.ns === ns) client.res.write(payload);
  }
}

function put(pid, ns, key, val) {
  fs.appendFileSync(LOG_PATH, JSON.stringify({ op: "PUT", pid, ns, key, val }) + "\n");
  const db = namespaceFor(pid, ns);
  const m = meterFor(pid, ns);
  if (db.has(key)) m.bytes -= Buffer.byteLength(key + JSON.stringify(db.get(key)));
  db.set(key, val);
  m.bytes += Buffer.byteLength(key + JSON.stringify(val));
  m.writes += 1;
  broadcast(pid, ns, { type: "UPSERT", namespace: ns, key, value: val });
}

function get(pid, ns, key) {
  meterFor(pid, ns).reads += 1;
  return namespaceFor(pid, ns).get(key);
}

function del(pid, ns, key) {
  fs.appendFileSync(LOG_PATH, JSON.stringify({ op: "DEL", pid, ns, key }) + "\n");
  const db = namespaceFor(pid, ns);
  const m = meterFor(pid, ns);
  m.writes += 1;
  if (!db.has(key)) return false;
  m.bytes -= Buffer.byteLength(key + JSON.stringify(db.get(key)));
  db.delete(key);
  broadcast(pid, ns, { type: "DELETE", namespace: ns, key });
  return true;
}

function listAll(pid, ns) {
  const items = [];
  for (const [k, v] of namespaceFor(pid, ns).entries()) {
    items.push({ key: k, value: v, bytes: Buffer.byteLength(k + JSON.stringify(v)) });
  }
  return items;
}

function stats(pid, ns) {
  const m = meterFor(pid, ns);
  const cost =
    m.reads * 0.00000025 +
    m.writes * 0.000001 +
    (m.bytes / (1024 * 1024 * 1024)) * 0.25;

  return {
    project: pid,
    namespace: ns,
    keys: namespaceFor(pid, ns).size,
    reads: m.reads,
    writes: m.writes,
    bytes: m.bytes,
    costUsd: Number(cost.toFixed(6)),
  };
}

function authenticate(req, urlObj) {
  const auth = req.headers["authorization"] || "";
  const token = auth.startsWith("Bearer ") ? auth.slice(7) : urlObj.searchParams.get("key");
  if (!token) return null;

  for (const proj of Object.values(registry.projects)) {
    if (proj.serviceKey === token) return { project: proj, role: "service" };
    if (proj.publicKey === token) return { project: proj, role: "public" };
  }
  return null;
}

const LANDING_HTML = `<!DOCTYPE html>
<html lang="en">
<head>
  <meta charset="UTF-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1.0" />
  <title>NilaDB — Serverless Key-Value & Realtime Database</title>
  <style>
    :root {
      --bg: #09090b;
      --surface: #111114;
      --border: #27272a;
      --text: #fafafa;
      --muted: #a1a1aa;
      --accent: #8b5cf6;
      --accent-hover: #7c3aed;
      --mono: ui-monospace, SFMono-Regular, Menlo, Monaco, Consolas, monospace;
    }
    * { box-sizing: border-box; }
    body {
      margin: 0;
      background: var(--bg);
      color: var(--text);
      font-family: -apple-system, BlinkMacSystemFont, "Inter", "Segoe UI", sans-serif;
      line-height: 1.6;
    }
    nav {
      max-width: 1020px;
      margin: 0 auto;
      padding: 20px 24px;
      display: flex;
      justify-content: space-between;
      align-items: center;
      border-bottom: 1px solid var(--border);
    }
    .brand { font-weight: 700; font-size: 16px; display: flex; align-items: center; gap: 8px; }
    .dot { width: 8px; height: 8px; border-radius: 50%; background: #22c55e; }
    .nav-links { display: flex; gap: 18px; align-items: center; font-size: 13px; }
    .nav-links a { color: var(--muted); text-decoration: none; }
    .nav-links a:hover { color: var(--text); }
    main { max-width: 1020px; margin: 0 auto; padding: 64px 24px; }
    .hero { max-width: 680px; margin-bottom: 56px; }
    .badge {
      display: inline-block;
      font-family: var(--mono);
      font-size: 12px;
      color: #c4b5fd;
      background: rgba(139, 92, 246, 0.12);
      border: 1px solid rgba(139, 92, 246, 0.3);
      padding: 4px 10px;
      border-radius: 999px;
      margin-bottom: 16px;
    }
    h1 { font-size: 42px; line-height: 1.15; letter-spacing: -0.03em; margin: 0 0 16px; }
    .lead { font-size: 17px; color: var(--muted); margin: 0 0 28px; }
    .signup-box {
      display: flex;
      gap: 10px;
      max-width: 460px;
      margin-bottom: 16px;
    }
    input {
      flex: 1;
      background: var(--surface);
      border: 1px solid var(--border);
      color: var(--text);
      padding: 10px 14px;
      border-radius: 8px;
      font-size: 14px;
    }
    input:focus { outline: none; border-color: var(--accent); }
    button {
      background: var(--accent);
      color: #fff;
      border: none;
      padding: 10px 18px;
      border-radius: 8px;
      font-weight: 600;
      font-size: 14px;
      cursor: pointer;
    }
    button:hover { background: var(--accent-hover); }
    #provision-result {
      display: none;
      background: var(--surface);
      border: 1px solid #3f3f46;
      border-radius: 10px;
      padding: 18px;
      margin-top: 20px;
      font-family: var(--mono);
      font-size: 13px;
    }
    .grid {
      display: grid;
      grid-template-columns: repeat(auto-fit, minmax(280px, 1fr));
      gap: 16px;
      margin-bottom: 56px;
    }
    .card {
      background: var(--surface);
      border: 1px solid var(--border);
      border-radius: 10px;
      padding: 20px;
    }
    .card h3 { margin: 0 0 8px; font-size: 15px; }
    .card p { margin: 0; color: var(--muted); font-size: 13px; }
    pre {
      background: var(--surface);
      border: 1px solid var(--border);
      border-radius: 10px;
      padding: 20px;
      overflow-x: auto;
      font-family: var(--mono);
      font-size: 13px;
      color: #e4e4e7;
    }
    footer {
      max-width: 1020px;
      margin: 0 auto;
      padding: 24px;
      border-top: 1px solid var(--border);
      color: var(--muted);
      font-size: 12px;
      display: flex;
      justify-content: space-between;
    }
  </style>
</head>
<body>
  <nav>
    <div class="brand"><span class="dot"></span> NilaDB</div>
    <div class="nav-links">
      <a href="#quickstart">Quickstart</a>
      <a href="#pricing">Pricing</a>
      <a href="/studio">Open Studio →</a>
    </div>
  </nav>

  <main>
    <div class="hero">
      <div class="badge">Open-Source Serverless BaaS</div>
      <h1>The spreadsheet-speed database for modern apps.</h1>
      <p class="lead">
        Store JSON documents, stream realtime updates over SSE, and edit live records in a spreadsheet grid. Zero-config self-hosting or instant cloud namespaces.
      </p>

      <div class="signup-box">
        <input id="proj-name" placeholder="Project name (e.g. my-saas-app)" />
        <button onclick="createProject()">Create Project</button>
      </div>
      <div style="font-size: 12px; color: var(--muted);">Free tier included · Instant API keys · No credit card required</div>

      <div id="provision-result"></div>
    </div>

    <div class="grid">
      <div class="card">
        <h3>Microsecond Engine</h3>
        <p>In-memory execution paired with an append-only Write-Ahead Log for crash durability.</p>
      </div>
      <div class="card">
        <h3>Inline Grid Studio</h3>
        <p>Inspect, filter, and edit live production keys directly from your browser like a spreadsheet.</p>
      </div>
      <div class="card">
        <h3>Realtime Subscriptions</h3>
        <p>Listen to live UPSERT and DELETE mutations across any namespace using the JS SDK.</p>
      </div>
    </div>

    <section id="quickstart">
      <h2 style="font-size: 20px; margin-bottom: 12px;">3-Line Quickstart</h2>
      <pre>npm install @technosoft-nexus/niladb-js

const { createClient } = require("@technosoft-nexus/niladb-js");
const db = createClient("${"${window.location.origin}"}", "nl_service_your_key");

await db.namespace("prod").set("user:101", { name: "Pranav", role: "founder" });
const { data } = await db.namespace("prod").get("user:101");</pre>
    </section>

    <section id="pricing" style="margin-top: 48px;">
      <h2 style="font-size: 20px; margin-bottom: 12px;">Serverless Usage Pricing</h2>
      <div class="grid">
        <div class="card">
          <h3>Free Tier</h3>
          <p>100,000 reads/mo · 25,000 writes/mo · 250 MB storage · Unlimited namespaces.</p>
        </div>
        <div class="card">
          <h3>Pay-As-You-Go</h3>
          <p>$0.25 per 1M reads · $1.00 per 1M writes · $0.25 per GB-month stored.</p>
        </div>
      </div>
    </section>
  </main>

  <footer>
    <span>Technosoft Nexus International Telecommunications India Private Limited</span>
    <span>NilaDB v0.2</span>
  </footer>

  <script>
    async function createProject() {
      const name = document.getElementById("proj-name").value.trim() || "untitled-project";
      const res = await fetch("/v1/projects", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ name })
      });
      const proj = await res.json();
      const box = document.getElementById("provision-result");
      box.style.display = "block";
      box.innerHTML = \`
        <div style="color:#4ade80;margin-bottom:8px;">✓ Project "\${proj.name}" provisioned</div>
        <div>Service Key (secret): <strong>\${proj.serviceKey}</strong></div>
        <div>Public Key (read-only): <strong>\${proj.publicKey}</strong></div>
        <div style="margin-top:12px;">
          <a href="/studio?key=\${proj.serviceKey}" style="color:#a78bfa;text-decoration:none;font-weight:600;">
            Launch Spreadsheet Studio for this project →
          </a>
        </div>
      \`;
    }
  </script>
</body>
</html>`;

const SHEET_UI = `<!DOCTYPE html>
<html lang="en">
<head>
  <meta charset="UTF-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1.0" />
  <title>NilaDB — Studio</title>
  <style>
    :root {
      --bg: #09090b;
      --surface: #111114;
      --cell-hover: #18181c;
      --cell-focus: #1e1b2e;
      --border: #27272a;
      --text: #fafafa;
      --muted: #71717a;
      --accent: #8b5cf6;
      --danger: #ef4444;
      --mono: ui-monospace, SFMono-Regular, Menlo, Monaco, Consolas, monospace;
    }
    * { box-sizing: border-box; }
    body {
      margin: 0;
      background: var(--bg);
      color: var(--text);
      font-family: -apple-system, BlinkMacSystemFont, "Inter", "Segoe UI", sans-serif;
      font-size: 13px;
      height: 100vh;
      display: flex;
      flex-direction: column;
    }
    header {
      border-bottom: 1px solid var(--border);
      padding: 10px 20px;
      display: flex;
      justify-content: space-between;
      align-items: center;
      background: var(--surface);
    }
    .left-bar { display: flex; align-items: center; gap: 14px; }
    .logo { font-weight: 600; display: flex; align-items: center; gap: 8px; text-decoration: none; color: var(--text); }
    .dot { width: 8px; height: 8px; border-radius: 50%; background: #22c55e; }
    .org { color: var(--muted); font-size: 12px; }
    .toolbar {
      display: flex;
      align-items: center;
      justify-content: space-between;
      padding: 8px 20px;
      border-bottom: 1px solid var(--border);
      background: var(--bg);
      gap: 12px;
      flex-wrap: wrap;
    }
    .tool-group { display: flex; align-items: center; gap: 8px; }
    .pill {
      display: flex;
      align-items: center;
      background: var(--surface);
      border: 1px solid var(--border);
      border-radius: 6px;
      padding: 4px 10px;
      gap: 6px;
    }
    .pill span { color: var(--muted); font-size: 12px; }
    .pill input {
      background: transparent;
      border: none;
      color: var(--text);
      font-family: var(--mono);
      font-size: 12px;
      width: 140px;
    }
    .pill input:focus { outline: none; }
    .key-btn {
      background: var(--surface);
      border: 1px solid var(--border);
      color: #a78bfa;
      padding: 4px 10px;
      border-radius: 6px;
      font-family: var(--mono);
      font-size: 12px;
      cursor: pointer;
    }
    .key-btn:hover { border-color: var(--accent); }
    .stats-strip {
      display: flex;
      gap: 16px;
      font-family: var(--mono);
      font-size: 12px;
      color: var(--muted);
    }
    .stats-strip strong { color: var(--text); font-weight: 500; }
    .sheet-wrap { flex: 1; overflow: auto; }
    table {
      width: 100%;
      border-collapse: collapse;
      table-layout: fixed;
      font-family: var(--mono);
      font-size: 13px;
    }
    th {
      position: sticky;
      top: 0;
      background: var(--surface);
      color: var(--muted);
      font-weight: 500;
      font-size: 12px;
      text-align: left;
      padding: 8px 12px;
      border-bottom: 1px solid var(--border);
      border-right: 1px solid var(--border);
      user-select: none;
      z-index: 2;
    }
    th:last-child { border-right: none; }
    td {
      border-bottom: 1px solid var(--border);
      border-right: 1px solid var(--border);
      padding: 0;
      height: 36px;
      vertical-align: middle;
    }
    td:last-child { border-right: none; }
    .row-num {
      text-align: center;
      color: var(--muted);
      font-size: 11px;
      background: var(--surface);
      user-select: none;
    }
    .cell-input {
      width: 100%;
      height: 100%;
      background: transparent;
      border: 2px solid transparent;
      color: var(--text);
      font-family: var(--mono);
      font-size: 13px;
      padding: 0 12px;
    }
    .cell-input:hover { background: var(--cell-hover); }
    .cell-input:focus {
      outline: none;
      background: var(--cell-focus);
      border-color: var(--accent);
    }
    .type-badge {
      display: inline-block;
      padding: 2px 6px;
      border-radius: 4px;
      font-size: 11px;
      background: #18181b;
      color: #a1a1aa;
      margin-left: 10px;
    }
    .size-cell { color: var(--muted); padding: 0 12px; font-size: 12px; }
    .del-btn {
      width: 100%;
      height: 100%;
      background: transparent;
      border: none;
      color: var(--muted);
      cursor: pointer;
      font-size: 14px;
    }
    .del-btn:hover { color: var(--danger); background: rgba(239, 68, 68, 0.08); }
    .new-row td { background: #0c0c0f; }
    .new-row .cell-input::placeholder { color: #52525b; }
    footer {
      border-top: 1px solid var(--border);
      padding: 6px 20px;
      background: var(--surface);
      display: flex;
      justify-content: space-between;
      font-family: var(--mono);
      font-size: 11px;
      color: var(--muted);
    }
  </style>
</head>
<body>
  <header>
    <div class="left-bar">
      <a href="/" class="logo"><span class="dot"></span> NilaDB</a>
      <span class="org" id="proj-label">Project Console</span>
    </div>
    <div class="stats-strip">
      <span>Rows: <strong id="s-keys">0</strong></span>
      <span>Reads: <strong id="s-reads">0</strong></span>
      <span>Writes: <strong id="s-writes">0</strong></span>
      <span>Size: <strong id="s-bytes">0 B</strong></span>
      <span>Est. Cost: <strong id="s-cost">$0.000000</strong></span>
    </div>
  </header>

  <div class="toolbar">
    <div class="tool-group">
      <div class="pill">
        <span>Service Key</span>
        <input id="api-key" type="password" placeholder="nl_service_..." onchange="saveKeyAndLoad()" />
      </div>
      <div class="pill">
        <span>Namespace</span>
        <input id="ns" value="prod" onchange="loadGrid()" style="width: 100px;" />
      </div>
      <div class="pill">
        <span>Filter</span>
        <input id="filter" placeholder="Search keys..." oninput="renderRows()" style="width: 140px;" />
      </div>
      <button class="key-btn" onclick="copyApiKey()">Copy Key</button>
    </div>
    <div class="org">Click any cell to edit · Press Enter or click outside to save</div>
  </div>

  <div class="sheet-wrap">
    <table>
      <thead>
        <tr>
          <th style="width: 48px; text-align: center;">#</th>
          <th style="width: 28%;">Key</th>
          <th>Value (JSON or Text)</th>
          <th style="width: 90px;">Type</th>
          <th style="width: 85px;">Size</th>
          <th style="width: 44px;"></th>
        </tr>
      </thead>
      <tbody id="grid-body"></tbody>
    </table>
  </div>

  <footer>
    <span id="status-msg">Enter your Service Key to connect</span>
    <span>WAL Engine · Multi-Tenant</span>
  </footer>

  <script>
    let allItems = [];
    const params = new URLSearchParams(window.location.search);
    const keyInput = document.getElementById("api-key");
    keyInput.value = params.get("key") || localStorage.getItem("nl_service_key") || "";

    function activeKey() {
      return keyInput.value.trim();
    }

    function saveKeyAndLoad() {
      localStorage.setItem("nl_service_key", activeKey());
      loadGrid();
    }

    function copyApiKey() {
      navigator.clipboard.writeText(activeKey());
      document.getElementById("status-msg").textContent = "Copied Service API Key";
    }

    function ns() {
      return document.getElementById("ns").value.trim() || "prod";
    }

    function parseSmart(raw) {
      const trimmed = raw.trim();
      if (trimmed === "") return "";
      try { return JSON.parse(trimmed); } catch (_) { return raw; }
    }

    function formatValue(val) {
      return typeof val === "string" ? val : JSON.stringify(val);
    }

    function detectType(val) {
      if (val === null) return "null";
      if (Array.isArray(val)) return "array";
      return typeof val;
    }

    async function saveCell(oldKey, newKey, rawVal) {
      newKey = newKey.trim();
      if (!newKey) { renderRows(); return; }
      const value = parseSmart(rawVal);

      if (oldKey && oldKey !== newKey) {
        await fetch("/v1/kv/" + encodeURIComponent(oldKey), {
          method: "DELETE",
          headers: { "Authorization": "Bearer " + activeKey(), "x-niladb-namespace": ns() }
        });
      }

      const res = await fetch("/v1/kv/" + encodeURIComponent(newKey), {
        method: "PUT",
        headers: {
          "Content-Type": "application/json",
          "Authorization": "Bearer " + activeKey(),
          "x-niladb-namespace": ns()
        },
        body: JSON.stringify({ value })
      });
      const data = await res.json();
      document.getElementById("status-msg").textContent = \`Saved "\${newKey}" in \${data.latency}\`;
      await loadGrid();
    }

    async function removeRow(key) {
      const res = await fetch("/v1/kv/" + encodeURIComponent(key), {
        method: "DELETE",
        headers: { "Authorization": "Bearer " + activeKey(), "x-niladb-namespace": ns() }
      });
      const data = await res.json();
      document.getElementById("status-msg").textContent = \`Deleted "\${key}" in \${data.latency}\`;
      await loadGrid();
    }

    async function insertNewRow() {
      const kInput = document.getElementById("new-key");
      const vInput = document.getElementById("new-val");
      const key = kInput.value.trim();
      if (!key) return;

      await saveCell(null, key, vInput.value);
      kInput.value = "";
      vInput.value = "";
      document.getElementById("new-key").focus();
    }

    function handleKey(e, el) {
      if (e.key === "Enter") { e.preventDefault(); el.blur(); }
      else if (e.key === "Escape") { renderRows(); }
    }

    function handleNewKey(e) {
      if (e.key === "Enter") { e.preventDefault(); insertNewRow(); }
    }

    function renderRows() {
      const query = document.getElementById("filter").value.toLowerCase();
      const filtered = allItems.filter(item =>
        item.key.toLowerCase().includes(query) ||
        formatValue(item.value).toLowerCase().includes(query)
      );

      const tbody = document.getElementById("grid-body");
      tbody.innerHTML = "";

      filtered.forEach((item, idx) => {
        const tr = document.createElement("tr");

        const tdNum = document.createElement("td");
        tdNum.className = "row-num";
        tdNum.textContent = idx + 1;

        const tdKey = document.createElement("td");
        const inKey = document.createElement("input");
        inKey.className = "cell-input";
        inKey.value = item.key;
        inKey.onkeydown = (e) => handleKey(e, inKey);
        inKey.onblur = () => {
          if (inKey.value.trim() !== item.key) saveCell(item.key, inKey.value, inVal.value);
        };
        tdKey.appendChild(inKey);

        const tdVal = document.createElement("td");
        const inVal = document.createElement("input");
        inVal.className = "cell-input";
        inVal.value = formatValue(item.value);
        inVal.onkeydown = (e) => handleKey(e, inVal);
        inVal.onblur = () => {
          if (inVal.value !== formatValue(item.value)) saveCell(item.key, inKey.value, inVal.value);
        };
        tdVal.appendChild(inVal);

        const tdType = document.createElement("td");
        tdType.innerHTML = \`<span class="type-badge">\${detectType(item.value)}</span>\`;

        const tdSize = document.createElement("td");
        tdSize.className = "size-cell";
        tdSize.textContent = item.bytes + " B";

        const tdDel = document.createElement("td");
        const btn = document.createElement("button");
        btn.className = "del-btn";
        btn.title = "Delete row";
        btn.textContent = "×";
        btn.onclick = () => removeRow(item.key);
        tdDel.appendChild(btn);

        tr.append(tdNum, tdKey, tdVal, tdType, tdSize, tdDel);
        tbody.appendChild(tr);
      });

      const addTr = document.createElement("tr");
      addTr.className = "new-row";
      addTr.innerHTML = \`
        <td class="row-num">+</td>
        <td><input id="new-key" class="cell-input" placeholder="New key (e.g. user:101)" onkeydown="handleNewKey(event)" /></td>
        <td><input id="new-val" class="cell-input" placeholder='Value (e.g. {"plan":"pro"} or hello)' onkeydown="handleNewKey(event)" /></td>
        <td><span class="type-badge">new</span></td>
        <td class="size-cell">—</td>
        <td><button class="del-btn" style="color:#8b5cf6" title="Add row" onclick="insertNewRow()">↵</button></td>
      \`;
      tbody.appendChild(addTr);
    }

    async function loadGrid() {
      if (!activeKey()) {
        renderRows();
        return;
      }
      localStorage.setItem("nl_service_key", activeKey());
      const res = await fetch("/v1/inspect", {
        headers: { "Authorization": "Bearer " + activeKey(), "x-niladb-namespace": ns() }
      });
      if (!res.ok) {
        document.getElementById("status-msg").textContent = "Invalid API key";
        return;
      }
      const data = await res.json();
      allItems = data.items;

      document.getElementById("proj-label").textContent = "Project: " + data.projectName;
      document.getElementById("s-keys").textContent = data.stats.keys;
      document.getElementById("s-reads").textContent = data.stats.reads;
      document.getElementById("s-writes").textContent = data.stats.writes;
      document.getElementById("s-bytes").textContent = data.stats.bytes + " B";
      document.getElementById("s-cost").textContent = "$" + data.stats.costUsd.toFixed(6);
      document.getElementById("status-msg").textContent = "Connected · " + data.projectName;

      renderRows();
    }

    loadGrid();
  </script>
</body>
</html>`;

http.createServer((req, res) => {
  res.setHeader("Access-Control-Allow-Origin", "*");
  res.setHeader("Access-Control-Allow-Headers", "Content-Type, Authorization, x-niladb-namespace");
  res.setHeader("Access-Control-Allow-Methods", "GET, POST, PUT, DELETE, OPTIONS");
  if (req.method === "OPTIONS") {
    res.writeHead(204);
    return res.end();
  }

  const start = process.hrtime.bigint();
  const urlObj = new URL(req.url, `http://${req.headers.host}`);
  const ns = req.headers["x-niladb-namespace"] || urlObj.searchParams.get("ns") || "prod";

  if (urlObj.pathname === "/" && req.method === "GET") {
    res.writeHead(200, { "Content-Type": "text/html" });
    return res.end(LANDING_HTML);
  }

  if (urlObj.pathname === "/studio" && req.method === "GET") {
    res.writeHead(200, { "Content-Type": "text/html" });
    return res.end(SHEET_UI);
  }

  // Self-service project signup endpoint
  if (urlObj.pathname === "/v1/projects" && req.method === "POST") {
    let body = "";
    req.on("data", chunk => (body += chunk));
    req.on("end", () => {
      const { name } = JSON.parse(body || "{}");
      const id = "proj_" + crypto.randomBytes(6).toString("hex");
      const project = {
        id,
        name: (name || "untitled-project").slice(0, 48),
        serviceKey: "nl_service_" + crypto.randomBytes(16).toString("hex"),
        publicKey: "nl_anon_" + crypto.randomBytes(12).toString("hex"),
        createdAt: new Date().toISOString(),
      };
      registry.projects[id] = project;
      saveRegistry();
      res.writeHead(201, { "Content-Type": "application/json" });
      res.end(JSON.stringify(project));
    });
    return;
  }

  const auth = authenticate(req, urlObj);
  if (!auth) {
    res.writeHead(401, { "Content-Type": "application/json" });
    return res.end(JSON.stringify({ error: "unauthorized_api_key" }));
  }

  const pid = auth.project.id;

  if (urlObj.pathname === "/v1/realtime" && req.method === "GET") {
    res.writeHead(200, {
      "Content-Type": "text/event-stream",
      "Cache-Control": "no-cache",
      Connection: "keep-alive",
    });
    const client = { pid, ns, res };
    subscribers.add(client);
    req.on("close", () => subscribers.delete(client));
    return;
  }

  if (urlObj.pathname === "/v1/inspect" && req.method === "GET") {
    res.writeHead(200, { "Content-Type": "application/json" });
    return res.end(
      JSON.stringify({
        projectName: auth.project.name,
        items: listAll(pid, ns),
        stats: stats(pid, ns),
      })
    );
  }

  if (urlObj.pathname.startsWith("/v1/kv/")) {
    const key = decodeURIComponent(urlObj.pathname.slice("/v1/kv/".length));
    let body = "";
    req.on("data", chunk => (body += chunk));
    req.on("end", () => {
      let status = 200;
      let payload = {};

      if (req.method === "PUT") {
        if (auth.role !== "service") {
          res.writeHead(403, { "Content-Type": "application/json" });
          return res.end(JSON.stringify({ error: "public_key_read_only" }));
        }
        const { value } = JSON.parse(body || "{}");
        put(pid, ns, key, value);
        payload = { ok: true, key };
      } else if (req.method === "GET") {
        const value = get(pid, ns, key);
        if (value === undefined) {
          status = 404;
          payload = { error: "not_found" };
        } else {
          payload = { key, value };
        }
      } else if (req.method === "DELETE") {
        if (auth.role !== "service") {
          res.writeHead(403, { "Content-Type": "application/json" });
          return res.end(JSON.stringify({ error: "public_key_read_only" }));
        }
        payload = { deleted: del(pid, ns, key) };
      }

      const us = (Number(process.hrtime.bigint() - start) / 1000).toFixed(1);
      res.writeHead(status, { "Content-Type": "application/json" });
      res.end(JSON.stringify({ ...payload, latency: `${us}µs`, stats: stats(pid, ns) }));
    });
    return;
  }

  res.writeHead(404);
  res.end("not_found");
}).listen(PORT, () => {
  const admin = registry.projects["default"];
  console.log(`NilaDB Cloud live on http://localhost:${PORT}`);
  console.log(`Admin Studio: http://localhost:${PORT}/studio?key=${admin.serviceKey}`);
});