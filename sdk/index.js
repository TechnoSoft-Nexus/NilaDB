class NilaDBNamespace {
  constructor(url, apiKey, namespace) {
    this.url = url.replace(/\/$/, "");
    this.apiKey = apiKey;
    this.namespace = namespace;
  }

  async _req(method, route, body) {
    const res = await fetch(`${this.url}${route}`, {
      method,
      headers: {
        "Content-Type": "application/json",
        "Authorization": `Bearer ${this.apiKey}`,
        "x-niladb-namespace": this.namespace,
      },
      body: body !== undefined ? JSON.stringify(body) : undefined,
    });
    const data = await res.json();
    if (!res.ok) return { data: null, error: data.error || "Request failed" };
    return { data, error: null };
  }

  async set(key, value) {
    return this._req("PUT", `/v1/kv/${encodeURIComponent(key)}`, { value });
  }

  async get(key) {
    const res = await this._req("GET", `/v1/kv/${encodeURIComponent(key)}`);
    return res.error ? res : { data: res.data.value, error: null };
  }

  async delete(key) {
    return this._req("DELETE", `/v1/kv/${encodeURIComponent(key)}`);
  }

  async list() {
    const res = await this._req("GET", "/v1/inspect");
    return res.error ? res : { data: res.data.items, error: null };
  }

  subscribe(callback) {
    const source = new EventSource(
      `${this.url}/v1/realtime?ns=${encodeURIComponent(this.namespace)}&key=${encodeURIComponent(this.apiKey)}`
    );
    source.onmessage = (event) => {
      try {
        callback(JSON.parse(event.data));
      } catch (_) {}
    };
    return () => source.close();
  }
}

class NilaDBClient {
  constructor(url, apiKey) {
    this.url = url;
    this.apiKey = apiKey;
  }

  namespace(name = "prod") {
    return new NilaDBNamespace(this.url, this.apiKey, name);
  }
}

function createClient(url, apiKey) {
  return new NilaDBClient(url, apiKey);
}

module.exports = { createClient, NilaDBClient };
