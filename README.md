# NilaDB

Serverless key-value and JSON document database with an inline spreadsheet studio, realtime event streams, and built-in usage metering.

Built by **Technosoft Nexus International Telecommunications India Private Limited**.

## Quickstart

```bash
node server.js
```

Open `http://localhost:8080` to edit records in the spreadsheet grid and copy your Service API Key (`nl_service_...`).

## JavaScript SDK

```bash
npm install @technosoft-nexus/niladb-js
```

```javascript
const { createClient } = require("@technosoft-nexus/niladb-js");

const db = createClient("http://localhost:8080", "nl_service_your_key_here");
const prod = db.namespace("prod");

await prod.set("player:1", { name: "Pranav", score: 100 });
const { data } = await prod.get("player:1");
```
