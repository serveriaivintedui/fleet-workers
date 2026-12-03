const MAX_BYTES = 256 * 1024;
const MAX_ITEMS = 4000;
const MAX_CLOCK_SKEW = 90;
const encoder = new TextEncoder();
const tasks = {
  async sha256({ text }) {
    if (typeof text !== "string") throw new Error("text must be a string");
    const bytes = new Uint8Array(await crypto.subtle.digest("SHA-256", encoder.encode(text)));
    return Array.from(bytes, (byte) => byte.toString(16).padStart(2, "0")).join("");
  },
  deduplicate({ items }) {
    if (!Array.isArray(items) || items.length > MAX_ITEMS) throw new Error("invalid items");
    return [...new Set(items.map((item) => JSON.stringify(item)))].map((item) => JSON.parse(item));
  },
  select_fields({ records, fields }) {
    if (!Array.isArray(records) || records.length > MAX_ITEMS ||
        !Array.isArray(fields) || fields.length > 32 || !fields.every((field) => typeof field === "string")) {
      throw new Error("invalid records or fields");
    }
    return records.map((record) => {
      if (!record || typeof record !== "object" || Array.isArray(record)) {
        throw new Error("each record must be an object");
      }
      return Object.fromEntries(fields.filter((field) => Object.hasOwn(record, field))
        .map((field) => [field, record[field]]));
    });
  },
  count_by({ records, field }) {
    if (!Array.isArray(records) || records.length > MAX_ITEMS || typeof field !== "string") {
      throw new Error("invalid records or field");
    }
    const counts = new Map();
    for (const record of records) {
      if (!record || typeof record !== "object" || !Object.hasOwn(record, field)) continue;
      const value = record[field];
      if (value !== null && !["string", "number", "boolean"].includes(typeof value)) continue;
      counts.set(value, (counts.get(value) || 0) + 1);
    }
    return Array.from(counts, ([value, count]) => ({ value, count }));
  },
};

function reply(data, status = 200) {
  const body = JSON.stringify(data);
  if (encoder.encode(body).byteLength > MAX_BYTES) {
    return Response.json({ error: "result exceeds size limit" }, { status: 413 });
  }
  return new Response(body, {
    status,
    headers: { "content-type": "application/json", "cache-control": "no-store" },
  });
}

async function readBody(request) {
  if (Number(request.headers.get("content-length")) > MAX_BYTES) return null;
  const reader = request.body?.getReader();
  if (!reader) {
    const body = new Uint8Array(await request.arrayBuffer());
    return body.byteLength <= MAX_BYTES ? body : null;
  }
  const chunks = [];
  let length = 0;
  try {
    for (;;) {
      const { done, value } = await reader.read();
      if (done) break;
      length += value.byteLength;
      if (length > MAX_BYTES) {
        await reader.cancel();
        return null;
      }
      chunks.push(value);
    }
  } finally {
    reader.releaseLock();
  }
  const body = new Uint8Array(length);
  let offset = 0;
  for (const chunk of chunks) {
    body.set(chunk, offset);
    offset += chunk.byteLength;
  }
  return body;
}

async function execute(request, secret, read = readBody) {
  if (request.method !== "POST") return reply({ error: "POST required" }, 405);
  if (!secret) return reply({ error: "worker signing key is missing" }, 503);
  const timestamp = request.headers.get("x-fleet-time") || "";
  const signature = request.headers.get("x-fleet-signature") || "";
  if (!/^\d{10}$/.test(timestamp) || !/^[0-9a-f]{64}$/.test(signature)) {
    return reply({ error: "missing or malformed signature headers" }, 401);
  }
  if (Math.abs(Date.now() / 1000 - Number(timestamp)) > MAX_CLOCK_SKEW) {
    return reply({ error: "request timestamp is outside the accepted window" }, 401);
  }
  if (Number(request.headers.get("content-length")) > MAX_BYTES) return reply({ error: "job exceeds size limit" }, 413);
  const body = await read(request);
  if (!body || body.byteLength > MAX_BYTES) return reply({ error: "job exceeds size limit" }, 413);
  const prefix = encoder.encode(timestamp + "\n");
  const signed = new Uint8Array(prefix.byteLength + body.byteLength);
  signed.set(prefix);
  signed.set(body, prefix.byteLength);
  const key = await crypto.subtle.importKey("raw", encoder.encode(secret), { name: "HMAC", hash: "SHA-256" }, false, ["verify"]);
  const signatureBytes = Uint8Array.from(signature.match(/../g), (pair) => Number.parseInt(pair, 16));
  if (!await crypto.subtle.verify("HMAC", key, signatureBytes, signed)) {
    return reply({ error: "invalid signature" }, 401);
  }
  let job;
  try {
    job = JSON.parse(new TextDecoder("utf-8", { fatal: true }).decode(body));
  } catch {
    return reply({ error: "invalid JSON" }, 400);
  }
  if (!job || !/^[0-9a-f]{32}$/.test(job.id) || !job.input ||
      typeof job.input !== "object" || Array.isArray(job.input)) {
    return reply({ error: "invalid job" }, 422);
  }
  if (job.task === "health") return reply({ id: job.id, result: Object.keys(tasks) });
  if (typeof job.task !== "string" || !Object.hasOwn(tasks, job.task)) {
    return reply({ id: job.id, error: "unsupported task" }, 422);
  }
  try {
    return reply({ id: job.id, result: await tasks[job.task](job.input) });
  } catch (error) {
    return reply({ id: job.id, error: error.message }, 422);
  }
}

const { createHash, timingSafeEqual } = require("node:crypto");
const keyDigest = Buffer.from("309b6914e8ccf70118448f1613e55c8a1d32bc1f47f38762da04d5a6c0a5974d", "hex");
module.exports = async (incoming, outgoing) => {
  const headers = new Headers(incoming.headers);
  const key = headers.get("x-fleet-key") || "";
  if (!timingSafeEqual(createHash("sha256").update(key).digest(), keyDigest)) {
    return outgoing.status(401).json({ error: "invalid key" });
  }
  if (incoming.method !== "POST") return outgoing.status(405).json({ error: "POST required" });
  const envelope = incoming.body;
  if (typeof envelope?.job !== "string") return outgoing.status(400).json({ error: "job envelope required" });
  headers.delete("content-length");
  const request = new Request("https://worker.invalid/", { method: "POST", headers, body: envelope.job });
  const result = await execute(request, key);
  for (const [name, value] of result.headers) outgoing.setHeader(name, value);
  return outgoing.status(result.status).send(await result.text());
};
