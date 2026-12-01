import { executeInstruction, fetchEgress, runProbe, runtimeInfo } from "./worker_core.mjs";

function timingSafeEqual(a, b) {
  if (!a || !b || a.length !== b.length) return false;
  let diff = 0;
  for (let i = 0; i < a.length; i++) diff |= a.charCodeAt(i) ^ b.charCodeAt(i);
  return diff === 0;
}

function checkAuth(req, expected) {
  if (!expected) return false;
  const hKey = req.headers["x-fleet-key"] || "";
  if (timingSafeEqual(String(hKey), expected)) return true;
  const auth = String(req.headers["authorization"] || "");
  if (auth.toLowerCase().startsWith("bearer ") && timingSafeEqual(auth.slice(7).trim(), expected)) return true;
  const qKey = String((req.query && req.query.key) || "");
  if (timingSafeEqual(qKey, expected)) return true;
  return false;
}

export default async (req, res) => {
  res.setHeader("Access-Control-Allow-Origin", "*");
  res.setHeader("Access-Control-Allow-Headers", "Content-Type, X-Fleet-Key, Authorization");
  res.setHeader("Access-Control-Allow-Methods", "GET, POST, OPTIONS");

  const method = (req.method || "GET").toUpperCase();
  if (method === "OPTIONS") return res.status(204).end();

  const action = String((req.query && req.query.action) || "").toLowerCase();
  if (method === "GET" && (!action || action === "health")) {
    return res.status(200).json({ ok: true, ...runtimeInfo("nhost", `node-${process.version}`) });
  }

  const expected = process.env.FLEET_PROBE_KEY || "";
  if (!checkAuth(req, expected)) {
    return res.status(401).json({ error: "unauthorized" });
  }

  if (method === "GET" && action === "egress") {
    return res.status(200).json({ ok: true, worker: runtimeInfo("nhost", `node-${process.version}`), egress: await fetchEgress() });
  }

  if (method === "GET" && action === "probe") {
    const target = (req.query && req.query.target) || undefined;
    const noEgress = ["1", "true", "yes"].includes(String((req.query && req.query.no_egress) || "").toLowerCase());
    return res.status(200).json(await runProbe(target, noEgress, "nhost", `node-${process.version}`));
  }

  if (method === "POST") {
    const instruction = typeof req.body === "object" && req.body !== null ? req.body : JSON.parse(String(req.body || "{}"));
    const out = await executeInstruction(instruction, "nhost", `node-${process.version}`);
    if (out.rawBinary) {
      for (const [k, v] of Object.entries(out.headers || {})) res.setHeader(k, v);
      return res.status(200).send(Buffer.from(out.rawBinary));
    }
    return res.status(200).json(out.json);
  }

  return res.status(404).json({ error: "not_found" });
};
