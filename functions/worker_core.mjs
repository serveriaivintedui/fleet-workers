/**
 * Universal Cloud Fleet Worker v2 Core (Web Standard ESM, zero external deps).
 * Runs identically on Cloudflare Workers, Deno/Supabase Edge, Vercel Edge/Node,
 * Convex HTTP Actions, Appwrite Functions, Nhost Functions, Pipedream, Apify, Fermyon Spin.
 */

export const WORKER_VERSION = "2.0.0";
export const DEFAULT_TARGET = "https://www.vinted.lt/catalog?order=newest_first&page=1";
export const DEFAULT_USER_AGENT =
  "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36";

const encoder = new TextEncoder();
const decoder = new TextDecoder("utf-8", { fatal: false });

export function runtimeInfo(platform = "edge", runtime = "js-web-standard") {
  const compressions = ["none"];
  if (typeof CompressionStream !== "undefined" || typeof globalThis.__FLEET_COMPRESS__ === "function") {
    compressions.push("gzip", "deflate");
  }
  return {
    worker_version: WORKER_VERSION,
    platform,
    runtime,
    compressions,
    formats: ["raw", "text", "html_clean", "html_text", "json_extract", "regex_extract", "links", "meta"],
    delivery_modes: ["inline", "webhook", "both"],
  };
}

function timingSafeEqual(a, b) {
  if (!a || !b || a.length !== b.length) return false;
  let diff = 0;
  for (let i = 0; i < a.length; i++) {
    diff |= a.charCodeAt(i) ^ b.charCodeAt(i);
  }
  return diff === 0;
}

export function isAuthorized(request, expectedKey) {
  if (!expectedKey) return false;
  const hKey = request.headers.get("x-fleet-key") || "";
  if (timingSafeEqual(hKey, expectedKey)) return true;
  const auth = request.headers.get("authorization") || "";
  if (auth.toLowerCase().startsWith("bearer ")) {
    if (timingSafeEqual(auth.slice(7).trim(), expectedKey)) return true;
  }
  try {
    const url = new URL(request.url);
    const qKey = url.searchParams.get("key") || "";
    if (timingSafeEqual(qKey, expectedKey)) return true;
  } catch {
    // ignore
  }
  return false;
}

export function uint8ToBase64(bytes) {
  let binary = "";
  const chunk = 0x8000;
  for (let i = 0; i < bytes.length; i += chunk) {
    binary += String.fromCharCode(...bytes.subarray(i, i + chunk));
  }
  return btoa(binary);
}

export function base64ToUint8(b64) {
  const bin = atob(b64);
  const out = new Uint8Array(bin.length);
  for (let i = 0; i < bin.length; i++) out[i] = bin.charCodeAt(i);
  return out;
}

async function compressBytes(data, compression = {}) {
  const algo = String(compression.algorithm || "gzip").toLowerCase();
  const t0 = Date.now();
  const hasWeb = typeof CompressionStream !== "undefined";
  const hasCustom = typeof globalThis.__FLEET_COMPRESS__ === "function";
  if (algo === "none" || data.length === 0 || (!hasWeb && !hasCustom)) {
    return {
      bytes: data,
      meta: {
        algorithm: "none",
        requested_algorithm: algo,
        input_bytes: data.length,
        output_bytes: data.length,
        ratio: 1,
        compress_ms: Date.now() - t0,
      },
    };
  }
  const webAlgo = algo === "deflate" ? "deflate" : "gzip";
  let out;
  if (hasWeb) {
    const cs = new CompressionStream(webAlgo);
    const writer = cs.writable.getWriter();
    writer.write(data);
    writer.close();
    const outBuf = await new Response(cs.readable).arrayBuffer();
    out = new Uint8Array(outBuf);
  } else {
    out = globalThis.__FLEET_COMPRESS__(data, webAlgo);
  }
  return {
    bytes: out,
    meta: {
      algorithm: webAlgo,
      requested_algorithm: algo,
      input_bytes: data.length,
      output_bytes: out.length,
      ratio: Number((data.length / Math.max(out.length, 1)).toFixed(2)),
      compress_ms: Date.now() - t0,
    },
  };
}

export async function fetchEgress() {
  const sources = [
    ["https://ipwho.is/", "ipwho"],
    ["https://ipinfo.io/json", "ipinfo"],
    ["https://api.ipify.org?format=json", "ipify"],
  ];
  let lastErr = "egress_lookup_failed";
  for (const [url, kind] of sources) {
    try {
      const resp = await fetch(url, {
        headers: { "User-Agent": DEFAULT_USER_AGENT, Accept: "application/json" },
      });
      const data = await resp.json();
      if (kind === "ipwho" && data.ip) {
        const conn = data.connection || {};
        return {
          ip: data.ip,
          country: data.country_code || data.country,
          city: data.city,
          asn: conn.asn,
          org: conn.org || conn.isp,
        };
      }
      if (kind === "ipinfo" && data.ip) {
        return { ip: data.ip, country: data.country, city: data.city, asn: null, org: data.org };
      }
      if (kind === "ipify" && data.ip) {
        return { ip: data.ip, country: null, city: null, asn: null, org: null };
      }
    } catch (err) {
      lastErr = String(err);
    }
  }
  return { error: lastErr };
}

async function httpFetch(spec) {
  const url = String(spec.url);
  const method = String(spec.method || "GET").toUpperCase();
  const timeoutMs = Math.max(1000, Math.min(Number(spec.timeout_ms || 20000), 120000));
  const followRedirects = spec.follow_redirects !== false;
  const delayMs = Number(spec.delay_before_ms || 0);
  if (delayMs > 0) {
    await new Promise((r) => setTimeout(r, Math.min(delayMs, 30000)));
  }

  const headers = {
    "User-Agent": DEFAULT_USER_AGENT,
    Accept: "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
    "Accept-Language": "en-US,en;q=0.9",
  };
  if (spec.headers && typeof spec.headers === "object") {
    for (const [k, v] of Object.entries(spec.headers)) {
      if (v !== null && v !== undefined) headers[k] = String(v);
    }
  }
  if (spec.cookies) {
    const cookieStr =
      typeof spec.cookies === "string"
        ? spec.cookies
        : Object.entries(spec.cookies)
            .map(([k, v]) => `${k}=${v}`)
            .join("; ");
    if (cookieStr) headers["Cookie"] = headers["Cookie"] ? `${headers["Cookie"]}; ${cookieStr}` : cookieStr;
  }

  let body;
  if (spec.body !== undefined && spec.body !== null && method !== "GET" && method !== "HEAD") {
    const bEnc = String(spec.body_encoding || "utf8").toLowerCase();
    if (bEnc === "base64" && typeof spec.body === "string") {
      body = base64ToUint8(spec.body);
    } else if (bEnc === "json" || typeof spec.body === "object") {
      body = JSON.stringify(spec.body);
      if (!Object.keys(headers).some((k) => k.toLowerCase() === "content-type")) {
        headers["Content-Type"] = "application/json";
      }
    } else {
      body = String(spec.body);
    }
  }

  const controller = new AbortController();
  const timer = setTimeout(() => controller.abort(), timeoutMs);
  const t0 = Date.now();
  try {
    const resp = await fetch(url, {
      method,
      headers,
      body,
      redirect: followRedirects ? "follow" : "manual",
      signal: controller.signal,
    });
    const buf = new Uint8Array(await resp.arrayBuffer());
    const respHeaders = {};
    resp.headers.forEach((v, k) => {
      respHeaders[k.toLowerCase()] = v;
    });
    return {
      id: spec.id ?? null,
      url,
      final_url: resp.url || url,
      method,
      http_status: resp.status,
      latency_ms: Date.now() - t0,
      wire_bytes: buf.length,
      raw_bytes: buf.length,
      headers: respHeaders,
      body_bytes: buf,
      error: null,
    };
  } catch (err) {
    return {
      id: spec.id ?? null,
      url,
      final_url: url,
      method,
      http_status: 0,
      latency_ms: Date.now() - t0,
      wire_bytes: 0,
      raw_bytes: 0,
      headers: {},
      body_bytes: new Uint8Array(0),
      error: String(err),
    };
  } finally {
    clearTimeout(timer);
  }
}

function transformContent(bodyBytes, respHeaders, transform = {}) {
  const fmt = String(transform.format || "raw").toLowerCase();
  const maxBytes = Number(transform.max_bytes || 10_000_000);
  const clipped = maxBytes > 0 && bodyBytes.length > maxBytes ? bodyBytes.subarray(0, maxBytes) : bodyBytes;
  const meta = { format: fmt };

  if (fmt === "raw") {
    return { bytes: clipped, contentType: respHeaders["content-type"] || "application/octet-stream", meta };
  }

  const text = decoder.decode(clipped);

  if (fmt === "text") {
    return { bytes: encoder.encode(text), contentType: "text/plain; charset=utf-8", meta };
  }

  if (fmt === "html_clean") {
    const stripTags = transform.strip_tags || ["script", "style", "svg", "noscript", "iframe"];
    let cleaned = text.replace(/<!--[\s\S]*?-->/g, "");
    for (const tag of stripTags) {
      const safe = String(tag).replace(/[.*+?^${}()|[\]\\]/g, "\\$&");
      cleaned = cleaned.replace(new RegExp(`<${safe}\\b[^>]*>[\\s\\S]*?<\\/${safe}>`, "gi"), "");
    }
    if (transform.collapse_whitespace !== false) {
      cleaned = cleaned.replace(/\s{2,}/g, " ").trim();
    }
    return { bytes: encoder.encode(cleaned), contentType: "text/html; charset=utf-8", meta };
  }

  if (fmt === "html_text") {
    let cleaned = text
      .replace(/<!--[\s\S]*?-->/g, "")
      .replace(/<(script|style|svg|noscript)\b[^>]*>[\s\S]*?<\/\1>/gi, " ")
      .replace(/<[^>]+>/g, " ")
      .replace(/\s{2,}/g, " ")
      .trim();
    return { bytes: encoder.encode(cleaned), contentType: "text/plain; charset=utf-8", meta };
  }

  if (fmt === "json_extract") {
    const extracted = { direct_json: null, script_json: [], next_data: null };
    const trimmed = text.trim();
    if (trimmed.startsWith("{") || trimmed.startsWith("[")) {
      try {
        extracted.direct_json = JSON.parse(trimmed);
      } catch {
        // ignore
      }
    }
    const nextM = text.match(/<script[^>]+id=["']__NEXT_DATA__["'][^>]*>([\s\S]*?)<\/script>/i);
    if (nextM) {
      try {
        extracted.next_data = JSON.parse(nextM[1].trim());
      } catch {
        // ignore
      }
    }
    const re = /<script[^>]+type=["'](application\/(?:ld\+)?json)["'][^>]*>([\s\S]*?)<\/script>/gi;
    let m;
    while ((m = re.exec(text)) !== null) {
      try {
        extracted.script_json.push({ type: m[1], data: JSON.parse(m[2].trim()) });
      } catch {
        extracted.script_json.push({ type: m[1], raw: m[2].trim().slice(0, 2000) });
      }
    }
    meta.script_json_count = extracted.script_json.length;
    return {
      bytes: encoder.encode(JSON.stringify(extracted)),
      contentType: "application/json; charset=utf-8",
      meta,
    };
  }

  if (fmt === "regex_extract") {
    const rawPats = transform.patterns || transform.regex || [];
    const patterns = Array.isArray(rawPats) ? rawPats : [rawPats];
    const matches = {};
    patterns.forEach((pat, idx) => {
      const name = typeof pat === "object" ? String(pat.name || `pattern_${idx}`) : `pattern_${idx}`;
      const expr = typeof pat === "object" ? String(pat.pattern || "") : String(pat);
      const limit = typeof pat === "object" ? Number(pat.limit || 500) : 500;
      try {
        const re = new RegExp(expr, "gis");
        const found = [];
        let m;
        while ((m = re.exec(text)) !== null && found.length < limit) {
          found.push(m.length > 1 ? m.slice(1) : m[0]);
          if (m.index === re.lastIndex) re.lastIndex++;
        }
        matches[name] = found;
      } catch (err) {
        matches[name] = { error: String(err) };
      }
    });
    return {
      bytes: encoder.encode(JSON.stringify(matches)),
      contentType: "application/json; charset=utf-8",
      meta,
    };
  }

  if (fmt === "links") {
    const filterRe = transform.link_filter ? new RegExp(String(transform.link_filter), "i") : null;
    const seen = new Set();
    const links = [];
    const re = /(?:href|src)=["']([^"']+)["']/gi;
    let m;
    while ((m = re.exec(text)) !== null) {
      const lnk = m[1];
      if (seen.has(lnk)) continue;
      if (filterRe && !filterRe.test(lnk)) continue;
      seen.add(lnk);
      links.push(lnk);
    }
    meta.link_count = links.length;
    return { bytes: encoder.encode(JSON.stringify(links)), contentType: "application/json; charset=utf-8", meta };
  }

  if (fmt === "meta") {
    const titleM = text.match(/<title[^>]*>([\s\S]*?)<\/title>/i);
    const canonM = text.match(/<link[^>]+rel=["']canonical["'][^>]+href=["']([^"']+)["']/i);
    const metas = [];
    const re = /<meta\s+([^>]+)>/gi;
    let m;
    while ((m = re.exec(text)) !== null && metas.length < 100) {
      const attrs = {};
      const attrRe = /([a-zA-Z0-9_-]+)=["']([^"']*)["']/g;
      let am;
      while ((am = attrRe.exec(m[1])) !== null) attrs[am[1]] = am[2];
      if (Object.keys(attrs).length) metas.push(attrs);
    }
    return {
      bytes: encoder.encode(
        JSON.stringify({
          title: titleM ? titleM[1].trim() : null,
          canonical: canonM ? canonM[1] : null,
          meta_tags: metas,
          text_length: text.length,
        })
      ),
      contentType: "application/json; charset=utf-8",
      meta,
    };
  }

  return { bytes: clipped, contentType: "application/octet-stream", meta: { format: "raw" } };
}

async function deliverWebhook(payloadBytes, contentType, delivery, extraHeaders = {}) {
  const url = delivery.webhook_url;
  if (!url) return { ok: false, error: "missing_webhook_url" };
  const method = String(delivery.webhook_method || "POST").toUpperCase();
  const timeoutMs = Math.max(1000, Math.min(Number(delivery.webhook_timeout_ms || 20000), 120000));
  const headers = {
    "User-Agent": `fleet-worker/${WORKER_VERSION}`,
    "Content-Type": contentType,
    ...extraHeaders,
    ...(delivery.webhook_headers || {}),
  };
  const controller = new AbortController();
  const timer = setTimeout(() => controller.abort(), timeoutMs);
  const t0 = Date.now();
  try {
    const resp = await fetch(String(url), { method, headers, body: payloadBytes, signal: controller.signal });
    const preview = (await resp.text()).slice(0, 512);
    return {
      ok: resp.ok,
      status: resp.status,
      latency_ms: Date.now() - t0,
      bytes_sent: payloadBytes.length,
      response_preview: preview,
    };
  } catch (err) {
    return { ok: false, status: 0, latency_ms: Date.now() - t0, bytes_sent: payloadBytes.length, error: String(err) };
  } finally {
    clearTimeout(timer);
  }
}

export async function executeInstruction(instruction, platform = "edge", runtime = "js-web-standard") {
  const tStart = Date.now();
  const taskId = instruction.task_id || `task-${Date.now()}`;
  const transform = instruction.transform || {};
  const compression = instruction.compression || { algorithm: "gzip" };
  const delivery = instruction.delivery || { mode: "inline", encoding: "base64" };
  const includeHeaders = transform.include_headers !== false;

  let reqList = instruction.requests;
  if (!Array.isArray(reqList) || reqList.length === 0) {
    if (instruction.url) {
      reqList = [
        {
          id: instruction.id || "req-0",
          url: instruction.url,
          method: instruction.method || "GET",
          headers: instruction.headers,
          cookies: instruction.cookies,
          body: instruction.body,
          body_encoding: instruction.body_encoding || "utf8",
          timeout_ms: instruction.timeout_ms || 20000,
          follow_redirects: instruction.follow_redirects !== false,
          delay_before_ms: instruction.delay_before_ms || 0,
        },
      ];
    } else {
      return { json: { ok: false, task_id: taskId, error: "missing 'url' or 'requests'" } };
    }
  }

  reqList = reqList.slice(0, 50);
  const concurrency = Math.max(1, Math.min(Number(instruction.concurrency || 1), 10));

  const runOne = async (spec) => {
    const fetched = await httpFetch(spec);
    if (fetched.error) {
      return {
        id: fetched.id,
        url: fetched.url,
        ok: false,
        http_status: 0,
        latency_ms: fetched.latency_ms,
        error: fetched.error,
      };
    }
    const { bytes: tBytes, contentType, meta: tMeta } = transformContent(fetched.body_bytes, fetched.headers, transform);
    const { bytes: cBytes, meta: cMeta } = await compressBytes(tBytes, compression);
    const item = {
      id: fetched.id,
      url: fetched.url,
      final_url: fetched.final_url,
      ok: fetched.http_status >= 200 && fetched.http_status < 400,
      http_status: fetched.http_status,
      latency_ms: fetched.latency_ms,
      wire_bytes: fetched.wire_bytes,
      raw_bytes: fetched.raw_bytes,
      content_type: contentType,
      transform: tMeta,
      compression: cMeta,
      _compressed_bytes: cBytes,
    };
    if (includeHeaders) item.headers = fetched.headers;
    return item;
  };

  const items = [];
  if (concurrency > 1 && reqList.length > 1) {
    for (let i = 0; i < reqList.length; i += concurrency) {
      const batch = await Promise.all(reqList.slice(i, i + concurrency).map(runOne));
      items.push(...batch);
    }
  } else {
    for (const spec of reqList) items.push(await runOne(spec));
  }

  const mode = String(delivery.mode || "inline").toLowerCase();
  const encoding = String(delivery.encoding || "base64").toLowerCase();
  const webhookFormat = String(delivery.webhook_format || "envelope").toLowerCase();

  if (mode === "inline" && encoding === "raw_binary" && items.length === 1 && items[0]._compressed_bytes) {
    const single = items[0];
    const rawOut = single._compressed_bytes;
    delete single._compressed_bytes;
    const headers = {
      "Content-Type": single.content_type,
      "X-Fleet-Meta": JSON.stringify({
        task_id: taskId,
        url: single.url,
        final_url: single.final_url,
        http_status: single.http_status,
        latency_ms: single.latency_ms,
        compression: single.compression,
        transform: single.transform,
      }),
    };
    if (single.compression.algorithm !== "none") {
      headers["X-Fleet-Compression"] = single.compression.algorithm;
    }
    return { rawBinary: rawOut, headers };
  }

  let webhookRawBytes = null;
  let webhookRawCt = "application/octet-stream";
  let webhookRawHeaders = {};
  if (items.length === 1 && items[0]._compressed_bytes) {
    webhookRawBytes = items[0]._compressed_bytes;
    webhookRawCt = items[0].content_type;
    webhookRawHeaders = {
      "X-Fleet-Task-Id": String(taskId),
      "X-Fleet-Source-Url": String(items[0].url),
      "X-Fleet-Source-Status": String(items[0].http_status),
      "X-Fleet-Compression": String(items[0].compression.algorithm),
    };
  }

  for (const item of items) {
    const compBytes = item._compressed_bytes;
    delete item._compressed_bytes;
    if (!compBytes) continue;
    if (encoding === "utf8" && item.compression.algorithm === "none") {
      item.data_encoding = "utf8";
      item.data = decoder.decode(compBytes);
    } else {
      item.data_encoding = "base64";
      item.data = uint8ToBase64(compBytes);
    }
  }

  const envelope = {
    ok: true,
    task_id: taskId,
    worker: runtimeInfo(platform, runtime),
    total_ms: Date.now() - tStart,
    count: items.length,
    results: items,
  };
  if (instruction.include_egress) envelope.egress = await fetchEgress();

  if (mode === "webhook" || mode === "both") {
    if (webhookFormat === "raw" && webhookRawBytes) {
      envelope.delivery = await deliverWebhook(webhookRawBytes, webhookRawCt, delivery, webhookRawHeaders);
    } else {
      const envBytes = encoder.encode(JSON.stringify(envelope));
      envelope.delivery = await deliverWebhook(envBytes, "application/json; charset=utf-8", delivery);
    }
    if (mode === "webhook") {
      for (const item of envelope.results) delete item.data;
    }
  }

  return { json: envelope };
}

export async function runProbe(targetUrl = DEFAULT_TARGET, noEgress = false, platform = "edge", runtime = "js-web-standard") {
  const sample = Array.from({ length: 500 }, (_, i) => ({
    id: 1000000 + i,
    title: `Sample catalog item #${i}`,
    price: { amount: `${(i % 50) + 5}.00`, currencyCode: "EUR" },
    favouriteCount: i % 30,
    url: `https://www.vinted.lt/items/${1000000 + i}`,
  }));
  const raw = encoder.encode(JSON.stringify(sample));
  const gz = await compressBytes(raw, { algorithm: "gzip" });

  const fetched = await httpFetch({
    url: targetUrl,
    headers: { "Accept-Language": "lt-LT,lt;q=0.9,en;q=0.8" },
    timeout_ms: 20000,
  });

  let targetRes;
  if (fetched.error) {
    targetRes = {
      target: targetUrl,
      http_status: 0,
      latency_ms: fetched.latency_ms,
      classification: "NETWORK_ERROR",
      error: fetched.error,
    };
  } else {
    const text = decoder.decode(fetched.body_bytes);
    const productItems = text.split("productItem").length - 1;
    const status = fetched.http_status;
    const cfMitigated = fetched.headers["cf-mitigated"] || null;
    let classification;
    if (status === 200 && productItems > 0) classification = "OK_WITH_ITEMS";
    else if (status === 200) classification = "SILENT_EMPTY_0_ITEMS";
    else if (status === 429) classification = "HTTP_429";
    else if (status === 403 && (cfMitigated || text.toLowerCase().includes("challenge"))) classification = "CHALLENGE_403";
    else if (status === 403) classification = "HTTP_403";
    else classification = `HTTP_${status}`;
    targetRes = {
      target: targetUrl,
      http_status: status,
      latency_ms: fetched.latency_ms,
      wire_bytes: fetched.wire_bytes,
      text_length: text.length,
      cf_mitigated: cfMitigated,
      server: fetched.headers["server"] || null,
      product_items: productItems,
      classification,
    };
  }

  return {
    runtime: runtimeInfo(platform, runtime),
    egress: noEgress ? null : await fetchEgress(),
    compression: {
      raw_bytes: raw.length,
      gzip_bytes: gz.meta.output_bytes,
      gzip_ms: gz.meta.compress_ms,
      gzip_ratio: gz.meta.ratio,
      zstd_available: false,
    },
    target_probe: targetRes,
  };
}

export async function handleWebRequest(request, expectedKey, platform = "edge", runtime = "js-web-standard") {
  const corsHeaders = {
    "Access-Control-Allow-Origin": "*",
    "Access-Control-Allow-Headers": "Content-Type, X-Fleet-Key, Authorization",
    "Access-Control-Allow-Methods": "GET, POST, OPTIONS",
  };
  const jsonResp = (obj, status = 200) =>
    new Response(JSON.stringify(obj), {
      status,
      headers: { "Content-Type": "application/json; charset=utf-8", ...corsHeaders },
    });

  if (request.method === "OPTIONS") {
    return new Response(null, { status: 204, headers: corsHeaders });
  }

  const url = new URL(request.url);
  const path = url.pathname.replace(/\/+$/, "") || "/";

  if (request.method === "GET" && (path === "/" || path.endsWith("/health"))) {
    return jsonResp({ ok: true, ...runtimeInfo(platform, runtime) });
  }

  if (!isAuthorized(request, expectedKey)) {
    return jsonResp({ error: "unauthorized" }, 401);
  }

  if (request.method === "GET" && path.endsWith("/egress")) {
    return jsonResp({ ok: true, worker: runtimeInfo(platform, runtime), egress: await fetchEgress() });
  }

  if (request.method === "GET" && path.endsWith("/probe")) {
    const target = url.searchParams.get("target") || DEFAULT_TARGET;
    const noEgress = ["1", "true", "yes"].includes((url.searchParams.get("no_egress") || "").toLowerCase());
    return jsonResp(await runProbe(target, noEgress, platform, runtime));
  }

  if (request.method === "POST") {
    let instruction;
    try {
      instruction = await request.json();
    } catch (err) {
      return jsonResp({ error: `invalid_json: ${err}` }, 400);
    }
    const out = await executeInstruction(instruction, platform, runtime);
    if (out.rawBinary) {
      return new Response(out.rawBinary, { status: 200, headers: { ...corsHeaders, ...out.headers } });
    }
    return jsonResp(out.json, 200);
  }

  return jsonResp({ error: "not_found" }, 404);
}
