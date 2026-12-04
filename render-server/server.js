import http from 'node:http';

const PORT = Number(process.env.PORT) || 3000;
const IDS_PER_BATCH = 50;
const CONCURRENCY = 4;
const CHUNK_DELAY_MS = 250;
const SHARDS = 50;
const MAX_ALLOWED_ID = 500_000_000;
const CACHE_MS = 6 * 60 * 60 * 1000;
const CACHE_SECONDS = 6 * 60 * 60;
const COOLDOWN_MS = 2 * 60 * 1000;

const PIXIV_HEADERS = {
  'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36',
  'Referer': 'https://www.pixiv.net/',
  'Accept': 'application/json',
};

const memoryCache = new Map(); // key -> { expiresAt, payload }
const inFlight = new Map();
let cooldownUntil = 0;
let queueTail = Promise.resolve();

const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

async function checkWork(type, id) {
  try {
    const res = await fetch(`https://www.pixiv.net/ajax/${type}/${id}`, {
      headers: PIXIV_HEADERS,
      signal: AbortSignal.timeout(8000),
    });
    if (res.status === 404) return { kind: 'missing' };
    if (res.status === 429 || res.status === 403) return { kind: 'ratelimit', status: res.status };
    if (!res.ok) return { kind: 'error' };
    const data = await res.json();
    if (data.error || !data.body) return { kind: 'missing' };
    return { kind: 'ok', item: { id, x: data.body.xRestrict ?? 0, ai: data.body.aiType === 2 } };
  } catch {
    return { kind: 'error' };
  }
}

async function handleProbe() {
  const out = {};
  for (const [k, u] of [
    ['illust', 'https://www.pixiv.net/ajax/illust/100000000'],
    ['novel', 'https://www.pixiv.net/ajax/novel/20000000'],
  ]) {
    try {
      const r = await fetch(u, { headers: PIXIV_HEADERS, signal: AbortSignal.timeout(8000) });
      const t = await r.text();
      out[k] = {
        status: r.status,
        server: r.headers.get('server'),
        ctype: r.headers.get('content-type'),
        body: t.slice(0, 300),
      };
    } catch (e) {
      out[k] = { error: String(e) };
    }
  }
  return out;
}

// 429を避けるため、Pixivへのバッチ取得はサーバー全体で1つずつ順番に実行する
function runSerialized(fn) {
  const run = queueTail.then(fn, fn);
  queueTail = run.catch(() => {});
  return run;
}

async function fetchBatchFromPixiv(type, max) {
  if (Date.now() < cooldownUntil) {
    return { rateLimited: true, failing: true, payload: { type, checked: 0, errors: 1, items: [] } };
  }

  const ids = Array.from({ length: IDS_PER_BATCH }, () => Math.floor(Math.random() * max) + 1);
  const items = [];
  let errors = 0;
  let checked = 0;
  let rateLimited = false;

  for (let i = 0; i < ids.length; i += CONCURRENCY) {
    if (Date.now() < cooldownUntil) {
      rateLimited = true;
      break;
    }
    const chunk = ids.slice(i, i + CONCURRENCY);
    const results = await Promise.all(chunk.map((id) => checkWork(type, id)));
    checked += chunk.length;

    for (const r of results) {
      if (r.kind === 'ok') items.push(r.item);
      else if (r.kind === 'ratelimit') rateLimited = true;
      else if (r.kind === 'error') errors++;
    }

    if (rateLimited) {
      cooldownUntil = Date.now() + COOLDOWN_MS;
      break;
    }
    if (i + CONCURRENCY < ids.length) {
      await sleep(CHUNK_DELAY_MS);
    }
  }

  const failing = rateLimited || errors > checked / 2 || checked === 0;
  return { rateLimited, failing, payload: { type, checked, errors, items } };
}

function getFallbackCached(type, max) {
  const prefix = `${type}:${max}:`;
  const candidates = [];
  for (const [k, v] of memoryCache.entries()) {
    if (k.startsWith(prefix)) candidates.push(v.payload);
  }
  if (candidates.length === 0) return null;
  return candidates[Math.floor(Math.random() * candidates.length)];
}

async function getBatchCached(type, max, shard) {
  const key = `${type}:${max}:${shard}`;
  const now = Date.now();
  const cached = memoryCache.get(key);
  if (cached && cached.expiresAt > now) {
    return { failing: false, payload: cached.payload, hit: true, fallback: false };
  }

  if (inFlight.has(key)) {
    return inFlight.get(key);
  }

  const promise = runSerialized(async () => {
    const again = memoryCache.get(key);
    if (again && again.expiresAt > Date.now()) {
      return { failing: false, payload: again.payload, hit: true, fallback: false };
    }

    const res = await fetchBatchFromPixiv(type, max);
    if (!res.failing) {
      memoryCache.set(key, { expiresAt: Date.now() + CACHE_MS, payload: res.payload });
      return { failing: false, payload: res.payload, hit: false, fallback: false };
    }

    // 429等のときは、既に別シャードのキャッシュがあればそれを代わりに返す
    const fb = getFallbackCached(type, max);
    if (fb) {
      return { failing: false, payload: fb, hit: true, fallback: true };
    }
    return { failing: true, payload: res.payload, hit: false, fallback: false };
  }).finally(() => {
    inFlight.delete(key);
  });

  inFlight.set(key, promise);
  return promise;
}

function sendJson(res, status, data, cacheSeconds = 0, extraHeaders = {}) {
  const headers = {
    'Content-Type': 'application/json; charset=utf-8',
    'Access-Control-Allow-Origin': '*',
    'Cache-Control': cacheSeconds > 0 ? `public, max-age=${cacheSeconds}` : 'no-store',
    ...extraHeaders,
  };
  res.writeHead(status, headers);
  res.end(JSON.stringify(data));
}

const server = http.createServer(async (req, res) => {
  const url = new URL(req.url, `http://${req.headers.host || 'localhost'}`);

  if (req.method === 'OPTIONS') {
    res.writeHead(204, {
      'Access-Control-Allow-Origin': '*',
      'Access-Control-Allow-Methods': 'GET, OPTIONS',
    });
    return res.end();
  }

  if (url.pathname === '/healthz') {
    return sendJson(res, 200, {
      ok: true,
      cachedShards: memoryCache.size,
      cooldownRemainingSec: Math.max(0, Math.ceil((cooldownUntil - Date.now()) / 1000)),
    });
  }

  if (url.pathname === '/probe' || url.pathname === '/') {
    return sendJson(res, 200, await handleProbe());
  }

  if (url.pathname === '/batch') {
    const type = url.searchParams.get('type') === 'novel' ? 'novel' : 'illust';
    const max = Number.parseInt(url.searchParams.get('max'), 10);
    const shard = Number.parseInt(url.searchParams.get('shard') ?? '0', 10);
    if (!(max >= 1 && max <= MAX_ALLOWED_ID) || !(shard >= 0 && shard < SHARDS)) {
      return sendJson(res, 400, { error: 'invalid parameters' });
    }
    const { failing, payload, hit, fallback } = await getBatchCached(type, max, shard);
    const cacheSec = failing ? 0 : fallback ? 60 : CACHE_SECONDS;
    return sendJson(
      res,
      failing ? 503 : 200,
      payload,
      cacheSec,
      { 'X-Memory-Cache': fallback ? 'FALLBACK' : hit ? 'HIT' : 'MISS' }
    );
  }

  return sendJson(res, 404, { error: 'not found' });
});

server.listen(PORT, () => {
  console.log(`Listening on port ${PORT}`);
});
