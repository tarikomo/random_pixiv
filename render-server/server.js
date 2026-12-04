import http from 'node:http';

const PORT = Number(process.env.PORT) || 3000;
const IDS_PER_BATCH = 100;
const CONCURRENCY = 20;
const SHARDS = 100;
const MAX_ALLOWED_ID = 500_000_000;
const CACHE_MS = 6 * 60 * 60 * 1000;
const CACHE_SECONDS = 6 * 60 * 60;
const ERROR_CACHE_SECONDS = 60;

const PIXIV_HEADERS = {
  'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36',
  'Referer': 'https://www.pixiv.net/',
  'Accept': 'application/json',
};

// プロセス内メモリキャッシュ（key -> { expiresAt, payload }）
// 同時リクエストが同じシャードに来た場合は同じPromiseを共有する
const memoryCache = new Map();
const inFlight = new Map();

async function checkWork(type, id) {
  try {
    const res = await fetch(`https://www.pixiv.net/ajax/${type}/${id}`, {
      headers: PIXIV_HEADERS,
      signal: AbortSignal.timeout(8000),
    });
    if (res.status === 404) return null;
    if (!res.ok) return 'error';
    const data = await res.json();
    if (data.error || !data.body) return null;
    return { id, x: data.body.xRestrict ?? 0, ai: data.body.aiType === 2 };
  } catch {
    return 'error';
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

async function fetchBatchFromPixiv(type, max) {
  const ids = Array.from({ length: IDS_PER_BATCH }, () => Math.floor(Math.random() * max) + 1);
  const results = [];
  for (let i = 0; i < ids.length; i += CONCURRENCY) {
    const chunk = ids.slice(i, i + CONCURRENCY);
    results.push(...(await Promise.all(chunk.map((id) => checkWork(type, id)))));
  }
  const errors = results.filter((r) => r === 'error').length;
  const items = results.filter((r) => r && r !== 'error');
  const failing = errors > IDS_PER_BATCH / 2;
  return { failing, payload: { type, checked: IDS_PER_BATCH, errors, items } };
}

async function getBatchCached(type, max, shard) {
  const key = `${type}:${max}:${shard}`;
  const now = Date.now();
  const cached = memoryCache.get(key);
  if (cached && cached.expiresAt > now) {
    return { failing: false, payload: cached.payload, hit: true };
  }

  if (inFlight.has(key)) {
    return inFlight.get(key);
  }

  const promise = (async () => {
    const res = await fetchBatchFromPixiv(type, max);
    if (!res.failing) {
      memoryCache.set(key, { expiresAt: Date.now() + CACHE_MS, payload: res.payload });
    }
    return { ...res, hit: false };
  })().finally(() => {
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
    return sendJson(res, 200, { ok: true, cachedShards: memoryCache.size });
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
    const { failing, payload, hit } = await getBatchCached(type, max, shard);
    return sendJson(
      res,
      failing ? 503 : 200,
      payload,
      failing ? ERROR_CACHE_SECONDS : CACHE_SECONDS,
      { 'X-Memory-Cache': hit ? 'HIT' : 'MISS' }
    );
  }

  return sendJson(res, 404, { error: 'not found' });
});

server.listen(PORT, () => {
  console.log(`Listening on port ${PORT}`);
});
