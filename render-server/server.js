import http from 'node:http';

const PORT = Number(process.env.PORT) || 3000;
const IDS_PER_BATCH = 60;
const CONCURRENCY = 10;
const MAX_ALLOWED_ID = 500_000_000;
const CACHE_SECONDS = 6 * 60 * 60;
const ERROR_CACHE_SECONDS = 60;

const PIXIV_HEADERS = {
  'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36',
  'Referer': 'https://www.pixiv.net/',
  'Accept': 'application/json',
};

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

async function handleBatch(type, max) {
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

function sendJson(res, status, data, cacheSeconds = 0) {
  const headers = {
    'Content-Type': 'application/json; charset=utf-8',
    'Access-Control-Allow-Origin': '*',
  };
  if (cacheSeconds > 0) {
    headers['Cache-Control'] = `public, max-age=${cacheSeconds}`;
  } else {
    headers['Cache-Control'] = 'no-store';
  }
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
    return sendJson(res, 200, { ok: true });
  }

  if (url.pathname === '/probe' || url.pathname === '/') {
    return sendJson(res, 200, await handleProbe());
  }

  if (url.pathname === '/batch') {
    const type = url.searchParams.get('type') === 'novel' ? 'novel' : 'illust';
    const max = Number.parseInt(url.searchParams.get('max'), 10);
    if (!(max >= 1 && max <= MAX_ALLOWED_ID)) {
      return sendJson(res, 400, { error: 'invalid parameters' });
    }
    const { failing, payload } = await handleBatch(type, max);
    return sendJson(res, failing ? 503 : 200, payload, failing ? ERROR_CACHE_SECONDS : CACHE_SECONDS);
  }

  return sendJson(res, 404, { error: 'not found' });
});

server.listen(PORT, () => {
  console.log(`Listening on port ${PORT}`);
});
