// 週計畫同步伺服器：只存加密過的資料，看不到內容。
// 每組同步碼對應一個 Durable Object（強一致），用版本號避免兩台同時寫入互相覆蓋。
const CODE = /^[A-Z2-9]{20}$/;
const CHUNK = 100000;          // 單一值上限 128 KiB，分段存
const MAX = 3_000_000;         // 單份資料上限約 3 MB

const cors = {
  'Access-Control-Allow-Origin': '*',
  'Access-Control-Allow-Methods': 'GET, PUT, OPTIONS',
  'Access-Control-Allow-Headers': 'Content-Type, X-Sync',
  'Access-Control-Max-Age': '86400',
};
const json = (o, status = 200) => new Response(JSON.stringify(o), { status, headers: { 'Content-Type': 'application/json', 'Cache-Control': 'no-store', ...cors } });

async function sha256(s) {
  const b = new Uint8Array(await crypto.subtle.digest('SHA-256', new TextEncoder().encode(s)));
  return [...b].map(x => x.toString(16).padStart(2, '0')).join('');
}

export default {
  async fetch(req, env) {
    if (req.method === 'OPTIONS') return new Response(null, { status: 204, headers: cors });
    const url = new URL(req.url);
    if (url.pathname !== '/s') return json({ error: 'not found' }, 404);
    if (req.method !== 'GET' && req.method !== 'PUT') return json({ error: 'method' }, 405);
    const code = req.headers.get('X-Sync') || '';
    if (!CODE.test(code)) return json({ error: 'bad code' }, 401);
    let body = null;
    if (req.method === 'PUT') {
      try { body = await req.json(); } catch { return json({ error: 'bad json' }, 400); }
      if (!body || typeof body.data !== 'string' || !Number.isInteger(body.base) || body.base < 0) return json({ error: 'bad request' }, 400);
      if (body.data.length > MAX) return json({ error: 'too large' }, 413);
    }
    const stub = env.SYNC.get(env.SYNC.idFromName(await sha256(code)));
    const r = await stub.fetch('https://box/s', { method: req.method, body: body && JSON.stringify(body) });
    return json(await r.json(), r.status);
  },
};

export class SyncBox {
  constructor(ctx) { this.ctx = ctx; }
  async fetch(req) {
    const s = this.ctx.storage;
    const body = req.method === 'PUT' ? await req.json() : null;
    // 讀版本到寫入之間不讓其他請求插隊
    return this.ctx.blockConcurrencyWhile(async () => {
      const meta = (await s.get('meta')) || { rev: 0, n: 0 };
      const read = async () => {
        if (!meta.n) return null;
        const keys = Array.from({ length: meta.n }, (_, i) => 'c' + i);
        const m = await s.get(keys);
        return keys.map(k => m.get(k)).join('');
      };
      if (!body) return Response.json({ rev: meta.rev, data: await read() });
      if (body.base !== meta.rev) return Response.json({ rev: meta.rev, data: await read() }, { status: 409 });
      const put = { meta: { rev: meta.rev + 1, n: Math.ceil(body.data.length / CHUNK) } };
      for (let i = 0; i * CHUNK < body.data.length; i++) put['c' + i] = body.data.slice(i * CHUNK, (i + 1) * CHUNK);
      await s.put(put);
      const stale = [];
      for (let i = put.meta.n; i < meta.n; i++) stale.push('c' + i);
      if (stale.length) await s.delete(stale);
      return Response.json({ rev: put.meta.rev });
    });
  }
}
