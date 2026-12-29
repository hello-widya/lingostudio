// English Studio sync - Vercel Serverless Function + Upstash Redis (REST).
// Tanpa dependensi. Butuh env: KV_REST_API_URL + KV_REST_API_TOKEN
// (atau UPSTASH_REDIS_REST_URL + UPSTASH_REDIS_REST_TOKEN).
//
// Model data per pengguna (kunci = SHA-256 dari kode sinkron, dihitung di browser):
//   hash  es:v1:<id>    field: t:<itemId> | d:<itemId> | rev
//   zset  es:v1:<id>:z  member = nama field, skor = nomor revisi (naik terus)
// Setiap item menyimpan {at, rev, v}. Aturan konflik: "at" (waktu ubah) terbaru menang.

const REST_URL = process.env.KV_REST_API_URL || process.env.UPSTASH_REDIS_REST_URL;
const REST_TOKEN = process.env.KV_REST_API_TOKEN || process.env.UPSTASH_REDIS_REST_TOKEN;

const MAX_ITEM = 900000;     // batas satu item (batas request Redis gratis 1 MB)
const MAX_PUSH_ITEMS = 300;
const PAGE_ITEMS = 200;
const PAGE_BYTES = 3000000;  // batas respons Vercel 4,5 MB

async function redis(commands) {
  const r = await fetch(REST_URL + '/pipeline', {
    method: 'POST',
    headers: { Authorization: 'Bearer ' + REST_TOKEN, 'Content-Type': 'application/json' },
    body: JSON.stringify(commands),
  });
  const text = await r.text();
  let j;
  try { j = JSON.parse(text); } catch (e) { throw new Error('Redis membalas tidak valid (' + r.status + ')'); }
  if (!r.ok) throw new Error('Redis error ' + r.status + (j && j.error ? ': ' + j.error : ''));
  return j.map(function (x) {
    if (x && x.error) throw new Error('Redis: ' + x.error);
    return x.result;
  });
}

function parse(s) { try { return s ? JSON.parse(s) : null; } catch (e) { return null; } }
const isNum = function (n) { return typeof n === 'number' && isFinite(n); };
const ID_RE = /^[A-Za-z0-9_-]{1,64}$/;

module.exports = async function handler(req, res) {
  res.setHeader('Cache-Control', 'no-store');
  res.setHeader('Access-Control-Allow-Origin', process.env.ALLOW_ORIGIN || '*');
  res.setHeader('Access-Control-Allow-Methods', 'POST, GET, OPTIONS');
  res.setHeader('Access-Control-Allow-Headers', 'Content-Type');
  if (req.method === 'OPTIONS') return res.status(204).end();
  if (!REST_URL || !REST_TOKEN) {
    return res.status(500).json({ error: 'Redis belum disambungkan di Vercel (env KV_REST_API_URL / KV_REST_API_TOKEN belum ada).' });
  }
  if (req.method === 'GET') return res.status(200).json({ ok: true });
  if (req.method !== 'POST') return res.status(405).json({ error: 'Metode tidak didukung.' });

  try {
    const body = typeof req.body === 'string' ? JSON.parse(req.body) : req.body || {};
    const uid = body.id;
    if (typeof uid !== 'string' || !/^[a-f0-9]{64}$/.test(uid)) return res.status(400).json({ error: 'ID sinkron tidak valid.' });
    const clientRev = isNum(body.rev) && body.rev >= 0 ? Math.floor(body.rev) : 0;
    const push = body.push || {};
    const H = 'es:v1:' + uid, Z = H + ':z';

    // --- 1. Validasi kiriman, kumpulkan field yang perlu dibandingkan
    const items = []; // {field, kind, at, v}
    (Array.isArray(push.t) ? push.t : []).slice(0, MAX_PUSH_ITEMS).forEach(function (t) {
      if (!t || !ID_RE.test(String(t.id)) || !isNum(t.at) || !t.v || typeof t.v !== 'object') return;
      const str = JSON.stringify(t.v);
      if (str.length > MAX_ITEM) return;
      items.push({ field: 't:' + t.id, id: t.id, kind: 't', at: t.at, str: str });
    });
    (Array.isArray(push.d) ? push.d : []).slice(0, MAX_PUSH_ITEMS).forEach(function (d) {
      if (!d || !ID_RE.test(String(d.id)) || !isNum(d.at)) return;
      items.push({ field: 'd:' + d.id, id: d.id, kind: 'd', at: d.at });
    });

    // --- 2. Baca kondisi server untuk item yang dikirim
    const lookup = ['rev'];
    items.forEach(function (it) {
      if (it.kind === 't') { lookup.push('t:' + it.id, 'd:' + it.id); }
      else if (it.kind === 'd') { lookup.push('t:' + it.id, 'd:' + it.id); }
    });
    const uniq = Array.from(new Set(lookup));
    const got = (await redis([['HMGET', H].concat(uniq)]))[0] || [];
    const cur = {};
    uniq.forEach(function (f, i) { cur[f] = got[i]; });
    let serverRev = parseInt(cur.rev, 10) || 0;

    // --- 3. Putuskan mana yang diterima (waktu ubah terbaru menang)
    const accepted = [];
    const reject = new Set(); // field yang server-nya lebih baru: dikirim balik ke klien
    items.forEach(function (it) {
      const ex = parse(cur['t:' + it.id]);
      const tomb = (it.kind === 't' || it.kind === 'd') ? parse(cur['d:' + it.id]) : null;
      if (it.kind === 't') {
        if (ex && ex.at > it.at) { reject.add('t:' + it.id); return; }
        if (tomb && tomb.at > it.at) { reject.add('d:' + it.id); return; }
      } else if (it.kind === 'd') {
        if (ex && ex.at > it.at) { reject.add('t:' + it.id); return; }
        if (tomb && tomb.at >= it.at) return; // sudah tercatat
      }
      accepted.push(it);
    });

    // --- 4. Tulis yang diterima
    const acceptedFields = new Set();
    if (accepted.length) {
      const endRev = (await redis([['HINCRBY', H, 'rev', accepted.length]]))[0];
      let r = endRev - accepted.length;
      const cmds = [];
      accepted.forEach(function (it) {
        r += 1;
        if (it.kind === 't') {
          cmds.push(['HSET', H, 't:' + it.id, '{"at":' + it.at + ',"rev":' + r + ',"v":' + it.str + '}']);
          cmds.push(['ZADD', Z, r, 't:' + it.id]);
          cmds.push(['HDEL', H, 'd:' + it.id], ['ZREM', Z, 'd:' + it.id]);
          acceptedFields.add('t:' + it.id);
        } else if (it.kind === 'd') {
          cmds.push(['HSET', H, 'd:' + it.id, JSON.stringify({ at: it.at, rev: r })]);
          cmds.push(['ZADD', Z, r, 'd:' + it.id]);
          cmds.push(['HDEL', H, 't:' + it.id], ['ZREM', Z, 't:' + it.id]);
          acceptedFields.add('d:' + it.id);
        }
      });
      await redis(cmds);
      serverRev = endRev;
    }

    // --- 5. Ambil perubahan yang belum dimiliki klien
    const out = { rev: serverRev, more: false, t: [], d: [] };
    let bytes = 0;
    function take(field, raw) {
      const o = parse(raw); if (!o) return false;
      if (field.indexOf('t:') === 0) out.t.push({ id: field.slice(2), at: o.at, v: o.v });
      else if (field.indexOf('d:') === 0) out.d.push({ id: field.slice(2), at: o.at });
      return true;
    }
    // a) item yang ditolak (server lebih baru): selalu dikirim balik
    if (reject.size) {
      const rf = Array.from(reject);
      const rv = (await redis([['HMGET', H].concat(rf)]))[0] || [];
      rf.forEach(function (f, i) { if (rv[i]) { bytes += rv[i].length; take(f, rv[i]); } });
    }
    // b) item dengan revisi lebih baru dari klien
    if (serverRev > clientRev) {
      const z = (await redis([['ZRANGEBYSCORE', Z, '(' + clientRev, '+inf', 'WITHSCORES', 'LIMIT', 0, PAGE_ITEMS]]))[0] || [];
      const rows = [];
      for (let i = 0; i < z.length; i += 2) rows.push({ f: z[i], s: Number(z[i + 1]) });
      const fields = rows.filter(function (x) { return !acceptedFields.has(x.f) && !reject.has(x.f); }).map(function (x) { return x.f; });
      let cutRev = null;
      if (fields.length) {
        const vals = (await redis([['HMGET', H].concat(fields)]))[0] || [];
        const byField = {};
        fields.forEach(function (f, i) { byField[f] = vals[i]; });
        for (let i = 0; i < rows.length; i++) {
          const f = rows[i].f;
          if (acceptedFields.has(f) || reject.has(f)) continue;
          const raw = byField[f];
          if (raw && bytes + raw.length > PAGE_BYTES && (out.t.length + out.d.length) > 0) { cutRev = rows[i - 1] ? rows[i - 1].s : clientRev; break; }
          if (raw) { bytes += raw.length; take(f, raw); }
        }
      }
      if (cutRev !== null) { out.rev = cutRev; out.more = true; }
      else if (rows.length >= PAGE_ITEMS) { out.rev = rows[rows.length - 1].s; out.more = true; }
    }
    return res.status(200).json(out);
  } catch (e) {
    return res.status(500).json({ error: 'Server sinkron gagal: ' + (e && e.message ? e.message : 'tidak diketahui') });
  }
};
