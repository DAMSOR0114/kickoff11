// 킥오프 11 — Cloudflare 게임 서버
// 1) 게임 화면(index.html)을 보내 주고
// 2) /ws 로 들어온 플레이어들의 메시지를 상대에게 그대로 전달해요 (웹소켓 중계).
// 3) /api/... 로 랭크전 계정·매칭·Elo 점수·리더보드를 관리해요.
//    플레이어끼리 직접 연결하지 않으니 학교·공용 와이파이에서도 연결돼요.
import { DurableObject } from 'cloudflare:workers';

const J = (o) => JSON.stringify(o);
// 팀 이름: 한글·영어·숫자·띄어쓰기 1~12자 (비우면 '' = 닉네임으로 보여요). 틀리면 null.
const TEAM_ERR = '팀 이름은 한글·영어·숫자 12자 이내로 해 주세요';
const teamName = (v) => { const t = String(v == null ? '' : v).replace(/\s+/g, ' ').trim(); if (!t) return ''; return /^[가-힣a-zA-Z0-9 _.·-]{1,12}$/.test(t) ? t : null; };
const OPEN = 1;
// 핑(10초마다)이 이만큼 끊긴 연결은 죽은 걸로 보고 정리해요 (아이패드가 잠들거나 탭이 닫힌 경우).
const STALE_MS = 35000;

export class Hub extends DurableObject {
  constructor(ctx, env) {
    super(ctx, env);
    // 연결 유지용 ping 은 서버를 깨우지 않고 바로 pong 으로 답해요.
    ctx.setWebSocketAutoResponse(new WebSocketRequestResponsePair('ping', 'pong'));
  }

  live(tag) {
    return this.ctx.getWebSockets(tag).filter((w) => w.readyState === OPEN);
  }

  // 마지막 핑 이후 너무 오래 조용한 연결이면 true
  stale(w) {
    const a = w.deserializeAttachment() || {};
    let last = a.t || 0;
    try { const ts = this.ctx.getWebSocketAutoResponseTimestamp(w); if (ts) last = Math.max(last, ts.getTime()); } catch (e) {}
    return last > 0 && Date.now() - last > STALE_MS;
  }

  evict(w) { this.bye(w); try { w.close(4003, 'stale'); } catch (e) {} }

  // 이 아이디를 잡고 있는 연결 중 살아 있는 것만 (죽은 건 정리)
  alive(id) {
    const out = [];
    for (const w of this.live(id)) { if (this.stale(w)) this.evict(w); else out.push(w); }
    return out;
  }

  async fetch(req) {
    if (req.headers.get('Upgrade') !== 'websocket') return new Response('websocket only', { status: 426 });
    const url = new URL(req.url);
    const id = (url.searchParams.get('id') || '').slice(0, 64);
    const key = (url.searchParams.get('k') || '').slice(0, 64);
    const [client, server] = Object.values(new WebSocketPair());
    if (!/^[\w-]{3,64}$/.test(id)) {
      this.ctx.acceptWebSocket(server);
      server.serializeAttachment({ done: 1 });
      server.send(J({ t: 'err', type: 'invalid-id' }));
      server.close(4001, 'bad id');
      return new Response(null, { status: 101, webSocket: client });
    }
    const old = this.live(id);
    // 같은 기기가 다시 접속한 거면(같은 열쇠) 예전 연결을 끊고 새로 받아요.
    for (const w of old) {
      const a = w.deserializeAttachment() || {};
      if (key && a.k === key) { this.bye(w); try { w.close(4002, 'replaced'); } catch (e) {} }
    }
    if (this.alive(id).length) {
      this.ctx.acceptWebSocket(server);
      server.serializeAttachment({ done: 1 });
      server.send(J({ t: 'err', type: 'unavailable-id' }));
      server.close(4000, 'taken');
      return new Response(null, { status: 101, webSocket: client });
    }
    this.ctx.acceptWebSocket(server, [id]);
    server.serializeAttachment({ id, k: key, pa: [], t: Date.now() });
    server.send(J({ t: 'open', id }));
    return new Response(null, { status: 101, webSocket: client });
  }

  link(ws, a, p) {
    if (!a.pa.includes(p)) { a.pa.push(p); if (a.pa.length > 8) a.pa.shift(); ws.serializeAttachment(a); }
  }

  async webSocketMessage(ws, msg) {
    if (typeof msg !== 'string') return;
    let m;
    try { m = JSON.parse(msg); } catch (e) { return; }
    const a = ws.deserializeAttachment();
    if (!a || !a.id || a.done) return;
    const to = typeof m.to === 'string' ? m.to : '';
    const t = to ? (m.t === 'conn' ? this.alive(to)[0] : this.live(to)[0]) : null;
    if (!t) { if (m.t === 'conn') ws.send(J({ t: 'err', type: 'peer-unavailable', cid: m.cid })); return; }
    if (m.t === 'conn') {
      this.link(ws, a, to);
      const b = t.deserializeAttachment();
      if (b && b.pa) this.link(t, b, a.id);
    }
    m.from = a.id;
    delete m.to;
    try { t.send(J(m)); } catch (e) {}
  }

  bye(ws) {
    const a = ws.deserializeAttachment();
    if (!a || !a.id || a.done) return;
    a.done = 1;
    try { ws.serializeAttachment(a); } catch (e) {}
    for (const p of a.pa || []) for (const t of this.live(p)) { try { t.send(J({ t: 'gone', from: a.id })); } catch (e) {} }
  }

  async webSocketClose(ws, code) {
    this.bye(ws);
    try { ws.close(1000, 'bye'); } catch (e) {}
  }

  async webSocketError(ws) {
    this.bye(ws);
  }
}


// ===== 랭크전: 계정 · 매칭 · Elo 점수 · 리더보드 =====
const START_ELO = 1000;
const rid = (n) => { const a = new Uint8Array(n); crypto.getRandomValues(a); return [...a].map((x) => 'abcdefghijkmnpqrstuvwxyz23456789'[x % 32]).join(''); };
const hex = (buf) => [...new Uint8Array(buf)].map((x) => x.toString(16).padStart(2, '0')).join('');
const sha = async (t) => hex(await crypto.subtle.digest('SHA-256', new TextEncoder().encode(t)));
const kOf = (g) => (g < 10 ? 40 : 32); // 처음 10판은 점수가 더 크게 움직여요

export class League extends DurableObject {
  constructor(ctx, env) {
    super(ctx, env);
    this.sql = ctx.storage.sql;
    this.sql.exec(`CREATE TABLE IF NOT EXISTS acct(id TEXT PRIMARY KEY, th TEXT UNIQUE, name TEXT, nk TEXT UNIQUE, elo INTEGER, w INTEGER, d INTEGER, l INTEGER, g INTEGER, created INTEGER, seen INTEGER)`);
    this.sql.exec(`CREATE TABLE IF NOT EXISTS mt(id TEXT PRIMARY KEY, a TEXT, b TEXT, ra INTEGER, rb INTEGER, room TEXT, created INTEGER, rep_a TEXT, rep_b TEXT, rep_t INTEGER, status TEXT, da INTEGER, db INTEGER)`);
    this.sql.exec(`CREATE INDEX IF NOT EXISTS acct_elo ON acct(elo DESC)`);
    // v3: 팀 이름 칸 (예전 계정은 비어 있어요)
    if (!this.sql.exec(`PRAGMA table_info(acct)`).toArray().some((c) => c.name === 'team')) this.sql.exec(`ALTER TABLE acct ADD COLUMN team TEXT`);
    this.q = new Map();
    this.assigned = new Map();
  }
  row(q, ...b) { const r = this.sql.exec(q, ...b).toArray(); return r[0] || null; }
  pub(a) { return { id: a.id, name: a.name, team: a.team || '', elo: a.elo, w: a.w, d: a.d, l: a.l, g: a.g }; }
  async auth(req) {
    const h = req.headers.get('Authorization') || '';
    const t = h.startsWith('Bearer ') ? h.slice(7).trim() : '';
    if (!t || t.length > 80) return null;
    const a = this.row(`SELECT * FROM acct WHERE th=?`, await sha(t));
    if (a) this.sql.exec(`UPDATE acct SET seen=? WHERE id=?`, Date.now(), a.id);
    return a;
  }
  rankOf(a) { const r = this.row(`SELECT COUNT(*) AS c FROM acct WHERE elo>?`, a.elo); const t = this.row(`SELECT COUNT(*) AS c FROM acct`); return { rank: (r ? r.c : 0) + 1, total: t ? t.c : 1 }; }

  resolve(m, now) {
    if (!m || m.status !== 'open') return m;
    const A = m.rep_a ? JSON.parse(m.rep_a) : null, B = m.rep_b ? JSON.parse(m.rep_b) : null;
    let sa = null, voidIt = false;
    const res = (R) => (R.ff ? 1 : R.my > R.op ? 1 : R.my < R.op ? 0 : 0.5);
    if (A && B) {
      if (A.my === B.op && A.op === B.my && !A.ff && !B.ff) sa = res(A);
      else if (A.ff && !B.ff) sa = 1; else if (B.ff && !A.ff) sa = 0;
      else voidIt = true;
    } else if (A || B) {
      const R = A || B; if (now - m.rep_t < (R.ff ? 20000 : 90000)) return m;
      sa = A ? res(A) : 1 - res(B);
    } else { if (now - m.created > 30 * 60000) voidIt = true; else return m; }
    if (voidIt) { this.sql.exec(`UPDATE mt SET status='void' WHERE id=?`, m.id); m.status = 'void'; return m; }
    const a = this.row(`SELECT * FROM acct WHERE id=?`, m.a), b = this.row(`SELECT * FROM acct WHERE id=?`, m.b);
    if (!a || !b) { this.sql.exec(`UPDATE mt SET status='void' WHERE id=?`, m.id); m.status = 'void'; return m; }
    const ea = 1 / (1 + Math.pow(10, (m.rb - m.ra) / 400));
    const da = Math.round(kOf(a.g) * (sa - ea)), db = Math.round(kOf(b.g) * ((1 - sa) - (1 - ea)));
    const up = (x, d, s) => this.sql.exec(`UPDATE acct SET elo=?, w=w+?, d=d+?, l=l+?, g=g+1 WHERE id=?`, Math.max(100, x.elo + d), s === 1 ? 1 : 0, s === 0.5 ? 1 : 0, s === 0 ? 1 : 0, x.id);
    up(a, da, sa); up(b, db, 1 - sa);
    this.sql.exec(`UPDATE mt SET status='done', da=?, db=? WHERE id=?`, da, db, m.id);
    m.status = 'done'; m.da = da; m.db = db; return m;
  }

  async fetch(req) {
    const url = new URL(req.url), path = url.pathname, now = Date.now();
    const out = (o, s = 200) => new Response(J(o), { status: s, headers: { 'Content-Type': 'application/json', 'Cache-Control': 'no-store' } });
    let body = {};
    if (req.method === 'POST') { try { body = await req.json(); } catch (e) { body = {}; } }
    if (path === '/api/lb') {
      const top = this.sql.exec(`SELECT name, team, elo, w, d, l, g FROM acct ORDER BY elo DESC, g DESC, created ASC LIMIT 100`).toArray();
      const t = this.row(`SELECT COUNT(*) AS c FROM acct`);
      return out({ top, total: t ? t.c : 0 });
    }
    if (path === '/api/acct' && req.method === 'POST') {
      const name = String(body.name || '').trim();
      if (!/^[가-힣a-zA-Z0-9_]{2,10}$/.test(name)) return out({ error: '닉네임은 한글·영어·숫자 2~10자로 해 주세요' }, 400);
      const team = teamName(body.team);
      if (team === null) return out({ error: TEAM_ERR }, 400);
      if (this.row(`SELECT id FROM acct WHERE nk=?`, name.toLowerCase())) return out({ error: '이미 있는 닉네임이에요' }, 409);
      const token = rid(24) + rid(24), id = 'u' + rid(10);
      this.sql.exec(`INSERT INTO acct(id, th, name, nk, elo, w, d, l, g, created, seen, team) VALUES(?,?,?,?,?,0,0,0,0,?,?,?)`, id, await sha(token), name, name.toLowerCase(), START_ELO, now, now, team);
      const a = this.row(`SELECT * FROM acct WHERE id=?`, id);
      return out({ token, ...this.pub(a), ...this.rankOf(a) });
    }
    const me = await this.auth(req);
    if (!me) return out({ error: '계정을 찾을 수 없어요' }, 401);
    if (path === '/api/me') return out({ ...this.pub(me), ...this.rankOf(me) });
    if (path === '/api/team' && req.method === 'POST') {
      const team = teamName(body.team);
      if (team === null) return out({ error: TEAM_ERR }, 400);
      this.sql.exec(`UPDATE acct SET team=? WHERE id=?`, team, me.id);
      const a = this.row(`SELECT * FROM acct WHERE id=?`, me.id);
      return out({ ...this.pub(a), ...this.rankOf(a) });
    }
    if (path === '/api/rq/cancel') { this.q.delete(me.id); return out({ ok: true }); }
    if (path === '/api/rq') {
      for (const [k, v] of this.assigned) if (now - v.t > 30000) this.assigned.delete(k);
      if (this.assigned.has(me.id)) { const m = this.assigned.get(me.id); this.assigned.delete(me.id); return out(m.o); }
      for (const [k, v] of this.q) if (now - v.seen > 6000) this.q.delete(k);
      const mine = this.q.get(me.id) || { t: now };
      mine.seen = now; mine.elo = me.elo; mine.name = me.name; mine.team = me.team || ''; this.q.set(me.id, mine);
      let best = null, bd = 1e9;
      for (const [k, v] of this.q) {
        if (k === me.id) continue;
        const wait = Math.max(now - v.t, now - mine.t) / 1000, tol = 150 + 30 * wait, d = Math.abs(v.elo - me.elo);
        if (d <= tol && d < bd) { bd = d; best = [k, v]; }
      }
      if (!best) return out({ state: 'wait', n: this.q.size });
      const [oid, ov] = best;
      this.q.delete(oid); this.q.delete(me.id);
      const mid = 'm' + rid(12), room = 'rk' + rid(8);
      this.sql.exec(`INSERT INTO mt(id, a, b, ra, rb, room, created, status) VALUES(?,?,?,?,?,?,?,'open')`, mid, oid, me.id, ov.elo, me.elo, room, now);
      this.assigned.set(oid, { t: now, o: { state: 'match', mid, room, host: true, opp: { name: me.name, elo: me.elo, team: me.team || '' } } });
      return out({ state: 'match', mid, room, host: false, opp: { name: ov.name, elo: ov.elo, team: ov.team || '' } });
    }
    if (path === '/api/res') {
      const mid = String(req.method === 'POST' ? body.mid : url.searchParams.get('mid') || '');
      let m = this.row(`SELECT * FROM mt WHERE id=?`, mid);
      if (!m || (m.a !== me.id && m.b !== me.id)) return out({ error: '경기를 찾을 수 없어요' }, 404);
      const isA = m.a === me.id;
      if (req.method === 'POST' && m.status === 'open' && !(isA ? m.rep_a : m.rep_b)) {
        const rep = J({ my: Math.max(0, Math.min(99, body.my | 0)), op: Math.max(0, Math.min(99, body.op | 0)), ff: body.ff ? 1 : 0 });
        this.sql.exec(`UPDATE mt SET ${isA ? 'rep_a' : 'rep_b'}=?, rep_t=COALESCE(rep_t, ?) WHERE id=?`, rep, now, mid);
        m = this.row(`SELECT * FROM mt WHERE id=?`, mid);
      }
      m = this.resolve(m, now);
      const a = this.row(`SELECT * FROM acct WHERE id=?`, me.id);
      return out({ status: m.status, delta: m.status === 'done' ? (isA ? m.da : m.db) : 0, elo: a.elo, ...this.rankOf(a) });
    }
    return out({ error: 'not found' }, 404);
  }
}

export default {
  async fetch(req, env) {
    const url = new URL(req.url);
    const cors = { 'Access-Control-Allow-Origin': '*', 'Access-Control-Allow-Headers': 'Content-Type, Authorization', 'Access-Control-Allow-Methods': 'GET, POST, OPTIONS' };
    if (url.pathname.startsWith('/api/') && req.method === 'OPTIONS') return new Response(null, { headers: cors });
    if (url.pathname === '/api/k11')
      return new Response(J({ relay: true, rank: true, team: true, v: 3 }), { headers: { 'Content-Type': 'application/json', 'Cache-Control': 'no-store', ...cors } });
    if (/^\/api\/(acct|me|team|lb|rq|rq\/cancel|res)$/.test(url.pathname)) {
      const r = await env.LEAGUE.get(env.LEAGUE.idFromName('league-1'), { locationHint: 'apac' }).fetch(req);
      const h = new Headers(r.headers); for (const [k, v] of Object.entries(cors)) h.set(k, v);
      return new Response(r.body, { status: r.status, headers: h });
    }
    // 한국에서 가까운 아시아 서버에 자리를 잡아요
    if (url.pathname === '/ws') return env.HUB.get(env.HUB.idFromName('apac-1'), { locationHint: 'apac' }).fetch(req);
    return env.ASSETS.fetch(req);
  },
};
