// 킥오프 11 — Cloudflare 게임 서버
// 1) 게임 화면(index.html)을 보내 주고
// 2) /ws 로 들어온 플레이어들의 메시지를 상대에게 그대로 전달해요 (웹소켓 중계).
//    플레이어끼리 직접 연결하지 않으니 학교·공용 와이파이에서도 연결돼요.
import { DurableObject } from 'cloudflare:workers';

const J = (o) => JSON.stringify(o);
const OPEN = 1;

export class Hub extends DurableObject {
  constructor(ctx, env) {
    super(ctx, env);
    // 연결 유지용 ping 은 서버를 깨우지 않고 바로 pong 으로 답해요.
    ctx.setWebSocketAutoResponse(new WebSocketRequestResponsePair('ping', 'pong'));
  }

  live(tag) {
    return this.ctx.getWebSockets(tag).filter((w) => w.readyState === OPEN);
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
    if (this.live(id).length) {
      this.ctx.acceptWebSocket(server);
      server.serializeAttachment({ done: 1 });
      server.send(J({ t: 'err', type: 'unavailable-id' }));
      server.close(4000, 'taken');
      return new Response(null, { status: 101, webSocket: client });
    }
    this.ctx.acceptWebSocket(server, [id]);
    server.serializeAttachment({ id, k: key, pa: [] });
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
    const t = to ? this.live(to)[0] : null;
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

export default {
  async fetch(req, env) {
    const url = new URL(req.url);
    if (url.pathname === '/api/k11')
      return new Response(J({ relay: true, v: 1 }), {
        headers: { 'Content-Type': 'application/json', 'Cache-Control': 'no-store', 'Access-Control-Allow-Origin': '*' },
      });
    if (url.pathname === '/ws') return env.HUB.get(env.HUB.idFromName('main')).fetch(req);
    return env.ASSETS.fetch(req);
  },
};
