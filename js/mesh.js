import * as THREE from 'three';
import { ui, setNkn, setSig, setSigMeta } from './ui.js';
import { now, fmtAgo, isHex64, shortHex, rad, deg } from './utils.js';

// NKN mesh (sessions + packets)
export class Mesh {
  constructor(app) {
    this.app = app;
    this.client = null; this.selfPub = null; this.selfAddr = null;
    this.signallerHex = ''; this.DEFAULT_SIG = '8ad525942fc13bdf468a640a18716cbd91ba75d3bcb0ca198f73e9cd0cf34a88';

    this.peers = new Map();
    this.addrPool = new Map();
    this.latestPose = new Map();
    this.knownIds = new Map();

    // Sessions (ncp-js)
    this.sessions = new Map();   // pub -> session

    // stats
    this.hzCount = 0; this.sent = 0; this.dropped = 0;
    this.byteWindow = [];

    // 60 fps pose send target
    this.TARGET_HZ = 60;
    this.MIN_INTERVAL_MS = Math.floor(1000 / this.TARGET_HZ); // ~16ms
    this._lastSendAt = 0;

    // thresholds (smaller = more responsive)
    this.POS_EPS = 0.0015;          // ~1.5 mm
    this.ANG_EPS = rad(0.35);       // ~0.35°

    setInterval(() => {
      if (ui.poseHzEl)   ui.poseHzEl.textContent   = String(this.hzCount);
      if (ui.poseSentEl) ui.poseSentEl.textContent = String(this.sent);
      if (ui.poseDropEl) ui.poseDropEl.textContent = String(this.dropped);
      this.hzCount = 0; this._updateRate();
    }, 1000);
    setInterval(() => this._renderPeers(), 1500);

    this._applySig(localStorage.getItem('NKN_SIG_HEX') || '');
    this._connect();

    if (ui.hexSig) {
      ui.hexSig.value = localStorage.getItem('NKN_SIG_HEX') || '';
      ui.hexSig.addEventListener('input', () => this._applySig(ui.hexSig.value));
    }
    if (ui.nukeBtn) ui.nukeBtn.addEventListener('click', () => this._nuke());
  }

  _updateRate() {
    const t = now();
    this.byteWindow = this.byteWindow.filter(e => t - e.t < 5000);
    const bytes = this.byteWindow.reduce((s, e) => s + e.bytes, 0);
    if (ui.poseRateEl) ui.poseRateEl.textContent = ((bytes * 8) / 5000).toFixed(1);
  }
  _noteBytes(str) { try { const b = (new TextEncoder()).encode(str).length; this.byteWindow.push({ t: now(), bytes: b }); } catch { } }

  _applySig(raw) {
    const v = (raw || '').trim().toLowerCase();
    this.signallerHex = isHex64(v) ? v : this.DEFAULT_SIG;
    if (isHex64(v)) localStorage.setItem('NKN_SIG_HEX', v);
    setSig(`Mesh: targeting ${shortHex(this.signallerHex, 8, 8)}`, 'warn');
    setSigMeta('probing…');
  }

  _idSet(pub) { let s = this.knownIds.get(pub); if (!s) { s = new Set(['peer', 'web', 'phone', 'client']); this.knownIds.set(pub, s); } return s; }
  _bestAddrs(pub) {
    const ids = [...this._idSet(pub)];
    const candidates = new Set(ids.map(id => `${id}.${pub}`));
    const ent = this.peers.get(pub); if (ent?.addr) candidates.add(ent.addr);
    return [...candidates].sort((a, b) => {
      const A = this.addrPool.get(a) || {}, B = this.addrPool.get(b) || {};
      const ra = A.rttMs == null ? 1e12 : A.rttMs, rb = B.rttMs == null ? 1e12 : B.rttMs;
      if (ra !== rb) return ra - rb;
      return (B.lastAck || 0) - (A.lastAck || 0);
    });
  }

  async _connect() {
    try {
      setNkn('NKN: connecting…', 'warn');
      let hex = localStorage.getItem('NKN_SEED_HEX_V1');
      const makeSeed = () => { const u = new Uint8Array(32); crypto.getRandomValues(u); return Array.from(u).map(b => b.toString(16).padStart(2, '0')).join(''); };
      if (!isHex64(hex)) { hex = makeSeed(); localStorage.setItem('NKN_SEED_HEX_V1', hex); }
      this.client = new window.nkn.MultiClient({ seed: hex, identifier: 'web', numSubClients: 8, originalClient: true });

      // Session support (ncp-js) — guard for older SDKs
      try {
        if (typeof this.client.listen === 'function' && typeof this.client.onSession === 'function') {
          this.client.listen();
          this.client.onSession((session) => this._acceptSession(session));
        } else {
          console.warn('[NKN] Session API not available on this sdk build.');
        }
      } catch (e) { console.warn('[NKN] session init error', e); }

      this.client.onConnect(() => {
        this.selfAddr = this.client.addr || null;
        this.selfPub = (this.client.getPublicKey() || '').toLowerCase();
        if (ui.myAddr) ui.myAddr.textContent = this.selfAddr || '—';
        if (ui.myPub)  ui.myPub.textContent  = this.selfPub || '—';
        setNkn('NKN: connected', 'ok');
        this._blast({ type: 'hello', from: this.selfPub, ts: now() });
        this._blast({ type: 'peers_req', from: this.selfPub, ts: now() });
      });

      this.client.onMessage(({ src, payload }) => {
        if (src) { const m = /^([a-z0-9_-]+)\.([0-9a-f]{64})$/i.exec(src); if (m) { this._idSet(m[2].toLowerCase()).add(m[1]); } }
        let text = payload; if (payload instanceof Uint8Array) { try { text = new TextDecoder().decode(payload); } catch { } }
        if (typeof text !== 'string' || !text.trim().startsWith('{')) return;
        let msg = null; try { msg = JSON.parse(text); } catch { return; }
        const t = now();

        if (msg.type === 'hello' && msg.from) {
          const pub = msg.from.toLowerCase();
          this._touchPeer(pub, t);
          this.app.remotes.ensure(pub);
          return;
        }
        if (msg.type === 'hb') {
          this._sendRaw(src, JSON.stringify({ type: 'hb_ack', from: this.selfPub, t_client: msg.t_client }));
          this._touchPeer(msg.from, t); return;
        }
        if (msg.type === 'hb_ack' && typeof msg.t_client === 'number') {
          const rtt = Math.max(0, now() - msg.t_client);
          const m = this.addrPool.get(src) || {}; m.lastAck = now(); m.rttMs = rtt; this.addrPool.set(src, m);
          setSigMeta(`latency: ${Math.round(rtt)} ms`); return;
        }
        if (msg.type === 'peers' && Array.isArray(msg.items)) {
          for (const it of msg.items) {
            const pub = (it.pub || '').toLowerCase(); if (!pub || pub === this.selfPub) continue;
            this._touchPeer(pub, t);
            const ids = Array.isArray(it.ids) ? it.ids : []; ids.forEach(id => this._idSet(pub).add(id));
            if (it.addr) this.peers.get(pub).addr = it.addr;
            this.app.remotes.ensure(pub);
          }
          this._renderPeers(); return;
        }
        if (msg.type === 'peers_req') { this._sendRoster(src); return; }

        if (msg.type === 'pose' && msg.from && Array.isArray(msg.pose?.p) && Array.isArray(msg.pose?.q)) {
          const pub = msg.from.toLowerCase();
          this._touchPeer(pub, t);
          const info = { rtt: this.addrPool.get(src)?.rttMs ?? null, age: fmtAgo(now() - msg.ts) };
          const pose = msg.pose;
          this.latestPose.set(pub, { p: pose.p, q: pose.q, ts: msg.ts, j: pose.j ? 1 : 0 });
          this.app.remotes.update(pub, { p: pose.p, q: pose.q, j: pose.j ? 1 : 0 }, info);
          this._renderPeers();
          return;
        }
      });

      this.client.on('willreconnect', () => setNkn('NKN: reconnecting…', 'warn'));
      this.client.on('connectFailed', () => setNkn('NKN: connect failed', 'err'));
      this.client.on('close', () => setNkn('NKN: disconnected', 'err'));

      setInterval(() => this._heartbeat(), 6000);
      setInterval(() => this._blast({ type: 'peers_req', from: this.selfPub, ts: now() }), 20000);

    } catch (err) { console.warn(err); setNkn('NKN: init failed', 'err'); }
  }

  /* ---------- Session helpers ---------- */
  _acceptSession(session) {
    const m = /\.([0-9a-f]{64})$/i.exec(session.remoteAddr || "");
    const pub = m ? m[1].toLowerCase() : null;
    if (!pub) return;

    const prev = this.sessions.get(pub);
    if (prev && prev !== session) { try { prev.close?.(); } catch { } }
    this.sessions.set(pub, session);

    const readLoop = async () => {
      try {
        while (true) {
          const data = await session.read(); // Uint8Array
          if (!data || data.length === 0) break;
          // handle data if you multiplex control frames, etc.
        }
      } catch (e) {
        console.warn('[NKN][session] read error', e);
      } finally {
        this.sessions.delete(pub);
        try { session.close?.(); } catch { }
      }
    };
    readLoop();
    console.log('[NKN][session] established', session.localAddr, '⇄', session.remoteAddr);
  }

  async _getOrDialSession(pub) {
    const alive = this.sessions.get(pub);
    if (alive) return alive;

    const addrs = this._bestAddrs(pub);
    let lastErr;
    for (const to of addrs) {
      try {
        const s = await this.client.dial?.(to);
        if (!s) throw new Error('dial unsupported');
        this.sessions.set(pub, s);
        this._acceptSession(s);
        return s;
      } catch (e) { lastErr = e; }
    }
    try {
      const relay = `signal.${this.signallerHex}`;
      const s = await this.client.dial?.(relay);
      if (!s) throw new Error('dial unsupported');
      this.sessions.set(pub, s); this._acceptSession(s);
      return s;
    } catch (e) { throw lastErr || e; }
  }

  async _sessionWrite(pub, bytes) {
    const s = await this._getOrDialSession(pub);
    await s.write(bytes);
  }

  async sendStateSnapshot(pub, obj) {
    const enc = new TextEncoder().encode(JSON.stringify({ type: 'state', v: obj }));
    await this._sessionWrite(pub, enc);
  }
  async sendChunk(pub, chunkUint8) { await this._sessionWrite(pub, chunkUint8); }

  /* ---------- Packet utilities ---------- */
  _touchPeer(pub, ts) {
    if (!pub) return;
    const p = this.peers.get(pub) || { addr: null, lastTs: 0, isVestigial: false };
    p.lastTs = Math.max(p.lastTs || 0, ts || now());
    this.peers.set(pub, p);
    this._renderPeers();
  }

  _renderPeers() {
    const t = now();
    const rows = [...this.peers.entries()].sort((a, b) => (b[1].lastTs || 0) - (a[1].lastTs || 0));
    if (ui.peerList) ui.peerList.innerHTML = '';
    for (const [pub, ent] of rows) {
      const row = document.createElement('div'); row.className = 'peer';
      const dot = document.createElement('span'); const online = this._online(pub);
      dot.className = 'dot ' + (online ? 'ok' : 'warn');
      const left = document.createElement('div');
      const name = document.createElement('div'); name.className = 'name'; name.textContent = shortHex(pub, 8, 6);
      const meta = document.createElement('div'); meta.className = 'meta';
      const ago = ent.lastTs ? fmtAgo(t - (ent.lastTs || t)) + ' ago' : '—';
      meta.textContent = online ? (`online • ${ago}`) : (`last ${ago}`);
      const poseDiv = document.createElement('div'); poseDiv.className = 'pose';
      const lp = this.latestPose.get(pub);
      if (lp) {
        const eul = new THREE.Euler().setFromQuaternion(new THREE.Quaternion(lp.q[0], lp.q[1], lp.q[2], lp.q[3]), 'YXZ');
        poseDiv.textContent = `addr: ${ent.addr || '—'} | pose: ${lp.p.map(v => v.toFixed(2)).join(', ')} | yaw ${deg(eul.y).toFixed(1)}°${lp.j ? ' • jumped' : ''}`;
      } else {
        poseDiv.textContent = `addr: ${ent.addr || '—'} | pose: —`;
      }
      left.appendChild(name); left.appendChild(meta); left.appendChild(poseDiv);
      row.appendChild(dot); row.appendChild(left);
      if (ui.peerList) ui.peerList.appendChild(row);
    }
    let online = 0; for (const pub of this.peers.keys()) if (this._online(pub)) online++;
    if (ui.peerSummary) ui.peerSummary.textContent = `${this.peers.size} peers • ${online}/${this.addrPool.size} addrs online`;
  }

  _online(pub) {
    const addrs = this._bestAddrs(pub);
    const t = now();
    return addrs.some(a => (this.addrPool.get(a)?.lastAck || 0) > t - 12000);
  }

  _sendRoster(to) {
    const items = [];
    for (const [pub, ent] of this.peers.entries()) {
      items.push({ pub, ids: [...this._idSet(pub)], addr: ent.addr || null, last: ent.lastTs || 0 });
    }
    this._sendRaw(to, JSON.stringify({ type: 'peers', items, ts: now() }));
  }

  _targets() {
    const set = new Set();
    if (isHex64(this.signallerHex)) set.add(`signal.${this.signallerHex}`);
    for (const a of this.addrPool.keys()) set.add(a);
    for (const [pub] of this.peers.entries()) {
      this._idSet(pub).forEach(id => set.add(`${id}.${pub}`));
      set.add(`peer.${pub}`); set.add(`web.${pub}`); set.add(`phone.${pub}`);
    }
    return [...set].filter(a => a !== this.selfAddr);
  }

  _blast(obj) {
    const msg = JSON.stringify(obj);
    this._noteBytes(msg);
    for (const to of this._targets()) { this._sendRaw(to, msg).catch(() => { }); }
  }

  /**
   * Send pose at up to 60 fps. Tight thresholds; jumpEvent forces immediate send.
   * Expect q to be yaw-only (we keep bodies upright), as provided by app.js.
   */
  async sendPoseIfChanged(p, q, yOverride, jumpEvent = false) {
    const t = now();

    // 60 fps gate
    if (!jumpEvent && (t - (this._lastSendAt || 0)) < this.MIN_INTERVAL_MS) return;

    if (!this._posePrev) this._posePrev = { p: [p.x, p.y, p.z], q: [q.x, q.y, q.z, q.w], t: 0 };
    const prev = this._posePrev;

    const posDelta = Math.hypot(p.x - prev.p[0], p.y - prev.p[1], p.z - prev.p[2]);
    const dot = prev.q[0] * q.x + prev.q[1] * q.y + prev.q[2] * q.z + prev.q[3] * q.w;
    const ang = 2 * Math.acos(Math.min(1, Math.abs(dot)));

    const changed = posDelta > this.POS_EPS || ang > this.ANG_EPS || jumpEvent;
    if (!changed) return;

    this._posePrev = { p: [p.x, p.y, p.z], q: [q.x, q.y, q.z, q.w], t };

    const y = Number.isFinite(yOverride) ? yOverride : p.y;
    const pkt = JSON.stringify({
      type: 'pose', from: this.selfPub, ts: t,
      pose: {
        p: [+p.x.toFixed(3), +y.toFixed(3), +p.z.toFixed(3)],
        q: [+q.x.toFixed(4), +q.y.toFixed(4), +q.z.toFixed(4), +q.w.toFixed(4)],
        j: jumpEvent ? 1 : 0
      }
    });
    this._noteBytes(pkt);
    this.hzCount++;

    let anySent = false;
    for (const [pub] of this.peers.entries()) {
      if (pub === this.selfPub) continue;
      if (!this._online(pub)) continue;
      const addrs = this._bestAddrs(pub);
      let sent = false;
      for (const to of addrs) { try { await this._sendRaw(to, pkt); sent = true; break; } catch { } }
      if (!sent) { try { await this._sendRaw(`signal.${this.signallerHex}`, pkt); sent = true; } catch { } }
      if (sent) { this.sent++; anySent = true; } else { this.dropped++; }
    }

    // advance the send gate even if there were no peers, to avoid tight-looping
    this._lastSendAt = t;
  }

  _heartbeat() {
    const t = now();
    const ids = this._targets();
    for (const to of ids) {
      const m = this.addrPool.get(to) || {}; m.lastProbe = t; this.addrPool.set(to, m);
      const hb = JSON.stringify({ type: 'hb', from: this.selfPub, t_client: t });
      this._noteBytes(hb);
      this._sendRaw(to, hb).catch(() => { });
    }
  }

  _sendRaw(to, text) { return this.client.send(to, text, { noReply: true, maxHoldingSeconds: 1 }); }

  _nuke() {
    if (!confirm('This will wipe identity and caches. Continue?')) return;
    try {
      localStorage.removeItem('NKN_SEED_HEX_V1');
      localStorage.removeItem('NKN_SIG_HEX');
      for (const k of Object.keys(localStorage)) { if (/^tile:/.test(k) || k === 'elevCacheV1') localStorage.removeItem(k); }
    } finally { location.reload(); }
  }
}
