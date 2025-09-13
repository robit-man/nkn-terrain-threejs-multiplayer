#!/usr/bin/env python3
"""
client_signaling_server.py — NKN hub + Ollama bridge
(Session-backed chat context, ordered streaming with ACKs, control channel)

Fixes / Guarantees in this build:
- No Popen monkey-patch recursion. We record child start_time on spawn.
- Bridge watchdog: restart on crash, no-ready timeout, or stalled heartbeats.
- Streaming reliability: run final resend sweeps BEFORE llm.done is sent.
- Handles latent chunk buildup:
    • Node bridge always enqueues, continuously drains, optionally coalesces llm.chunk → llm.bulk
    • Python LLM stream bulk-buffers tiny deltas under backpressure and emits stats

Additions in this version:
- QR PNG endpoint: /qr.png (address or bootstrap URL)
- Camera sidecar using OpenCV:
    • /camera/start, /camera/stop, /camera/status
    • /camera/stream.mjpg (MJPEG with bbox; green when decoded)
    • /pair page to show QR and live camera
    • On successful QR decode, send ctrl.ping to scanned nkn:<address>
- Guaranteed camera shutdown on script stop (SIGINT/SIGTERM and atexit)
"""

# ──────────────────────────────────────────────────────────────────────
# I. bootstrap venv & deps (std-lib only)
# ──────────────────────────────────────────────────────────────────────
import os, sys, subprocess
from pathlib import Path
import importlib.util as _ilu

BASE_DIR = Path(__file__).resolve().parent
VENV_DIR = BASE_DIR / "venv"
BIN_DIR  = VENV_DIR / ("Scripts" if os.name == "nt" else "bin")
PY_VENV  = BIN_DIR / "python"

def _in_venv() -> bool:
    try:
        return Path(sys.executable).resolve() == PY_VENV.resolve()
    except Exception:
        return False

def _module_missing(mod: str) -> bool:
    return _ilu.find_spec(mod) is None

def _create_venv():
    if VENV_DIR.exists(): return
    import venv; venv.EnvBuilder(with_pip=True).create(VENV_DIR)
    subprocess.check_call([str(PY_VENV), "-m", "pip", "install", "--upgrade", "pip"])

def _ensure_deps():
    missing = []
    checks = [("flask", "flask"),
              ("flask-cors", "flask_cors"),
              ("eventlet", "eventlet"),
              ("PyJWT", "jwt"),
              ("ollama","ollama"),
              ("qrcode","qrcode"),
              ("opencv-python","cv2"),
              ("sounddevice","sounddevice"),    # >>> ADD (audio-in)
              ("numpy","numpy")]                # >>> ADD (audio buffer)


    for pkg, mod in checks:
        try:
            __import__(mod)
        except Exception:
            missing.append(pkg)

    # On Windows, curses is provided by the 'windows-curses' wheel.
    if os.name == "nt":
        try:
            import curses  # type: ignore
        except Exception:
            missing.append("windows-curses")

    if missing:
        subprocess.check_call([str(PY_VENV), "-m", "pip", "install", *missing])
        os.execv(str(PY_VENV), [str(PY_VENV), *sys.argv])


if not _in_venv():
    _create_venv()
    os.execv(str(PY_VENV), [str(PY_VENV), *sys.argv])

_ensure_deps()

# ──────────────────────────────────────────────────────────────────────
# II. heavy imports & eventlet patch
# ──────────────────────────────────────────────────────────────────────
import eventlet; eventlet.monkey_patch()

import json, secrets, signal, threading, base64, time, shutil, re, io, atexit
from datetime import datetime, timedelta, timezone
from subprocess import Popen, PIPE
from typing import Dict, Any, List, Optional

import jwt
from flask import Flask, jsonify, request, Response, send_file
from flask_cors import CORS

# Ollama
from ollama import Client as OllamaClient
from ollama import ResponseError as OllamaResponseError



# ──────────────────────────────────────────────────────────────────────
# X.a. Optional TUI (curses) with QR for address / bootstrap URL
#      (auto-disabled if not a TTY or DISABLE_TUI=1)
# ──────────────────────────────────────────────────────────────────────
def _qr_ascii(text: str, pad: int = 1) -> list[str]:
    import qrcode
    qr = qrcode.QRCode(border=1)
    qr.add_data(text); qr.make(fit=True)
    m = qr.get_matrix()
    on, off = "██", "  "
    rows = []
    hp = off * pad
    border = hp + "".join(off for _ in range(len(m[0]) + pad*2)) + hp
    rows.extend([border] * pad)
    for r in m:
        rows.append(hp + "".join(on if c else off for c in r) + hp)
    rows.extend([border] * pad)
    return rows

def _sync_resize(stdscr, prev_hw: tuple[int, int] | None, force: bool = False) -> tuple[int, int]:
    """
    Ensure curses' notion of screen size matches the real terminal.
    Returns the current (h, w). Call once at start with force=True, and
    on each loop to detect changes.
    """
    import curses
    h, w = stdscr.getmaxyx()
    ph, pw = prev_hw or (-1, -1)
    if force or h != ph or w != pw:
        # Update internal LINES/COLS if available (no-op on some builds)
        try: curses.update_lines_cols()
        except Exception: pass
        # Tell curses to recompute internal structures for (h, w)
        for fn in ("resize_term", "resizeterm"):
            try:
                getattr(curses, fn)(h, w)
                break
            except Exception:
                pass
        # Full repaint on next refresh
        try:
            stdscr.clearok(True)
        except Exception:
            pass
    return (h, w)
def _tui_loop(stdscr, http_port: int):
    """
    Curses TUI loop.
    [0] Status  [1] NKN QR ("<prefix>.<hexaddress>")  [2] Bootstrap QR

    The ASCII QR for [1] encodes exactly "<topic_prefix>.<hexaddress>".
    It strips any identifier (e.g., 'hub') and any 'nkn:' scheme.
    """
    import curses, time, os, re

    # --- helpers -----------------------------------------------------
    def _bootstrap_url():
        host = os.environ.get("TUI_BOOT_HOST", "localhost")
        return f"http://{host}:{state.get('http_port', http_port)}/bootstrap"

    def _pubkey_only(addr: str) -> str | None:
        """
        Accepts variants like:
          - 'nkn:<pubkey>'
          - '<identifier>.<pubkey>'
          - '<pubkey>'
        Returns just the hex public key in lowercase, or None if not ready.
        """
        if not addr:
            return None
        s = addr.strip()
        if s.startswith("nkn:"):
            s = s[4:]
        # Prefer the rightmost dot segment if it looks like hex
        parts = s.split(".")
        candidate = parts[-1].strip().lower()
        if re.fullmatch(r"[0-9a-f]{40,66}", candidate):  # NKN pubkeys are typically 64 hex chars
            return candidate
        # If the whole string is hex, accept it
        s_low = s.lower()
        if re.fullmatch(r"[0-9a-f]{40,66}", s_low):
            return s_low
        return None

    # --- init --------------------------------------------------------
    try: curses.curs_set(0)
    except Exception: pass
    stdscr.nodelay(True)
    stdscr.keypad(True)
    try: curses.use_default_colors()
    except Exception: pass

    stdscr.clear()
    stdscr.refresh()

    mode = 0  # 0 = status, 1 = NKN addr QR, 2 = bootstrap QR
    last = 0.0
    prev_hw = None
    prev_hw = _sync_resize(stdscr, prev_hw, force=True)

    HL = getattr(curses, "ACS_HLINE", ord("-"))

    while True:
        prev_hw = _sync_resize(stdscr, prev_hw, force=False)
        h, w = prev_hw
        now = time.time()
        if now - last < 0.05:
            time.sleep(0.02)
        last = now

        # tiny windows
        if h < 10 or w < 40:
            stdscr.erase()
            msg = "TUI: window too small — make it ≥ 10×40 (q quits)"
            try: stdscr.addstr(0, 0, msg[: max(0, w - 1)])
            except Exception: pass
            stdscr.refresh()
            ch = stdscr.getch()
            if ch in (ord('q'), 27):
                break
            continue

        # live status
        raw_addr = state.get("nkn_address")
        hexaddr = _pubkey_only(raw_addr or "")
        addr_ready = bool(hexaddr)
        ready = bool(state.get("bridge_ready", False))
        q  = int(state.get("bridge_q", 0) or 0)
        mb = int(state.get("bridge_mb", 0) or 0)

        stdscr.erase()

        # title
        title = "NKN Hub — TUI  [0] Status  [1] NKN QR  [2] Bootstrap QR  [q] Quit"
        try: stdscr.addstr(0, max(0, (w - len(title)) // 2), title)
        except Exception: pass
        try: stdscr.hline(1, 0, HL, max(0, w - 1))
        except Exception: pass

        # status panel
        lines = [
            f"Address: {(hexaddr if addr_ready else '(connecting…)')}",
            f"Topic:   {state.get('topic_prefix')}",
            f"HTTP:    http://localhost:{state.get('http_port', http_port)}/",
            f"Bridge:  {'READY' if ready else '…connecting'}   q={q}   rss≈{mb}MB",
        ]
        row = 2
        for ln in lines:
            if row < h - 4:
                try: stdscr.addstr(row, 2, ln[: max(0, w - 4)])
                except Exception: pass
            row += 1

        # QR panel
        foot = None
        if mode in (1, 2):
            if mode == 1:
                if addr_ready:
                    data = f"{state.get('topic_prefix', 'client')}.{hexaddr}"
                    qr_rows = _qr_ascii(data, pad=1)
                    qr_w = len(qr_rows[0]) if qr_rows else 0
                    top = min(h - len(qr_rows) - 2, row + 1)
                    if top < 2: top = 2
                    left = max(2, (w - qr_w) // 2)
                    for i, r in enumerate(qr_rows):
                        y = top + i
                        if 0 <= y < h - 2:
                            try: stdscr.addstr(y, left, r[: max(0, w - left - 1)])
                            except Exception: pass
                    foot = f"NKN address → {data}"
                else:
                    foot = "NKN address → (waiting for address…)"
            else:
                data = _bootstrap_url()
                qr_rows = _qr_ascii(data, pad=1)
                qr_w = len(qr_rows[0]) if qr_rows else 0
                top = min(h - len(qr_rows) - 2, row + 1)
                if top < 2: top = 2
                left = max(2, (w - qr_w) // 2)
                for i, r in enumerate(qr_rows):
                    y = top + i
                    if 0 <= y < h - 2:
                        try: stdscr.addstr(y, left, r[: max(0, w - left - 1)])
                        except Exception: pass
                foot = f"Bootstrap URL → {data}"

        # footer line + text
        if h >= 3:
            try: stdscr.hline(h - 3, 0, HL, max(0, w - 1))
            except Exception: pass
        if foot:
            try:
                truncated = foot[: max(0, w - 4)]
                stdscr.addstr(h - 2, 2, truncated + ("…" if len(foot) > len(truncated) else ""))
            except Exception:
                pass

        stdscr.refresh()

        ch = stdscr.getch()
        if ch in (ord('q'), 27):
            break
        elif ch == ord('0'):
            mode = 0
        elif ch == ord('1'):
            mode = 1
        elif ch == ord('2'):
            mode = 2



def _start_tui_if_possible(http_port: int):
    # opt-out via env: DISABLE_TUI=1
    if str(os.environ.get("DISABLE_TUI", "0")).lower() in ("1","true","yes","on"):
        return
    # need a TTY
    if not sys.stdout.isatty():
        return
    try:
        import curses  # may be provided by windows-curses on Windows
    except Exception:
        return
    import threading
    def _runner():
        try:
            curses.wrapper(lambda stdscr: _tui_loop(stdscr, http_port))
        except Exception:
            # keep failures non-fatal
            pass
    threading.Thread(target=_runner, daemon=True).start()




# ──────────────────────────────────────────────────────────────────────
# III. .env and config
# ──────────────────────────────────────────────────────────────────────
ENV_PATH = BASE_DIR / ".env"
if not ENV_PATH.exists():
    pw        = secrets.token_urlsafe(16)
    jwt_sec   = secrets.token_urlsafe(32)
    seed_hex  = secrets.token_hex(32)  # 64 hex chars
    topic_ns  = "client"
    ollama_host = "http://127.0.0.1:11434"
    # Default: disable WebRTC in browsers until a TURN is available
    disable_webrtc = "1"
    nkn_subclients = "4"  # default MultiClient sub-clients
    ENV_PATH.write_text(
        f"PEER_SHARED_SECRET={pw}\n"
        f"JWT_SECRET={jwt_sec}\n"
        f"NKN_SEED_HEX={seed_hex}\n"
        f"NKN_TOPIC_PREFIX={topic_ns}\n"
        f"OLLAMA_HOST={ollama_host}\n"
        f"NKN_DISABLE_WEBRTC={disable_webrtc}\n"
        f"NKN_NUM_SUBCLIENTS={nkn_subclients}\n"
    )
    print("→ wrote .env (defaults created)")

dotenv: Dict[str,str] = {}
for line in ENV_PATH.read_text().splitlines():
    if "=" in line and not line.lstrip().startswith("#"):
        k,v = line.split("=",1); dotenv[k.strip()] = v.strip()

PEER_PW       = dotenv.get("PEER_SHARED_SECRET","")
JWT_SECRET    = dotenv["JWT_SECRET"]
NKN_SEED_HEX  = dotenv["NKN_SEED_HEX"].lower().replace("0x","")
TOPIC_PREFIX  = dotenv.get("NKN_TOPIC_PREFIX","client")
os.environ.setdefault("WM_IDENT", TOPIC_PREFIX)
JWT_EXP       = timedelta(minutes=30)
OLLAMA_HOST   = dotenv.get("OLLAMA_HOST","http://127.0.0.1:11434")
DISABLE_WEBRTC= dotenv.get("NKN_DISABLE_WEBRTC", "1") in ("1","true","yes","on")
NKN_NUM_SUBCLIENTS = int(dotenv.get("NKN_NUM_SUBCLIENTS", "4"))

# Session policy
SESSION_TTL_SECS   = 60 * 45      # prune sessions idle > 45m
SESSION_MAX_TURNS  = 20           # keep last 20 user/assistant turns (40 msgs) + system
SESSION_LOCK = threading.RLock()

# Watchdog config (bridge)
READY_GRACE_SECS   = 45.0   # was 20.0
HB_INTERVAL_SECS   = 5.0
HB_STALL_SECS      = 180.0  # was 90.0

# ──────────────────────────────────────────────────────────────────────
# IV. Node NKN bridge (DM-first; hardened sends) + watchdog
# ──────────────────────────────────────────────────────────────────────
NODE_DIR = BASE_DIR / "bridge-node"
NODE_BIN = shutil.which("node")
NPM_BIN  = shutil.which("npm")
if not NODE_BIN or not NPM_BIN:
    sys.exit("‼️  Node.js and npm are required for the NKN bridge. Install Node 18+.")

BRIDGE_JS = NODE_DIR / "nkn_bridge.js"
PKG_JSON  = NODE_DIR / "package.json"

if not NODE_DIR.exists():
    NODE_DIR.mkdir(parents=True)
if not PKG_JSON.exists():
    print("→ Initializing bridge-node …")
    subprocess.check_call([NPM_BIN, "init", "-y"], cwd=NODE_DIR)
    subprocess.check_call([NPM_BIN, "install", "nkn-sdk@^1.3.6"], cwd=NODE_DIR)

BRIDGE_SRC = r"""
/* nkn_bridge.js — robust DM-only bridge for hub ⇄ clients
   - Always-enqueue, concurrent drain
   - Head coalescing of llm.chunk → llm.bulk (bounded by bytes/age/count)
   - Splits oversize bulks on size preflight or send error and retries
   - Adaptive backpressure (NORMAL/SOFT/HARD/CRITICAL) with hysteresis
   - Jittered WS suspend/backoff; watchdog heartbeats
   - Ignores 0.0 TPS-like rates in any smoothing
   - Detailed crit.* reports (includes mb, q, stack)

   Drop-in replacement for BRIDGE_SRC.
*/
'use strict';

const nkn = require('nkn-sdk');
const readline = require('readline');

/* ────────────────────────── ENV / CONFIG ────────────────────────── */
const SEED_HEX   = (process.env.NKN_SEED_HEX || '').toLowerCase().replace(/^0x/, '');
const TOPIC_NS   = process.env.NKN_TOPIC_PREFIX || 'client';
const NUM_SUBCLIENTS = parseInt(process.env.NKN_NUM_SUBCLIENTS || '4', 10) || 4;
const SEED_WS = (process.env.NKN_BRIDGE_SEED_WS || '')
  .split(',').map(s => s.trim()).filter(Boolean);

/* Queue & memory (initials; runtime can adapt) */
const MAX_QUEUE_INIT = parseInt(process.env.NKN_MAX_QUEUE || '4000', 10);
const HEAP_SOFT_MB   = parseInt(process.env.NKN_HEAP_SOFT_MB || '640', 10);
const HEAP_HARD_MB   = parseInt(process.env.NKN_HEAP_HARD_MB || '896', 10);

/* Drain behavior (initials; runtime can adapt) */
const DRAIN_BASE_INIT = parseInt(process.env.NKN_DRAIN_BASE || '192', 10);
const DRAIN_MAX_INIT  = parseInt(process.env.NKN_DRAIN_MAX_BATCH || '1536', 10);
const CATCHUP_AGE_MS  = parseInt(process.env.NKN_CATCHUP_AGE_MS || '500', 10);

/* Concurrency (initial; runtime can adapt) */
const SEND_CONC_INIT  = parseInt(process.env.NKN_SEND_CONC || '16', 10);

/* Coalescing / payload sizing (initials; runtime can adapt) */
const COALESCE_HEAD_INIT      = (process.env.NKN_COALESCE_HEAD || '0') !== '0';
const COALESCE_MAX_COUNT      = parseInt(process.env.NKN_COALESCE_MAX_COUNT || '9999999', 10);
const COALESCE_MAX_BYTES_INIT = parseInt(process.env.NKN_COALESCE_MAX_BYTES || '900000', 10);
const COALESCE_MAX_AGE_INIT   = parseInt(process.env.NKN_COALESCE_MAX_AGE_MS || '250', 10);
const COALESCE_BACKLOG_TRIGGER_INIT = parseInt(process.env.NKN_COALESCE_BACKLOG || '256', 10);
const DYNAMIC_COALESCE_LAT_MS_INIT  = parseInt(process.env.NKN_COALESCE_LAT_MS || '1000', 10);

/* Safety cap for NKN payloads; envelope headroom for JSON */
const MAX_PAYLOAD_BYTES = Number(process.env.NKN_MAX_PAYLOAD_BYTES || 900_000);
const ENVELOPE_OVERHEAD = 512;

/* Send defaults */
const SEND_OPTS = { noReply: true, maxHoldingSeconds: 120 };

/* ────────────────────────── RUNTIME (adaptive) ────────────────────────── */
const runtime = {
  maxQueue: MAX_QUEUE_INIT,
  drainBase: DRAIN_BASE_INIT,
  drainMax: DRAIN_MAX_INIT,
  sendConc: SEND_CONC_INIT,
  coalesceHead: COALESCE_HEAD_INIT,
  coalesceMaxBytes: COALESCE_MAX_BYTES_INIT,
  coalesceMaxAge: COALESCE_MAX_AGE_INIT,
  coalesceBacklogTrigger: COALESCE_BACKLOG_TRIGGER_INIT,
  dynamicCoalesceLatMs: DYNAMIC_COALESCE_LAT_MS_INIT,
  wsBackoffMs: 800,
  wsBackoffMax: 20000,
  phase: 'NORMAL',                 // NORMAL | SOFT | HARD | CRITICAL
  lastPhaseAt: 0
};

/* ────────────────────────── STATE ────────────────────────── */
let clientRef = null;
let READY = false;
let draining = false;
let suspendUntil = 0; // pause drain until ts (on WS flap)
const queue = [];     // items: { to, data } or { isPub:true, topic, data }

/* ────────────────────────── UTIL ────────────────────────── */
function sendToPy(obj) {
  try { process.stdout.write(JSON.stringify(obj) + '\n'); } catch { /* ignore */ }
}
function log(...args) { console.error('[bridge]', ...args); }
function heapMB() { const m = process.memoryUsage(); return Math.round((m.rss || 0) / 1024 / 1024); }
function rateLimit(fn, ms) { let last = 0; return (...a) => { const t = Date.now(); if (t - last > ms) { last = t; fn(...a); } }; }
const logSendErr = rateLimit((msg) => log('send warn', msg), 1500);
const clamp = (v, lo, hi) => Math.max(lo, Math.min(hi, v));
const jitter = (ms, pct=0.25) => ms + Math.floor(Math.random() * Math.floor(ms * pct));

function suspend(ms = 2000) { suspendUntil = Date.now() + ms; READY = false; }

/* Safe stringify size estimator */
function jsonSizeBytes(obj) {
  try { return Buffer.byteLength(JSON.stringify(obj), 'utf8'); }
  catch { return 0; }
}

/* ────────────────────────── ENQUEUE ────────────────────────── */
function enqueue(item) {
  if (!item || typeof item !== 'object') return;
  if (queue.length >= runtime.maxQueue) {
    // Drop oldest 10% to survive bursts; report once per spike window
    const drop = queue.splice(0, Math.ceil(runtime.maxQueue * 0.10));
    sendToPy({ type: 'queue.drop', drop: drop.length, q: queue.length });
  }
  // Stamp generator time for adaptive coalescing/catch-up
  if (!item.data) item.data = {};
  if (!item.data.gen_ts) item.data.gen_ts = item.data.ts || Date.now();

  queue.push(item);
  if (READY && Date.now() >= suspendUntil) kickDrain();
}

/* ────────────────────────── COALESCE HEAD ──────────────────────────
   Merge consecutive llm.chunk for the same stream/to into one llm.bulk.
   Under "severe" backlog (old head or long queue), we relax limits by allowing
   more items within the same byte cap.
--------------------------------------------------------------------- */
function tryCoalesceHead(force = false) {
  if (!runtime.coalesceHead && !force) return null;
  if (queue.length < 2) return null;

  const first = queue[0];
  if (!first) return null;
  const d0 = first.data || {};
  if (d0.event !== 'llm.chunk') return null;

  const to = first.to;
  const streamId = d0.id;
  const startTs = d0.gen_ts || Date.now();

  const countLimit = force ? Number.POSITIVE_INFINITY : COALESCE_MAX_COUNT;
  const hardCap = Math.min(runtime.coalesceMaxBytes || MAX_PAYLOAD_BYTES, MAX_PAYLOAD_BYTES - ENVELOPE_OVERHEAD);
  const byteLimit = hardCap;

  let bytes = jsonSizeBytes(d0);
  let count = 1;
  const items = [d0];

  for (let i = 1; i < queue.length && count < countLimit; i++) {
    const it = queue[i]; if (!it || it.to !== to) break;
    const dx = it.data || {};
    if (dx.event !== 'llm.chunk' || dx.id !== streamId) break;

    const sz = jsonSizeBytes(dx);
    const projected = bytes + sz + ENVELOPE_OVERHEAD;
    if (projected > byteLimit) break;

    if (!force) {
      const age = Date.now() - startTs;
      if (age > runtime.coalesceMaxAge) break;
    }

    items.push(dx);
    bytes += sz;
    count++;
  }

  if (count <= 1) return null;

  // Remove merged items from head
  queue.splice(0, count);

  const last = items[items.length - 1];
  return {
    to,
    data: {
      event: 'llm.bulk',
      id: streamId,
      items,                             // original llm.chunk payloads
      first_seq: items[0]?.seq,
      last_seq: last?.seq,
      count: items.length,
      seq: last?.seq,                    // helps simple clients that just read .seq
      ts: Date.now(),
      gen_ts: d0.gen_ts
    }
  };
}

/* ────────────────────────── SEND HELPERS ────────────────────────── */
async function safeSendDM(client, to, data) {
  try {
    // Size accounting for JSON vs Buffer
    let bytes = 0;
    if (Buffer.isBuffer(data)) {
      bytes = data.length;
    } else {
      bytes = jsonSizeBytes(data);
    }

    // Split only for JSON bulks (binary is sent as-is)
    if (!Buffer.isBuffer(data) && bytes > MAX_PAYLOAD_BYTES) {
      if (data?.event === 'llm.bulk' && Array.isArray(data.items) && data.items.length > 1) {
        const mid = Math.floor(data.items.length / 2);
        const aItems = data.items.slice(0, mid);
        const bItems = data.items.slice(mid);
        const a = { ...data, items: aItems, first_seq: aItems[0]?.seq, last_seq: aItems[aItems.length - 1]?.seq, count: aItems.length, seq: aItems[aItems.length - 1]?.seq };
        const b = { ...data, items: bItems, first_seq: bItems[0]?.seq, last_seq: bItems[bItems.length - 1]?.seq, count: bItems.length, seq: bItems[bItems.length - 1]?.seq };
        enqueue({ to, data: a });
        enqueue({ to, data: b });
        return true;
      }
    }

    // ⬇️ Actual send: Buffer → raw; Object → JSON
    if (Buffer.isBuffer(data)) {
      await client.send(to, data, SEND_OPTS);
    } else {
      await client.send(to, JSON.stringify(data), SEND_OPTS);
    }

    // Optional ack back to Python (kept for JSON; binary has no seq semantics)
    const firstSeq = (typeof data?.first_seq === 'number') ? data.first_seq : (typeof data?.seq === 'number' ? data.seq : null);
    const lastSeq  = (typeof data?.last_seq  === 'number') ? data.last_seq  : (typeof data?.seq === 'number' ? data.seq : null);
    sendToPy({
      type: 'dm.sent',
      id: data?.id,
      event: data?.event,
      first_seq: firstSeq,
      last_seq:  lastSeq,
      bridge_enq_ts: data?.bridge_enq_ts || data?.ts || null,
      bridge_send_ts: Date.now()
    });

    return true;
  } catch (e) {
    const msg = (e && e.message) || String(e || '');
    if (!Buffer.isBuffer(data) && data?.event === 'llm.bulk' && Array.isArray(data.items) && data.items.length > 1) {
      const mid = Math.floor(data.items.length / 2);
      const aItems = data.items.slice(0, mid);
      const bItems = data.items.slice(mid);
      const a = { ...data, items: aItems, first_seq: aItems[0]?.seq, last_seq: aItems[aItems.length - 1]?.seq, count: aItems.length, seq: aItems[aItems.length - 1]?.seq };
      const b = { ...data, items: bItems, first_seq: bItems[0]?.seq, last_seq: bItems[bItems.length - 1]?.seq, count: bItems.length, seq: bItems[bItems.length - 1]?.seq };
      enqueue({ to, data: a });
      enqueue({ to, data: b });
      return false;
    }
    logSendErr(`${to} → ${msg}`);
    if (msg.includes('WebSocket unexpectedly closed') || msg.includes('socket hang up')) {
      const delay = jitter(runtime.wsBackoffMs);
      runtime.wsBackoffMs = Math.min(Math.floor(runtime.wsBackoffMs * 1.7), runtime.wsBackoffMax);
      suspend(delay);
      sendToPy({ type: 'wsclosed', reason: msg, backoffMs: delay, ts: Date.now() });
      setTimeout(() => { if (READY) kickDrain(); }, delay + 100);
    }
    return false;
  }
}


async function safePub(client, topic, data) {
  try {
    await client.publish(TOPIC_NS + '.' + topic, JSON.stringify(data));
    return true;
  } catch (e) {
    const msg = (e && e.message) || String(e || '');
    logSendErr(`pub ${topic} → ${msg}`);
    if (msg.includes('WebSocket unexpectedly closed') || msg.includes('socket hang up')) {
      const delay = jitter(runtime.wsBackoffMs);
      runtime.wsBackoffMs = Math.min(Math.floor(runtime.wsBackoffMs * 1.7), runtime.wsBackoffMax);
      suspend(delay);
      sendToPy({ type: 'wsclosed', reason: msg, backoffMs: delay, ts: Date.now() });
      setTimeout(() => { if (READY) kickDrain(); }, delay + 100);
    }
    return false;
  }
}

/* ────────────────────────── DRAIN LOOP ────────────────────────── */
async function drain(client) {
  if (!READY || Date.now() < suspendUntil || queue.length === 0) return;

  const now = Date.now();
  const headTs = (queue[0] && queue[0].data && (queue[0].data.gen_ts || queue[0].data.ts)) || now;
  const age = Math.max(0, now - headTs);
  const backlog = queue.length;
  const severe = (age >= runtime.dynamicCoalesceLatMs) || (backlog >= runtime.coalesceBacklogTrigger);

  // Adaptive take size
  let take = runtime.drainBase;
  if (backlog > 256 || age > CATCHUP_AGE_MS) take = Math.min(runtime.drainMax, runtime.drainBase * 2);
  if (backlog > 512 || age > 2 * CATCHUP_AGE_MS) take = Math.min(runtime.drainMax, Math.floor(runtime.drainBase * 3));
  if (backlog > 1024 || age > 3 * CATCHUP_AGE_MS) take = runtime.drainMax;
  if (severe) take = runtime.drainMax; // go wide under pressure

  const batch = [];
  while (batch.length < take && queue.length > 0) {
    const merged = tryCoalesceHead(severe);
    if (merged) { batch.push(merged); continue; }
    batch.push(queue.shift());
  }

  // Parallelism: higher while catching up; lower in HARD/CRITICAL to reduce WS contention
  const baseWorkers = severe ? runtime.sendConc
                             : Math.min(runtime.sendConc, Math.max(1, Math.ceil(batch.length / 8)));
  const workers = (runtime.phase === 'HARD' || runtime.phase === 'CRITICAL')
    ? Math.max(2, Math.floor(baseWorkers * 0.6))
    : baseWorkers;

  let idx = 0;
  async function worker() {
    while (true) {
      const i = idx++; if (i >= batch.length) break;
      const it = batch[i];
      const ok = it.isPub ? await safePub(client, it.topic, it.data)
                          : await safeSendDM(client, it.to, it.data);
      if (!ok) queue.unshift(it); // retry after transient flap
    }
  }
  await Promise.all(new Array(workers).fill(0).map(() => worker()));
}

async function kickDrain() {
  if (draining) return;
  draining = true;
  try {
    while (queue.length > 0 && READY && Date.now() >= suspendUntil) {
      const before = queue.length;
      await drain(clientRef);
      const after = queue.length;

      // If head very old, don't sleep at all
      const head = queue[0];
      const headAge = head && head.data ? (Date.now() - (head.data.gen_ts || head.data.ts || Date.now())) : 0;
      const severe = headAge >= runtime.dynamicCoalesceLatMs;

      if (severe) { await new Promise(r => setImmediate(r)); continue; }

      // If we made no progress and still READY, yield briefly to avoid tight spin
      if (after >= before) {
        await new Promise(r => setTimeout(r, 2));
        continue;
      }

      const q = after;
      const wait = q > 1500 ? 0 : q > 300 ? 1 : 3;
      if (wait > 0) await new Promise(r => setTimeout(r, wait));
      else await new Promise(r => setImmediate(r));
    }
  } finally {
    draining = false;
  }
}

/* ────────────────────────── ADAPTIVE CONTROL ────────────────────────── */
const hyst = {
  heap: { soft: HEAP_SOFT_MB, hard: Math.max(HEAP_SOFT_MB + 120, HEAP_HARD_MB - 80), crit: HEAP_HARD_MB, fall: Math.max(HEAP_SOFT_MB - 60, 480) },
  age:  { soft: CATCHUP_AGE_MS * 2, hard: CATCHUP_AGE_MS * 4, crit: CATCHUP_AGE_MS * 6, fall: CATCHUP_AGE_MS },
  q:    { soft: 0.45, hard: 0.70, crit: 0.85, fall: 0.35 }
};

function evalPhase(mb, headAge, qLoad) {
  if (mb >= hyst.heap.crit || headAge >= hyst.age.crit || qLoad >= hyst.q.crit) return 'CRITICAL';
  if (mb >= hyst.heap.hard || headAge >= hyst.age.hard || qLoad >= hyst.q.hard) return 'HARD';
  if (mb >= hyst.heap.soft || headAge >= hyst.age.soft || qLoad >= hyst.q.soft) return 'SOFT';

  // hysteresis to prevent flapping
  const fallOk = (mb <= hyst.heap.fall) && (headAge <= hyst.age.fall) && (qLoad <= hyst.q.fall);
  return fallOk ? 'NORMAL' : runtime.phase;
}

function tune(phase) {
  const prev = { ...runtime };

  switch (phase) {
    case 'CRITICAL': {
      runtime.sendConc = clamp(Math.max(2, Math.floor(runtime.sendConc * 0.5))), 1, 64;
      runtime.drainBase = clamp(Math.floor(runtime.drainBase * 0.8), 64, DRAIN_MAX_INIT);
      runtime.drainMax  = clamp(Math.max(256, Math.floor(runtime.drainMax * 0.8)), 256, DRAIN_MAX_INIT);
      runtime.coalesceMaxAge = clamp(runtime.coalesceMaxAge + 800, 100, 12000);
      runtime.coalesceMaxBytes = clamp(Math.floor(runtime.coalesceMaxBytes * 0.9), 120000, MAX_PAYLOAD_BYTES - ENVELOPE_OVERHEAD);
      runtime.maxQueue = clamp(Math.max(1000, Math.floor(runtime.maxQueue * 0.9)), 1000, 20000);
      break;
    }
    case 'HARD': {
      runtime.sendConc = clamp(Math.max(3, Math.floor(runtime.sendConc * 0.75))), 1, 64;
      runtime.drainBase = clamp(Math.floor(runtime.drainBase * 0.9), 64, DRAIN_MAX_INIT);
      runtime.drainMax  = clamp(Math.floor(runtime.drainMax * 0.9), 256, DRAIN_MAX_INIT);
      runtime.coalesceMaxAge = clamp(runtime.coalesceMaxAge + 400, 100, 10000);
      runtime.coalesceMaxBytes = clamp(Math.floor(runtime.coalesceMaxBytes * 0.95), 120000, MAX_PAYLOAD_BYTES - ENVELOPE_OVERHEAD);
      break;
    }
    case 'SOFT': {
      runtime.sendConc = clamp(runtime.sendConc, 2, 64);
      runtime.drainBase = clamp(Math.max(DRAIN_BASE_INIT, runtime.drainBase), 64, DRAIN_MAX_INIT);
      runtime.drainMax  = clamp(Math.max(DRAIN_MAX_INIT - 128, runtime.drainMax), 256, DRAIN_MAX_INIT);
      runtime.coalesceMaxAge = clamp(runtime.coalesceMaxAge + 150, 80, 8000);
      break;
    }
    case 'NORMAL':
    default: {
      // gentle recovery
      runtime.sendConc = clamp(runtime.sendConc + 1, 2, 64);
      runtime.drainBase = clamp(runtime.drainBase + 16, 64, DRAIN_MAX_INIT);
      runtime.drainMax  = clamp(runtime.drainMax + 32, 256, DRAIN_MAX_INIT);
      runtime.coalesceMaxAge = clamp(Math.max(COALESCE_MAX_AGE_INIT, runtime.coalesceMaxAge - 200), 80, 8000);
      runtime.coalesceMaxBytes = clamp(runtime.coalesceMaxBytes + 20_000, 120000, MAX_PAYLOAD_BYTES - ENVELOPE_OVERHEAD);
      runtime.maxQueue = clamp(runtime.maxQueue + 100, 1000, 20000);
      // Reset WS backoff slowly when stable
      runtime.wsBackoffMs = clamp(Math.floor(runtime.wsBackoffMs * 0.9), 500, runtime.wsBackoffMax);
      break;
    }
  }

  // Report if knobs changed
  const changed = ['sendConc','drainBase','drainMax','coalesceMaxAge','coalesceMaxBytes','maxQueue']
    .some(k => prev[k] !== runtime[k]);
  if (changed || prev.phase !== phase) {
    sendToPy({ type: 'adaptive', phase, cfg: {
      sendConc: runtime.sendConc, drainBase: runtime.drainBase, drainMax: runtime.drainMax,
      coalesceMaxAge: runtime.coalesceMaxAge, coalesceMaxBytes: runtime.coalesceMaxBytes,
      maxQueue: runtime.maxQueue
    }, ts: Date.now() });
  }
}

setInterval(() => {
  // Metrics snapshot
  const mb = heapMB();
  const head = queue[0];
  const headAge = head && head.data ? (Date.now() - (head.data.gen_ts || head.data.ts || Date.now())) : 0;
  const qLoad = queue.length / Math.max(1, runtime.maxQueue);

  const ph = evalPhase(mb, headAge, qLoad);
  if (ph !== runtime.phase) {
    runtime.phase = ph;
    runtime.lastPhaseAt = Date.now();
  }
  tune(ph);

  // If queue exploded under CRITICAL, trim aggressively to keep bridge alive
  if (runtime.phase === 'CRITICAL' && queue.length > runtime.maxQueue) {
    const target = Math.floor(runtime.maxQueue * 0.75);
    const drop = Math.max(0, queue.length - target);
    if (drop > 0) {
      queue.splice(0, drop);
      sendToPy({ type: 'queue.trim', drop, q: queue.length, mb });
    }
  }
}, 1000);

/* ────────────────────────── BOOTSTRAP ────────────────────────── */
(async () => {
  try {
    if (!/^[0-9a-f]{64}$/.test(SEED_HEX)) {
      sendToPy({ type: 'crit.config', msg: 'Invalid NKN_SEED_HEX (need 64 hex chars)', mb: heapMB() });
      process.exit(1);
      return;
    }

    const client = new nkn.MultiClient({
      seed: SEED_HEX,
      identifier: TOPIC_NS,
      numSubClients: NUM_SUBCLIENTS,
      seedWsAddr: SEED_WS.length ? SEED_WS : undefined,
      wsConnHeartbeatTimeout: 120000,
      reconnectIntervalMin: 1000,
      reconnectIntervalMax: 10000,
      connectTimeout: 15000,
    });
    clientRef = client;

    client.on('connect', () => {
      READY = true;
      runtime.wsBackoffMs = 800; // reset backoff on successful connect
      sendToPy({ type: 'ready', address: client.addr, topicPrefix: TOPIC_NS, ts: Date.now() });
      log('ready at', client.addr);
      kickDrain();
    });

    client.on('error', (e) => {
      const msg = (e && e.message) || String(e || '');
      log('client error', msg);
      if (msg.includes('WebSocket unexpectedly closed') || msg.includes('VERIFY SIGNATURE ERROR')) {
        const delay = jitter(runtime.wsBackoffMs);
        runtime.wsBackoffMs = Math.min(Math.floor(runtime.wsBackoffMs * 1.7), runtime.wsBackoffMax);
        sendToPy({ type: 'wsclosed', reason: msg, backoffMs: delay, ts: Date.now() });
        suspend(delay);
        setTimeout(() => { if (READY) kickDrain(); }, delay + 100);
      }
    });

    client.on('connectFailed', (e) => {
      log('connect failed', (e && e.message) || e);
    });

const onMessage = (a, b) => {
  let src, payload;
  if (a && typeof a === 'object' && a.payload !== undefined) { src = a.src; payload = a.payload; }
  else { src = a; payload = b; }

  try {
    if (Buffer.isBuffer(payload)) {
      // Binary (e.g., VF2)
      sendToPy({ type: 'nkn-bin', src, b64: payload.toString('base64') });
      return;
    }
    const asStr = String(payload || '');
    try {
      const msg = JSON.parse(asStr);
      sendToPy({ type: 'nkn-dm', src, msg });
    } catch {
      // Not JSON and not Buffer: ignore
    }
  } catch {}
};

    client.on('message', onMessage);

    // ALWAYS enqueue from stdin; drain handles sending with concurrency
    const rl = readline.createInterface({ input: process.stdin });
    rl.on('line', (line) => {
      if (!line) return;
      let cmd;
      try { cmd = JSON.parse(line); } catch { return; }

    if (cmd && cmd.type === 'dm' && cmd.to && cmd.data) {
        if (typeof cmd.data === 'object' && cmd.data && !cmd.data.ts) cmd.data.ts = Date.now();
        enqueue({ to: cmd.to, data: cmd.data });
    } else if (cmd && cmd.type === 'dm_bin' && cmd.to && cmd.b64) {
        // New: raw binary send (e.g., VF2 video)
        try {
        const buf = Buffer.from(cmd.b64, 'base64');
        enqueue({ to: cmd.to, data: buf });
        } catch {}
    } else if (cmd && cmd.type === 'pub' && cmd.topic && cmd.data) {
        if (typeof cmd.data === 'object' && cmd.data && !cmd.data.ts) cmd.data.ts = Date.now();
        enqueue({ isPub: true, topic: cmd.topic, data: cmd.data });
    }

    });
    rl.on('close', () => { process.exit(0); });

    // Heap guard: soft trim, then hard exit (watchdog restarts)
    setInterval(() => {
      const mb = heapMB();
      if (mb >= HEAP_SOFT_MB) {
        try { if (global.gc) global.gc(); } catch {}
        if (queue.length > Math.floor(runtime.maxQueue * 0.6)) {
          const drop = queue.splice(0, Math.max(1, queue.length - Math.floor(runtime.maxQueue * 0.6)));
          sendToPy({ type: 'queue.trim', drop: drop.length, q: queue.length, mb });
        }
      }
      if (mb >= HEAP_HARD_MB) {
        sendToPy({ type: 'crit.heap', mb, q: queue.length });
        process.exitCode = 137;
        setTimeout(() => process.exit(137), 10);
      }
    }, 2000);

    // Bridge heartbeat to Python watchdog
    setInterval(() => {
      sendToPy({ type: 'hb', ts: Date.now(), ready: READY, q: queue.length, mb: heapMB(), phase: runtime.phase });
    }, 5000);

    // Drain watchdog: if queue persists and we're READY, nudge the pump
    setInterval(() => {
      if (queue.length && READY && Date.now() >= suspendUntil) kickDrain();
    }, 25);

    // Graceful shutdown
    const shutdown = (sig) => {
      try { sendToPy({ type: 'shutdown', sig, q: queue.length, mb: heapMB(), ts: Date.now() }); } catch {}
      try { rl.close(); } catch {}
      try { client && client.close && client.close(); } catch {}
      setTimeout(() => process.exit(0), 20);
    };
    process.on('SIGINT', () => shutdown('SIGINT'));
    process.on('SIGTERM', () => shutdown('SIGTERM'));
    process.on('warning', (w) => {
      sendToPy({ type: 'warn', msg: String(w && w.message || w), stack: String(w && w.stack || ''), ts: Date.now() });
    });

    // Fail fast on unexpected errors — INCLUDE mb/q/stack so Python won’t show mb=None
    process.on('uncaughtException', (e) => {
      sendToPy({
        type: 'crit.uncaught',
        msg: String(e && e.message || e),
        stack: String(e && e.stack || ''),
        mb: heapMB(),
        q: queue.length,
        ts: Date.now()
      });
      process.exit(1);
    });
    process.on('unhandledRejection', (e) => {
      sendToPy({
        type: 'crit.unhandled',
        msg: String((e && e.message) || e),
        stack: String((e && e.stack) || ''),
        mb: heapMB(),
        q: queue.length,
        ts: Date.now()
      });
      process.exit(1);
    });

  } catch (bootErr) {
    sendToPy({
      type: 'crit.boot',
      msg: String(bootErr && bootErr.message || bootErr),
      stack: String(bootErr && bootErr.stack || ''),
      mb: heapMB(),
      ts: Date.now()
    });
    process.exit(1);
  }
})();
"""

# ──────────────────────────────────────────────────────────────────────
# IV. Node NKN bridge (DM-first; hardened sends) + watchdog
# (Python side definitions; refresh + spawn)
# ──────────────────────────────────────────────────────────────────────
NODE_DIR = BASE_DIR / "bridge-node"
NODE_BIN = shutil.which("node")
NPM_BIN  = shutil.which("npm")
if not NODE_BIN or not NPM_BIN:
    sys.exit("‼️  Node.js and npm are required for the NKN bridge. Install Node 18+.")

BRIDGE_JS = NODE_DIR / "nkn_bridge.js"
PKG_JSON  = NODE_DIR / "package.json"

if not NODE_DIR.exists():
    NODE_DIR.mkdir(parents=True)
if not PKG_JSON.exists():
    print("→ Initializing bridge-node …")
    subprocess.check_call([NPM_BIN, "init", "-y"], cwd=NODE_DIR)
    subprocess.check_call([NPM_BIN, "install", "nkn-sdk@^1.3.6"], cwd=NODE_DIR)

# Refresh bridge source if needed
if not BRIDGE_JS.exists() or BRIDGE_JS.read_text() != BRIDGE_SRC:
    BRIDGE_JS.write_text(BRIDGE_SRC)

# ── Bridge env (tuned for backlog coalescing) ─────────────────────────
bridge_env = os.environ.copy()
bridge_env["NKN_SEED_HEX"]       = NKN_SEED_HEX
bridge_env["NKN_TOPIC_PREFIX"]   = TOPIC_PREFIX
bridge_env["NKN_NUM_SUBCLIENTS"] = str(NKN_NUM_SUBCLIENTS)

# Queue & memory
bridge_env["NKN_MAX_QUEUE"]     = os.environ.get("NKN_MAX_QUEUE", "4000")
bridge_env["NKN_HEAP_SOFT_MB"]  = os.environ.get("NKN_HEAP_SOFT_MB", "640")
bridge_env["NKN_HEAP_HARD_MB"]  = os.environ.get("NKN_HEAP_HARD_MB", "896")

# Drain behavior (moderate parallelism; avoid per-send thrash)
bridge_env["NKN_DRAIN_BASE"]       = os.environ.get("NKN_DRAIN_BASE", "192")
bridge_env["NKN_DRAIN_MAX_BATCH"]  = os.environ.get("NKN_DRAIN_MAX_BATCH", "2048")
bridge_env["NKN_CATCHUP_AGE_MS"]   = os.environ.get("NKN_CATCHUP_AGE_MS", "500")
bridge_env["NKN_SEND_CONC"]        = os.environ.get("NKN_SEND_CONC", "4")   # ↓ from 16

# Coalescing — IMPORTANT:
#  - Remove age as a limiter (set huge), so backlog can merge immediately.
#  - Enter “severe” (force merge) quickly so we bulk on backlog instead of dribbling.
bridge_env["NKN_COALESCE_HEAD"]       = os.environ.get("NKN_COALESCE_HEAD", "1")
bridge_env["NKN_COALESCE_MAX_COUNT"]  = os.environ.get("NKN_COALESCE_MAX_COUNT", "9999999")
bridge_env["NKN_COALESCE_MAX_BYTES"]  = os.environ.get("NKN_COALESCE_MAX_BYTES", "720000")   # ~700–720 KB
bridge_env["NKN_COALESCE_MAX_AGE_MS"] = os.environ.get("NKN_COALESCE_MAX_AGE_MS", "10000")   # effectively off
bridge_env["NKN_COALESCE_LAT_MS"]     = os.environ.get("NKN_COALESCE_LAT_MS", "80")          # severe much sooner

# Payload cap with JSON headroom; keep below NKN/WS 1MB
bridge_env["NKN_MAX_PAYLOAD_BYTES"] = os.environ.get("NKN_MAX_PAYLOAD_BYTES", "760000")

# Node options
node_opts = bridge_env.get("NODE_OPTIONS", "")
extra = "--unhandled-rejections=strict --heapsnapshot-signal=SIGUSR2 --max-old-space-size=1024"
bridge_env["NODE_OPTIONS"] = (node_opts + " " + extra).strip()

# Bridge process + watchdog state (unchanged)
bridge = None
state: Dict[str, Any] = {"nkn_address": None, "topic_prefix": TOPIC_PREFIX}
_last_hb = 0.0
_ready_at = 0.0
_bridge_starts = 0
_bridge_lock = threading.Lock()
_bridge_write_lock = threading.Lock()
_last_restart_ts = 0.0
_FORCE_RESTART = False
_CRIT_ERR_PATTERNS = (
    "FATAL ERROR: Ineffective mark-compacts",
    "JavaScript heap out of memory",
    "FatalProcessOutOfMemory",
    "node::Abort()",
    "v8::internal::V8::FatalProcessOutOfMemory",
)
_ws_flap_times: List[float] = []
_ws_flap_lock = threading.Lock()
WS_FLAP_WINDOW = 60.0
WS_FLAP_MAX = 6

def _spawn_bridge() -> Popen:
    global _last_hb, _ready_at, _bridge_starts
    _last_hb = time.time()
    _ready_at = 0.0
    _bridge_starts += 1
    proc = Popen(
        [str(shutil.which("node")), str(BRIDGE_JS)],
        cwd=NODE_DIR, env=bridge_env,
        stdin=PIPE, stdout=PIPE, stderr=PIPE,
        text=True, bufsize=1
    )
    setattr(proc, "start_time", time.time())
    try:
        print("→ bridge env:",
              f"queue={bridge_env['NKN_MAX_QUEUE']}, conc={bridge_env['NKN_SEND_CONC']}, "
              f"bulk_max={bridge_env['NKN_COALESCE_MAX_BYTES']}, "
              f"cap={bridge_env['NKN_MAX_PAYLOAD_BYTES']}, "
              f"coalesce_age={bridge_env['NKN_COALESCE_MAX_AGE_MS']}, "
              f"severe_lat={bridge_env['NKN_COALESCE_LAT_MS']}")
    except Exception:
        pass
    return proc

def _bridge_send(obj: dict):
    try:
        if bridge and bridge.stdin:
            line = json.dumps(obj) + "\n"
            with _bridge_write_lock:
                bridge.stdin.write(line)
                bridge.stdin.flush()
    except Exception:
        pass

def _dm(to: str, data: dict):
    _bridge_send({"type": "dm", "to": to, "data": data})

def _bridge_reader_stdout():
    global _last_hb, _ready_at
    while True:
        try:
            if not bridge or not bridge.stdout:
                time.sleep(0.2); continue
            line = bridge.stdout.readline()
            if line == '' and bridge.poll() is not None:
                time.sleep(0.2); continue
            line = (line or "").strip()
            if not line: continue
            try:
                msg = json.loads(line)
            except Exception:
                continue

            t = msg.get("type")
            if t == "ready":
                addr = msg.get("address")
                if state.get("nkn_address") == addr and _ready_at > 0:
                    continue
                state["nkn_address"]  = addr
                state["topic_prefix"] = msg.get("topicPrefix") or TOPIC_PREFIX
                _ready_at = time.time()
                print(f"→ NKN ready: {state['nkn_address']}  (topics prefix: {state['topic_prefix']})")
                # Extract <pubhex> and update web-mesh bridge identity
                try:
                    m = re.match(r"^[^.]+\.([0-9a-fA-F]{64})$", addr or "")
                    if m:
                        wm_bridge.update_my_pub(m.group(1).lower())
                except Exception:
                    pass

            elif t == "hb":
                _last_hb = time.time()
                try:
                    state["bridge_ready"] = bool(msg.get("ready"))
                    state["bridge_q"]     = int(msg.get("q") or 0)
                    state["bridge_mb"]    = int(msg.get("mb") or 0)
                    state["bridge_hb_ts"] = int(msg.get("ts") or _now_ms())
                except Exception:
                    pass

            elif t == "wsclosed":
                print("⚠️ bridge reported wsclosed — pausing sends until reconnect …")
                try:
                    now = time.time()
                    with _ws_flap_lock:
                        _ws_flap_times.append(now)
                        cutoff = now - WS_FLAP_WINDOW
                        while _ws_flap_times and _ws_flap_times[0] < cutoff:
                            _ws_flap_times.pop(0)
                except Exception:
                    pass

            elif t == "nkn-dm":
                src = msg.get("src") or ""
                body = msg.get("msg") or {}
                # Let the web-mesh shim consume browser control/audio/video JSON first
                if wm_bridge.handle(src, body):
                    continue
                _handle_dm(src, body)

            elif t == "nkn-bin":
                # Forward VF2 binary frames to the web-mesh shim
                src = msg.get("src") or ""
                b64 = msg.get("b64") or ""
                try:
                    raw = base64.b64decode(b64) if b64 else b""
                except Exception:
                    raw = b""
                wm_bridge.handle(src, raw)


            elif t == "dm.sent":
                sid = msg.get("id")
                fs  = msg.get("first_seq")
                ls  = msg.get("last_seq")
                st  = msg.get("bridge_send_ts")
                stream = _llm_streams.get(sid)
                if stream and isinstance(fs, int) and isinstance(ls, int) and isinstance(st, int):
                    stream.on_dm_sent(fs, ls, st)

            elif t in ("queue.drop", "queue.trim"):
                mb = msg.get("mb")
                if mb is not None:
                    print(f"⚠️ bridge backpressure: {t} drop={msg.get('drop')} q={msg.get('q')} mb={mb}")
                else:
                    print(f"⚠️ bridge backpressure: {t} drop={msg.get('drop')} q={msg.get('q')}")

            elif t in ("crit.heap", "crit.uncaught", "crit.unhandled"):
                print(f"‼️ bridge critical: {t} mb={msg.get('mb')} q={msg.get('q')}")
                globals()["_FORCE_RESTART"] = True
        except Exception:
            time.sleep(0.2)

def _bridge_reader_stderr():
    while True:
        try:
            if bridge and bridge.stderr:
                line = bridge.stderr.readline()
                if line:
                    sys.stderr.write(line)
                    low = line.lower()
                    if any(pat.lower() in low for pat in _CRIT_ERR_PATTERNS):
                        globals()["_FORCE_RESTART"] = True
                else:
                    time.sleep(0.1)
            else:
                time.sleep(0.2)
        except Exception:
            time.sleep(0.2)

def _restart_bridge_locked():
    global bridge, _last_restart_ts
    now = time.time()
    if (now - _last_restart_ts) < 2.0 and bridge:
        return
    _last_restart_ts = now
    try:
        if bridge:
            try:
                bridge.terminate()
                for _ in range(15):
                    if bridge.poll() is not None:
                        break
                    time.sleep(0.1)
                if bridge.poll() is None:
                    bridge.kill()
            except Exception:
                try: bridge.kill()
                except Exception: pass
    finally:
        bridge = _spawn_bridge()

def _watchdog_loop():
    global bridge, _last_hb, _ready_at
    while True:
        try:
            with _bridge_lock:
                need_restart = False
                now = time.time()

                if not bridge or bridge.poll() is not None:
                    need_restart = True
                elif getattr(bridge, "start_time", 0) and _ready_at == 0.0:
                    if now - getattr(bridge, "start_time", 0) > READY_GRACE_SECS:
                        need_restart = True
                elif _ready_at > 0.0 and (now - _last_hb) > HB_STALL_SECS:
                    need_restart = True
                else:
                    try:
                        with _ws_flap_lock:
                            flaps = len([t for t in _ws_flap_times if now - t <= WS_FLAP_WINDOW])
                        if flaps >= WS_FLAP_MAX:
                            print(f"↻ restarting NKN bridge (ws flap storm: {flaps}/{WS_FLAP_WINDOW}s) …")
                            need_restart = True
                    except Exception:
                        pass

                if globals().get("_FORCE_RESTART"):
                    print("↻ restarting NKN bridge (critical stderr pattern) …")
                    globals()["_FORCE_RESTART"] = False
                    need_restart = True

                if need_restart:
                    with _ws_flap_lock:
                        _ws_flap_times.clear()
                    _restart_bridge_locked()
            time.sleep(1.0)
        except Exception:
            time.sleep(1.0)

with _bridge_lock:
    bridge = _spawn_bridge()
threading.Thread(target=_bridge_reader_stdout, daemon=True).start()
threading.Thread(target=_bridge_reader_stderr, daemon=True).start()
threading.Thread(target=_watchdog_loop, daemon=True).start()



# ──────────────────────────────────────────────────────────────────────
# V. JSON helpers & Ollama adapters
# ──────────────────────────────────────────────────────────────────────

# ── Blob (multi-part) ingest ──────────────────────────────────────────
BLOB_DIR = BASE_DIR / "blobs"
BLOB_DIR.mkdir(parents=True, exist_ok=True)

BLOB_TTL_SECS = 60 * 60      # keep finished blobs 1h
BLOB_STALL_SECS = 15 * 60    # kill half-finished uploads after 15m
_BLOBS_LOCK = threading.RLock()
# key: (src_addr, blob_id) -> dict(meta)
_BLOBS: Dict[tuple, dict] = {}

def _blob_key(src: str, blob_id: str): return (src, blob_id)
def _blob_path(blob_id: str) -> Path: return BLOB_DIR / f"{blob_id}.bin"
def _blob_tmp_path(blob_id: str) -> Path: return BLOB_DIR / f"{blob_id}.tmp"
def _blob_touch(meta: dict): meta["updated_at"] = time.time()

def _blob_gc_loop():
    while True:
        time.sleep(30)
        now = time.time()
        with _BLOBS_LOCK:
            dead = []
            for k, m in list(_BLOBS.items()):
                created = m.get("created_at", now)
                updated = m.get("updated_at", created)
                done = bool(m.get("done"))
                if (not done and (now - updated) > BLOB_STALL_SECS) or \
                   (done and (now - updated) > BLOB_TTL_SECS):
                    try:
                        _blob_tmp_path(m["id"]).unlink(missing_ok=True)
                        _blob_path(m["id"]).unlink(missing_ok=True)
                    except Exception:
                        pass
                    dead.append(k)
            for k in dead:
                _BLOBS.pop(k, None)
threading.Thread(target=_blob_gc_loop, daemon=True).start()

def _dur_to_seconds(v) -> float:
    try:
        x = float(v)
    except Exception:
        return 0.0
    if x > 3_000_000:   # >3ms → probably ns
        return x / 1_000_000_000.0
    if x > 3_000:       # >3s if ms, or 3k seconds; assume ms
        return x / 1_000.0
    return x

def _now_ms() -> int: return int(time.time() * 1000)

def _stamp() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")

def _log(evt: str, msg: str):
    print(f"[{_stamp()}] {evt}  {msg}")

def _to_jsonable(x):
    try:
        json.dumps(x)
        return x
    except TypeError:
        pass
    if hasattr(x, "model_dump") and callable(getattr(x, "model_dump")):
        return _to_jsonable(x.model_dump())
    if hasattr(x, "dict") and callable(getattr(x, "dict")):
        return _to_jsonable(x.dict())
    if hasattr(x, "__dict__"):
        d = {k: v for k, v in x.__dict__.items() if not k.startswith("_")}
        return _to_jsonable(d)
    if isinstance(x, (list, tuple)):
        return [_to_jsonable(i) for i in x]
    if isinstance(x, dict):
        return {k: _to_jsonable(v) for k, v in x.items()}
    return repr(x)

def _normalize_ollama_list(resp) -> dict:
    r = _to_jsonable(resp)
    if isinstance(r, dict) and "models" in r:
        return {"models": [_to_jsonable(m) for m in r.get("models", [])]}
    if hasattr(resp, "models"):
        return {"models": [_to_jsonable(m) for m in getattr(resp, "models")]}
    if isinstance(r, list):
        return {"models": [_to_jsonable(m) for m in r]}
    return {"models": []}

def _ollama_list() -> dict:
    oc = OllamaClient(host=OLLAMA_HOST)
    return _normalize_ollama_list(oc.list())

def _print_models_on_start():
    print(f"→ Probing Ollama at {OLLAMA_HOST} …")
    try:
        data = _ollama_list()
        names = []
        for m in data.get("models", []):
            if isinstance(m, dict):
                name = m.get("model") or m.get("name") or m.get("digest") or ""
            else:
                name = getattr(m, "model", None) or getattr(m, "name", None) or str(m)
            if name: names.append(name)
        if names:
            print(f"   Models ({len(names)}): " + ", ".join(names))
        else:
            print("   No models found. Pull one with:  ollama pull <model>")
    except Exception as e:
        print(f"‼️  Ollama probe failed: {e}")

# Monotonic per-peer cooldown + tiny cache to avoid spam during reconnects
_last_models_sent: Dict[str, float] = {}  # addr -> monotonic seconds
_models_cache: Dict[str, Any] = {"t": 0.0, "data": None}

def _ollama_list_cached(ttl: float = 5.0) -> dict:
    now = time.monotonic()
    cached = _models_cache.get("data")
    if cached is not None and (now - _models_cache.get("t", 0.0)) < ttl:
        return cached
    data = _ollama_list()
    _models_cache["t"] = now
    _models_cache["data"] = data
    return data

def _send_models_list(to: str, req_id: Optional[str] = None):
    """
    Idempotent, id-tagged models push.
    Always replies to each request (no digest suppression or cooldown),
    but still uses the cached Ollama list when available. Emits both
    `llm.models` and `llm.result` for compatibility, and also `ctrl.models`.
    """
    g = globals()
    if "_models_send_lock" not in g:
        g["_models_send_lock"] = threading.Lock()

    with _models_send_lock:
        getter = g.get("_ollama_list_cached") or g.get("_ollama_list")
        if not getter:
            def getter():  # type: ignore
                return {"models": []}
        try:
            data = getter()
        except Exception as e:
            _dm(to, {
                "event": "llm.error",
                "id": (req_id or "models"),
                "message": f"models list failed: {e}",
                "kind": "models",
                "ts": _now_ms(),
            })
            return

        rid = req_id or f"models:{_now_ms()}"
        ts = _now_ms()
        _dm(to, {"event": "llm.models", "id": rid, "data": data, "ts": ts})
        _dm(to, {"event": "llm.result", "id": rid, "data": data, "ts": _now_ms()})
        _dm(to, {"event": "ctrl.models", "id": rid, "data": data, "ts": _now_ms()})
        _log("models.sent", f"→ {to} id={rid} count={len((data or {}).get('models', []))}")

import base64 as _b64

# Hardened _to_jsonable (overload safe for bytes/datetimes/sets)
def _to_jsonable2(x):
    if isinstance(x, (str, int, float, bool)) or x is None:
        return x
    if isinstance(x, datetime):
        return x.isoformat()
    if isinstance(x, (bytes, bytearray, memoryview)):
        try: return _b64.b64encode(bytes(x)).decode("ascii")
        except Exception: return str(x)
    if isinstance(x, (set, frozenset)):
        return [_to_jsonable2(i) for i in sorted(list(x), key=lambda t: str(t))]
    if isinstance(x, (list, tuple)):
        return [_to_jsonable2(i) for i in x]
    if isinstance(x, dict):
        return {k: _to_jsonable2(v) for k, v in x.items()}
    if hasattr(x, "model_dump") and callable(getattr(x, "model_dump")):
        return _to_jsonable2(x.model_dump())
    if hasattr(x, "dict") and callable(getattr(x, "dict")):
        return _to_jsonable2(x.dict())
    if hasattr(x, "__dict__"):
        return _to_jsonable2({k: v for k, v in x.__dict__.items() if not k.startswith("_")})
    return str(x)

# strip LICENSE directive inside an Ollama Modelfile, but keep everything else
_LICENSE_TRIPLE_DQ = re.compile(r'(?is)^[ \t]*LICENSE[ \t]+"""[\s\S]*?"""[ \t]*\n?', re.MULTILINE)
_LICENSE_TRIPLE_SQ = re.compile(r"(?is)^[ \t]*LICENSE[ \t]+'''[\s\S]*?'''[ \t]*\n?", re.MULTILINE)
_LICENSE_SINGLE_DQ = re.compile(r'(?im)^[ \t]*LICENSE[ \t]+"[^"\n]*"[ \t]*\n?', re.MULTILINE)
_LICENSE_SINGLE_SQ = re.compile(r"(?im)^[ \t]*LICENSE[ \t]+'[^'\n]*'[ \t]*\n?", re.MULTILINE)
_LICENSE_ASSIGN     = re.compile(r'(?is)^[ \t]*license[ \t]*=[ \t]*(?:"""[\s\S]*?"""|\'\'\'[\s\S]*?\'\'\'|"[^"\n]*"|\'[^\n\']*\')[ \t]*\n?', re.MULTILINE)

def _strip_license_from_modelfile(s: str) -> str:
    if not isinstance(s, str): return s
    s = _LICENSE_TRIPLE_DQ.sub("", s)
    s = _LICENSE_TRIPLE_SQ.sub("", s)
    s = _LICENSE_SINGLE_DQ.sub("", s)
    s = _LICENSE_SINGLE_SQ.sub("", s)
    s = _LICENSE_ASSIGN.sub("", s)
    return s

def _slim_show_payload_keep_modelfile_no_license(raw):
    d = _to_jsonable2(raw)
    if not isinstance(d, dict):
        return d
    for k in ("license", "License", "LICENSE", "license_url", "license_text"):
        d.pop(k, None)
    det = d.get("details")
    if isinstance(det, dict):
        for k in ("license", "License", "LICENSE", "license_url", "license_text"):
            det.pop(k, None)
    mf = d.get("modelfile")
    if isinstance(mf, str):
        d["modelfile"] = _strip_license_from_modelfile(mf)
    return d

# ──────────────────────────────────────────────────────────────────────
# VI. Session store
# ──────────────────────────────────────────────────────────────────────
class Session:
    __slots__ = ("sid","src","model","system","default_options","messages","last_used")
    def __init__(self, sid:str, src:str, model:str=None, system:str=None, default_options:dict=None):
        self.sid = sid
        self.src = src
        self.model = model
        self.system = system or ""
        self.default_options = default_options or {}
        self.messages: List[Dict[str,Any]] = []  # [{role, content, ts}]
        self.last_used = time.time()
    def touch(self): self.last_used = time.time()

SESSIONS: Dict[tuple, Session] = {}  # (src_addr, sid) -> Session
SESSIONS_HARD_CAP = int(os.environ.get("SESSIONS_HARD_CAP", "500"))

def _evict_oldest_sessions_if_needed():
    if len(SESSIONS) <= SESSIONS_HARD_CAP: return
    k_sorted = sorted(SESSIONS.items(), key=lambda kv: kv[1].last_used)
    to_evict = max(1, len(SESSIONS) - int(SESSIONS_HARD_CAP * 0.9))
    for k, _ in k_sorted[:to_evict]:
        SESSIONS.pop(k, None)

def _sess_key(src_addr: str, sid: str): return (src_addr, sid or "")
_VALID_ROLES = {"system", "user", "assistant", "tool"}

def _sanitize_msg(m: dict) -> Dict[str, Any]:
    role = str(m.get("role", "")).strip().lower()
    if role not in _VALID_ROLES: role = "user"
    content = m.get("content", "")
    if not isinstance(content, str): content = "" if content is None else str(content)
    out: Dict[str, Any] = {"role": role, "content": content}
    if "name" in m: out["name"] = str(m["name"])
    if "tool_call_id" in m: out["tool_call_id"] = str(m["tool_call_id"])
    if "tool_call_id".replace("_", "") in m: out["tool_call_id"] = str(m["toolCallId"])
    if isinstance(m.get("tool_calls"), list): out["tool_calls"] = m["tool_calls"]
    return out

def _sanitize_history(history) -> List[Dict[str, Any]]:
    out: List[Dict[str, Any]] = []
    if not isinstance(history, (list, tuple)): return out
    for m in history:
        if isinstance(m, dict) and ("role" in m or "content" in m or "tool_calls" in m):
            out.append(_sanitize_msg(m))
    return out

def _open_session(src_addr:str, sid:str, model:str=None, system:str=None, default_options:dict=None,
                  history: Optional[List[Dict[str,str]]]=None, replace: bool=False) -> Session:
    if not isinstance(sid, str) or not sid:
        raise ValueError("invalid sid")
    with SESSION_LOCK:
        _evict_oldest_sessions_if_needed()
        key = _sess_key(src_addr, sid)
        s = SESSIONS.get(key)
        if s is None:
            s = Session(sid, src_addr, model=model, system=system, default_options=(default_options or {}))
            SESSIONS[key] = s
        else:
            if model: s.model = model
            if system is not None: s.system = system
            if default_options: s.default_options.update(default_options)

        if history is not None:
            hist = _sanitize_history(history)
            if (system is None) and not s.system:
                for m in hist:
                    if m["role"] == "system":
                        s.system = m["content"]; break
            turns = [{"role": m["role"], "content": m["content"], "ts": _now_ms()}
                     for m in hist if m["role"] in ("user","assistant")]
            if replace: s.messages = turns
            else: s.messages.extend(turns)
            _prune_session(s)
        s.touch()
        return s

def _get_session(src_addr:str, sid:str) -> Optional[Session]:
    with SESSION_LOCK:
        s = SESSIONS.get(_sess_key(src_addr, sid))
        if s: s.touch()
        return s

def _reset_session(src_addr:str, sid:str):
    with SESSION_LOCK:
        s = SESSIONS.get(_sess_key(src_addr, sid))
        if s:
            s.messages.clear()
            s.touch()

def _append_user(src_addr:str, sid:str, content:str):
    s = _get_session(src_addr, sid)
    if not s: raise KeyError("session not found")
    s.messages.append({"role":"user","content":str(content), "ts":_now_ms()})
    _prune_session(s)

def _start_assistant(src_addr:str, sid:str):
    s = _get_session(src_addr, sid)
    if not s: raise KeyError("session not found")
    s.messages.append({"role":"assistant","content":"", "ts":_now_ms()})
    _prune_session(s)

def _append_assistant_delta(src_addr:str, sid:str, delta:str):
    s = _get_session(src_addr, sid)
    if not s or not s.messages: return
    if s.messages[-1]["role"] != "assistant":
        _start_assistant(src_addr, sid)
    s.messages[-1]["content"] += str(delta)
    s.messages[-1]["ts"] = _now_ms()

def _finish_assistant(src_addr:str, sid:str):
    s = _get_session(src_addr, sid)
    if not s: return
    s.touch()

def _prune_session(s: Session):
    max_msgs = max(2*SESSION_MAX_TURNS, 2)
    if len(s.messages) > max_msgs:
        s.messages = s.messages[-max_msgs:]

def _build_chat_messages(s: Session, new_user:str=None, override_messages:Optional[List[Dict[str,str]]]=None):
    if override_messages is not None:
        return override_messages
    msgs: List[Dict[str,str]] = []
    if s.system:
        msgs.append({"role":"system","content":s.system})
    msgs.extend({"role":m["role"], "content":m["content"]} for m in s.messages)
    if new_user is not None:
        msgs.append({"role":"user","content":new_user})
    return msgs

def _merge_options(s: Session, req_options: Optional[dict]) -> dict:
    out = {}
    out.update(s.default_options or {})
    if isinstance(req_options, dict):
        out.update(req_options)
    return out

def _sessions_gc_loop():
    while True:
        time.sleep(60)
        cutoff = time.time() - SESSION_TTL_SECS
        with SESSION_LOCK:
            dead = [k for k,v in SESSIONS.items() if v.last_used < cutoff]
            for k in dead:
                SESSIONS.pop(k, None)

threading.Thread(target=_sessions_gc_loop, daemon=True).start()


# ──────────────────────────────────────────────────────────────────────
# VIII. LLM streaming with session integration
# ──────────────────────────────────────────────────────────────────────
def _extract_delta_from_part(api: str, part: Any) -> str:
    try:
        if api == "chat":
            msg = part.get("message") if isinstance(part, dict) else None
            if msg and isinstance(msg, dict):
                c = msg.get("content")
                if isinstance(c, str): return c
        resp = part.get("response") if isinstance(part, dict) else None
        if isinstance(resp, str): return resp
    except Exception:
        pass
    return ""

def _extract_thinking_from_part(api: str, part: Any) -> str:
    """Extract model 'thinking' (aka 'reasoning') delta from a streamed part."""
    try:
        if isinstance(part, dict):
            # Primary: chat-style payloads
            if api == "chat":
                msg = part.get("message") or {}
                t = msg.get("thinking") or msg.get("reasoning")
                if isinstance(t, str):
                    return t
            # Fallbacks: some providers surface it at top-level
            t2 = part.get("thinking") or part.get("reasoning")
            if isinstance(t2, str):
                return t2
    except Exception:
        pass
    return ""

def _extract_both_deltas(api: str, part: Any) -> tuple[str, str]:
    # (thinking_delta, content_delta)
    return _extract_thinking_from_part(api, part), _extract_delta_from_part(api, part)

def _extract_full_text(api: str, data: Any) -> str:
    try:
        if api == "chat":
            if isinstance(data, dict):
                m = data.get("message")
                if isinstance(m, dict) and isinstance(m.get("content"), str):
                    return m["content"]
        if isinstance(data, dict) and isinstance(data.get("response"), str):
            return data["response"]
    except Exception:
        pass
    try:
        return json.dumps(_to_jsonable2(data))
    except Exception:
        return str(data)


# ──────────────────────────────────────────────────────────────────────
# XI.c. Remote AV viewer (OpenCV windows + sounddevice playback)
#      - Intercepts media.* events before the original _handle_dm
#      - Shows one cv2 window per peer with the latest frame
#      - Mixes all incoming audio and plays to default output
# Env toggles:
#   DISABLE_REMOTE_VIDEO=1  → disable video display
#   DISABLE_REMOTE_AUDIO=1  → disable audio playback
#   REMOTE_AUDIO_SR=48000   → output sample rate (default 48k)
#   REMOTE_AUDIO_CH=1       → output channels (1 or 2; default 1)
# ──────────────────────────────────────────────────────────────────────
import threading as _rt
import queue as _rq
import time as _rt_time

try:
    import numpy as _np
except Exception:
    _np = None

try:
    import sounddevice as _sd
except Exception:
    _sd = None

# cv2 was already attempted/imported above in your script
# but guard it here too
try:
    import cv2 as _cv2
except Exception:
    _cv2 = None


class RemoteAV:
    def __init__(self):
        self.video_enabled = (_cv2 is not None and
                              str(os.environ.get("DISABLE_REMOTE_VIDEO", "0")).lower() not in ("1", "true", "yes", "on"))
        self.audio_enabled = (_sd is not None and _np is not None and
                              str(os.environ.get("DISABLE_REMOTE_AUDIO", "0")).lower() not in ("1", "true", "yes", "on"))

        # Video state
        self._frames = {}          # addr -> np.ndarray (BGR)
        self._frames_lock = _rt.RLock()
        self._ui_running = False
        self._ui_thread = None

        # Audio state (simple mixer)
        self.out_sr = int(os.environ.get("REMOTE_AUDIO_SR", "48000"))
        self.out_ch = int(os.environ.get("REMOTE_AUDIO_CH", "1"))
        self._audio_q = _rq.Queue(maxsize=128)   # holds float32 blocks (N, out_ch)
        self._audio_left = None                  # leftover between callbacks
        self._audio_stream = None

    # ── Public hooks (call from DM) ──────────────────────────────────

    # Convenience: directly display a JPEG (or raw bytes already JPEG)
    def show_frame_bytes(self, addr: str, jpg_bytes: bytes):
        if not self.video_enabled or _cv2 is None or jpg_bytes is None:
            return
        try:
            buf = _np.frombuffer(jpg_bytes, dtype=_np.uint8)
            img = _cv2.imdecode(buf, _cv2.IMREAD_COLOR)
            if img is None:
                return
            with self._frames_lock:
                self._frames[addr] = img
        except Exception:
            pass

    # Convenience: enqueue raw PCM16 block (sr, ch) to output mixer
    def push_pcm16(self, sr: int, ch: int, raw_pcm16: bytes):
        if not self.audio_enabled or _sd is None or _np is None or not raw_pcm16:
            return
        try:
            arr = _np.frombuffer(raw_pcm16, dtype=_np.int16)
            if ch <= 0:
                ch = 1
            try:
                arr = arr.reshape((-1, ch))
            except Exception:
                return
            if sr != self.out_sr:
                arr = self._resample_int16(arr, sr, self.out_sr)
            # Channel convert
            if ch != self.out_ch:
                if ch == 1 and self.out_ch == 2:
                    arr = _np.repeat(arr, 2, axis=1)
                elif ch == 2 and self.out_ch == 1:
                    arr = arr.mean(axis=1, keepdims=True).astype(_np.int16)
                else:
                    arr = arr[:, :self.out_ch] if ch > self.out_ch else _np.pad(
                        arr, ((0, 0), (0, self.out_ch - ch)), mode="edge"
                    )
            f = (arr.astype(_np.float32) / 32768.0)
            try:
                self._audio_q.put_nowait(f)
            except _rq.Full:
                try: self._audio_q.get_nowait()
                except Exception: pass
                try: self._audio_q.put_nowait(f)
                except Exception: pass
        except Exception:
            pass

    def on_video_frame(self, addr: str, body: dict, ev_name: str):
        if not self.video_enabled or _cv2 is None:
            return
        img = self._decode_video_frame(body)
        if img is None:
            return
        with self._frames_lock:
            self._frames[addr] = img

    def on_audio_chunk(self, addr: str, body: dict, ev_name: str):
        if not self.audio_enabled or _sd is None or _np is None:
            return
        # Accept 'pcm16' | 'data' | 'b64' as base64 payload of int16 PCM
        b64 = None
        for k in ("pcm16", "data", "b64"):
            v = body.get(k)
            if isinstance(v, str) and v:
                b64 = v
                break
        if not b64:
            return
        raw = _decode_b64_to_bytes(b64)
        if not raw:
            return

        src_sr = int(body.get("sampleRate") or body.get("sample_rate") or 48000)
        ch = int(body.get("channels") or body.get("ch") or 1)
        if ch <= 0:
            ch = 1

        arr = _np.frombuffer(raw, dtype=_np.int16)
        try:
            arr = arr.reshape((-1, ch))
        except Exception:
            # Bad shape? Bail.
            return

        # Resample if needed (very simple linear resampler)
        if src_sr != self.out_sr:
            arr = self._resample_int16(arr, src_sr, self.out_sr)

        # Channel convert to output
        if ch != self.out_ch:
            if ch == 1 and self.out_ch == 2:
                arr = _np.repeat(arr, 2, axis=1)
            elif ch == 2 and self.out_ch == 1:
                arr = arr.mean(axis=1, keepdims=True).astype(_np.int16)
            else:
                arr = arr[:, :self.out_ch] if ch > self.out_ch else _np.pad(arr, ((0, 0), (0, self.out_ch - ch)), mode="edge")

        # Convert to float32 [-1, 1] and enqueue
        f = (arr.astype(_np.float32) / 32768.0)
        try:
            self._audio_q.put_nowait(f)
        except _rq.Full:
            # Drop oldest to keep latency bounded
            try:
                self._audio_q.get_nowait()
            except Exception:
                pass
            try:
                self._audio_q.put_nowait(f)
            except Exception:
                pass

    # ── Lifecycle ────────────────────────────────────────────────────
    def start(self):
        if self.video_enabled and not self._ui_running:
            self._ui_running = True
            self._ui_thread = _rt.Thread(target=self._ui_loop, daemon=True)
            self._ui_thread.start()

        if self.audio_enabled and self._audio_stream is None:
            try:
                self._audio_stream = _sd.OutputStream(
                    samplerate=self.out_sr, channels=self.out_ch,
                    dtype="float32", blocksize=0, callback=self._sd_cb
                )
                self._audio_stream.start()
            except Exception as e:
                _log("audio.out.err", f"{e}")
                self.audio_enabled = False

    def shutdown(self):
        # Stop UI
        self._ui_running = False
        try:
            if self._ui_thread:
                self._ui_thread.join(timeout=1.0)
        except Exception:
            pass
        if _cv2 is not None:
            try:
                _cv2.destroyAllWindows()
            except Exception:
                pass

        # Stop audio
        if self._audio_stream is not None:
            try:
                self._audio_stream.stop()
            except Exception:
                pass
            try:
                self._audio_stream.close()
            except Exception:
                pass
            self._audio_stream = None

    # ── Internals: video ─────────────────────────────────────────────
    def _decode_video_frame(self, body: dict):
        # Try JPEG-like payloads first
        if _np is None or _cv2 is None:
            return None
        b64 = None
        for k in ("jpeg", "jpg", "data", "b64"):
            v = body.get(k)
            if isinstance(v, str) and v:
                b64 = v
                break
        if b64:
            data = _decode_b64_to_bytes(b64)
            if not data:
                return None
            buf = _np.frombuffer(data, dtype=_np.uint8)
            img = _cv2.imdecode(buf, _cv2.IMREAD_COLOR)
            return img

        # Raw RGB(A)
        fmt = str(body.get("format") or "").lower()
        w = int(body.get("width") or 0)
        h = int(body.get("height") or 0)
        raw = body.get("raw") or body.get("data")
        if fmt in ("rgb", "rgba") and w > 0 and h > 0 and isinstance(raw, str):
            data = _decode_b64_to_bytes(raw)
            if not data:
                return None
            arr = _np.frombuffer(data, dtype=_np.uint8)
            if fmt == "rgb" and arr.size >= w * h * 3:
                img = arr[: w * h * 3].reshape((h, w, 3))
                return _cv2.cvtColor(img, _cv2.COLOR_RGB2BGR)
            if fmt == "rgba" and arr.size >= w * h * 4:
                img = arr[: w * h * 4].reshape((h, w, 4))
                return _cv2.cvtColor(img, _cv2.COLOR_RGBA2BGR)
        return None

    def _ui_loop(self):
        # One window per peer (last frames)
        while self._ui_running:
            try:
                with self._frames_lock:
                    items = list(self._frames.items())

                for addr, img in items:
                    label = addr
                    try:
                        if re.fullmatch(r"[0-9a-f]{64}", addr):
                            label = f"peer:{addr[:8]}…{addr[-6:]}"
                    except Exception:
                        pass
                    name = f"Remote Video — {label}"

                    try:
                        _cv2.imshow(name, img)
                    except Exception:
                        pass

                # small pump for GUI
                if _cv2 is not None:
                    _cv2.waitKey(1)
            except Exception:
                pass
            _rt_time.sleep(0.01)

        # Cleanup on exit
        try:
            if _cv2 is not None:
                _cv2.destroyAllWindows()
        except Exception:
            pass

    # ── Internals: audio ─────────────────────────────────────────────
    def _sd_cb(self, outdata, frames, time_info, status):
        try:
            if status:
                # Don’t spam; status may include underflows/overflows
                pass
            if self._audio_left is None or len(self._audio_left) == 0:
                blk = None
                try:
                    blk = self._audio_q.get_nowait()
                except _rq.Empty:
                    blk = None

                if blk is None:
                    outdata[:] = 0
                    return
                self._audio_left = blk

            # Fill from leftover + queue
            ptr = 0
            outdata[:] = 0.0
            while ptr < frames:
                if self._audio_left is None or len(self._audio_left) == 0:
                    try:
                        self._audio_left = self._audio_q.get_nowait()
                    except _rq.Empty:
                        break
                take = min(frames - ptr, len(self._audio_left))
                outdata[ptr:ptr + take, :self.out_ch] += self._audio_left[:take]
                self._audio_left = self._audio_left[take:]
                ptr += take

            if ptr < frames:
                outdata[ptr:frames, :] = 0.0
        except Exception:
            outdata[:] = 0.0

    def _resample_int16(self, x: "_np.ndarray", src_sr: int, dst_sr: int) -> "_np.ndarray":
        # x: (N, ch) int16 → int16
        if src_sr == dst_sr or _np is None:
            return x
        n, ch = x.shape
        # Time axes in samples
        t_src = _np.arange(n, dtype=_np.float32)
        new_n = max(1, int(round(n * float(dst_sr) / float(src_sr))))
        t_dst = _np.linspace(0, n - 1, new_n, dtype=_np.float32)
        y = _np.empty((new_n, ch), dtype=_np.int16)
        for c in range(ch):
            y[:, c] = _np.interp(t_dst, t_src, x[:, c]).astype(_np.int16)
        return y


# Instantiate + start; ensure shutdown on exit
remote_av = RemoteAV()
remote_av.start()
atexit.register(lambda: remote_av.shutdown())

# ──────────────────────────────────────────────────────────────────────
# XI.d. WebMesh (prefix.<64hex>) bridge for Browser UI
# - Accepts VF2 binary video frames and JSON audio/control
# - Sends JSON or raw binary via the Node bridge (dm / dm_bin)
# ──────────────────────────────────────────────────────────────────────
import struct as _struct

def _wm_sanitize_ident(s: str) -> str:
    s = (s or '').lower()
    s = ''.join(c for c in s if c.isalnum() or c in '_-')
    return (s or 'peer')[:24]

WM_IDENT = _wm_sanitize_ident(os.environ.get('WM_IDENT', 'peer'))

def _wm_split_addr(s: str):
    try:
        dot = s.rfind('.')
        ident = s[:dot]; pub = s[dot+1:].lower()
        if dot > 0 and len(pub) == 64 and all(c in '0123456789abcdef' for c in pub):
            return ident, pub
    except: pass
    return None, None

def _wm_make_addr(pub_hex: str) -> str:
    return f"{WM_IDENT}.{(pub_hex or '').lower()}"

class _VF2:
    MAGIC = b'VF2'; VER = 1; FMT_JPEG=1; FMT_WEBP=2
    @staticmethod
    def parse(u8: bytes):
        if not isinstance(u8, (bytes, bytearray)) or len(u8) < 18: return None
        if u8[0:3] != _VF2.MAGIC or u8[3] != _VF2.VER: return None
        fmt = u8[4]
        w = _struct.unpack('>H', u8[6:8])[0]
        h = _struct.unpack('>H', u8[8:10])[0]
        ts = _struct.unpack('>I', u8[10:14])[0]
        seq = _struct.unpack('>I', u8[14:18])[0]
        return {"fmt":fmt,"w":w,"h":h,"ts":ts,"seq":seq,"payload":bytes(u8[18:])}

def _mulaw_to_pcm16(u8: bytes) -> bytes:
    try:
        u = _np.frombuffer(u8, dtype=_np.uint8)
        u = _np.bitwise_not(u)
        sign = (u & 0x80) != 0
        exp = (u >> 4) & 7
        mant = u & 0x0F
        s = ((mant.astype(_np.int32) << 3) + 0x84) << exp
        s[sign] = -s[sign]
        return _np.clip(s, -32768, 32767).astype(_np.int16).tobytes()
    except Exception:
        out = bytearray()
        for b in u8:
            u = (~b) & 0xFF; sign = u & 0x80; exp = (u >> 4) & 7; mant = u & 0x0F
            s = ((mant << 3) + 0x84) << exp
            if sign: s = -s
            out += _struct.pack('<h', max(-32768, min(32767, s)))
        return bytes(out)

# Add tiny hooks to RemoteAV so we can feed raw bytes (JPEG/WebP) or PCM16
def _wm_av_show_frame_bytes(addr: str, u8: bytes):
    if _cv2 is None or _np is None or not u8: return
    buf = _np.frombuffer(u8, dtype=_np.uint8)
    img = _cv2.imdecode(buf, _cv2.IMREAD_COLOR)
    if img is None: return
    try:
        with remote_av._frames_lock:
            remote_av._frames[addr] = img
    except Exception:
        pass

def _wm_av_push_pcm16(sr: int, ch: int, pcm16: bytes):
    if _np is None: return
    arr = _np.frombuffer(pcm16, dtype=_np.int16)
    try:
        arr = arr.reshape((-1, max(1, ch)))
    except Exception:
        arr = arr.reshape((-1, 1)); ch = 1
    if sr != getattr(remote_av, 'out_sr', sr):
        arr = remote_av._resample_int16(arr, sr, remote_av.out_sr)
    if ch != getattr(remote_av, 'out_ch', 1):
        if ch == 1 and remote_av.out_ch == 2: arr = _np.repeat(arr, 2, axis=1)
        elif ch == 2 and remote_av.out_ch == 1: arr = arr.mean(axis=1, keepdims=True).astype(_np.int16)
        else:
            arr = arr[:, : remote_av.out_ch] if ch > remote_av.out_ch else _np.pad(arr, ((0,0),(0, remote_av.out_ch - ch)), mode="edge")
    f32 = (arr.astype(_np.float32) / 32768.0)
    try: remote_av._audio_q.put_nowait(f32)
    except Exception: pass

# monkey-patch
remote_av.show_frame_bytes = _wm_av_show_frame_bytes
remote_av.push_pcm16       = _wm_av_push_pcm16

class WebMeshBridge:
    def __init__(self, my_pub_hex: str, send_fn):
        self.my_pub = (my_pub_hex or '').lower()
        self.my_addr = _wm_make_addr(self.my_pub) if self.my_pub else None
        self.send = send_fn
        self.last_addr_by_pub = {}

    def update_my_pub(self, pub_hex: str):
        self.my_pub = (pub_hex or '').lower()
        self.my_addr = _wm_make_addr(self.my_pub)

    def _candidates(self, pub: str):
        last = self.last_addr_by_pub.get(pub)
        c = []
        if last: c.append(last)
        c += [f"{WM_IDENT}.{pub}", f"web.{pub}", f"peer.{pub}"]  # graceful fallbacks
        # de-dupe
        out = []
        for x in c:
            if x not in out: out.append(x)
        return out

    def send_json_to_pub(self, pub: str, obj: dict):
        data = json.dumps(obj, separators=(',', ':')).encode('utf-8')
        for to in self._candidates(pub):
            try:
                self.send(to, data); return True
            except Exception: continue
        return False

    def send_binary_to_pub(self, pub: str, b: bytes):
        for to in self._candidates(pub):
            try:
                self.send(to, b); return True
            except Exception: continue
        return False

    def handle(self, src_addr: str, payload) -> bool:
        ident, pub = _wm_split_addr(src_addr or "")
        if pub: self.last_addr_by_pub[pub] = src_addr

        # Binary VF2
        if isinstance(payload, (bytes, bytearray)):
            f = _VF2.parse(payload)
            if not f:
                return False
            if pub:
                # Display and mark peer active so our camera starts/continues
                remote_av.show_frame_bytes(pub, f["payload"])
                try: camera_feeder.see_peer(pub)
                except Exception: pass
                try: mic_feeder.see_peer(pub)
                except Exception: pass
                # ack pacing
                try:
                    self.send_json_to_pub(pub, {"ver":1,"type":"video_ack","id":f"vack|{self.my_pub}|{f['seq']}",
                                                "from":self.my_pub,"to":pub,"ts":int(time.time()*1000),"ackSeq":int(f["seq"])})
                except Exception:
                    pass
            return True


        # JSON control / audio / legacy video_frame
        msg = None
        if isinstance(payload, dict):
            msg = payload
        elif isinstance(payload, str) and payload.strip().startswith("{"):
            try: msg = json.loads(payload)
            except Exception: msg = None
        if not isinstance(msg, dict): return False

        t = str(msg.get("type") or "").lower()
        if t == "hb":
            try:
                self.send(src_addr, json.dumps({"ver":1,"type":"hb_ack","id":msg.get("id") or f"hb_ack|{self.my_pub}|{int(time.time()*1000)}",
                                                "from":self.my_pub,"t_client":msg.get("t_client")} ).encode('utf-8'))
            except Exception: pass
            return True
        if t == "peers_req":
            items = []
            if self.my_pub:
                items.append({"pub": self.my_pub, "ids": [WM_IDENT], "addr": self.my_addr or _wm_make_addr(self.my_pub),
                              "last": int(time.time()*1000), "vestigial": False})
            try:
                self.send(src_addr, json.dumps({"ver":1,"type":"peers","id":f"peers|{self.my_pub}|{int(time.time()*1000)}","ts":int(time.time()*1000),"items":items}).encode('utf-8'))
            except Exception: pass
            return True
        if t == "join" and pub:
            try:
                self.send_json_to_pub(pub, {"ver":1,"type":"joined","id":f"joined|{self.my_pub}|{int(time.time()*1000)}",
                                            "ts":int(time.time()*1000),"addr": self.my_addr,"prefix": WM_IDENT,"nick": WM_IDENT,"from": self.my_pub})
            except Exception: pass
            return True
        if t == "video_offer" and pub:
            # Accept and mark them active to start our camera stream
            self.send_json_to_pub(pub, {"ver":1,"type":"video_accept","id":f"vack|{self.my_pub}|{int(time.time()*1000)}",
                                        "from":self.my_pub,"to":pub,"ts":int(time.time()*1000)})
            try: camera_feeder.see_peer(pub)
            except Exception: pass
            try: mic_feeder.see_peer(pub)
            except Exception: pass
            return True

        if t == "audio_offer" and pub:
            self.send_json_to_pub(pub, {"ver":1,"type":"audio_accept","id":f"aack|{self.my_pub}|{int(time.time()*1000)}",
                                        "from":self.my_pub,"to":pub,"ts":int(time.time()*1000)})
            try: mic_feeder.see_peer(pub)
            except Exception: pass
            return True

        if t == "video_frame" and pub and msg.get("b64"):
            try:
                raw = base64.b64decode(msg["b64"])
                remote_av.show_frame_bytes(pub, raw)
                try: camera_feeder.see_peer(pub)
                except Exception: pass
                try: mic_feeder.see_peer(pub)
                except Exception: pass
                ackSeq = int(msg.get("seq") or 0)
                self.send_json_to_pub(pub, {"ver":1,"type":"video_ack","id":f"vack|{self.my_pub}|{ackSeq}",
                                            "from":self.my_pub,"to":pub,"ts":int(time.time()*1000),"ackSeq":ackSeq})
            except Exception:
                pass
            return True

        if t == "audio_frame" and pub and msg.get("b64"):
            fmt = str(msg.get("fmt") or msg.get("format") or "").lower().replace("_", "").replace("-", "")
            sr  = int(msg.get("sr") or msg.get("sampleRate") or 16000)
            ch  = int(msg.get("ch") or msg.get("channels") or 1)
            try:
                u8 = base64.b64decode(msg["b64"])
                # ── Playback on this Python box
                if fmt in ("mulaw8", "mulaw", "ulaw8", "ulaw", "mulawpcm", "umulaw"):
                    pcm16 = _mulaw_to_pcm16(u8)
                    remote_av.push_pcm16(sr, 1, pcm16)
                elif fmt in ("pcm16", "pcm16le", "linear16"):
                    remote_av.push_pcm16(sr, ch, u8)
                # ── Mark peer as active so we mirror our mic/cam back
                try:
                    camera_feeder.see_peer(pub)
                except Exception:
                    pass
                try:
                    mic_feeder.see_peer(pub)
                except Exception:
                    pass
            except Exception:
                pass
            return True

        if t == "video_ack":
            return True

        return False

# Wire the bridge to the Node process I/O
def _wm_send_via_node(to_addr: str, payload):
    if isinstance(payload, (bytes, bytearray)):
        _bridge_send({"type": "dm_bin", "to": to_addr, "b64": base64.b64encode(bytes(payload)).decode("ascii")})
    else:
        # allow dict or already-encoded JSON bytes
        if isinstance(payload, (bytes, bytearray)):
            try:
                payload = json.loads(payload.decode("utf-8", "replace"))
            except Exception:
                payload = {}
        _bridge_send({"type": "dm", "to": to_addr, "data": payload})

# Instantiate with empty pub (we'll set it when the Node bridge reports ready)
wm_bridge = WebMeshBridge(my_pub_hex="", send_fn=_wm_send_via_node)

# ──────────────────────────────────────────────────────────────────────
# XI.e. CameraFeeder — capture local camera and mirror to active peers
# Env:
#   CAM_ENABLE=1             → enable (default 1)
#   CAM_DEVICE=0             → OpenCV device index
#   CAM_WIDTH=640 CAM_HEIGHT=360
#   CAM_FPS=12
#   CAM_JPEG_QUALITY=72
#   CAM_TTL_S=10             → peer stays "active" this long after last seen
#   CAM_SEND_VF2=1           → send VF2 binary (default); 0 → legacy JSON
# ──────────────────────────────────────────────────────────────────────
class CameraFeeder:
    def __init__(self, bridge: WebMeshBridge):
        self.bridge = bridge
        self.enabled = str(os.environ.get("CAM_ENABLE", "1")).lower() not in ("0","false","no","off")
        self.dev = int(os.environ.get("CAM_DEVICE", "0"))
        self.w = int(os.environ.get("CAM_WIDTH", "640"))
        self.h = int(os.environ.get("CAM_HEIGHT", "360"))
        self.fps = max(1, int(os.environ.get("CAM_FPS", "12")))
        self.q = min(95, max(50, int(os.environ.get("CAM_JPEG_QUALITY", "72"))))
        self.ttl_s = float(os.environ.get("CAM_TTL_S", "10"))
        self.send_vf2 = str(os.environ.get("CAM_SEND_VF2", "1")).lower() not in ("0","false","no","off")

        self._peers: Dict[str, float] = {}   # pub → last_seen_monotonic
        self._lock = threading.RLock()
        self._thr: Optional[threading.Thread] = None
        self._running = False
        self._cap = None
        self._seq = 0

    def see_peer(self, pub: Optional[str]):
        if not self.enabled or not pub:
            return
        now = time.monotonic()
        with self._lock:
            self._peers[pub] = now
            if not self._running:
                self._running = True
                self._thr = threading.Thread(target=self._loop, daemon=True)
                self._thr.start()

    def stop(self):
        self._running = False
        try:
            if self._thr:
                self._thr.join(timeout=1.0)
        except Exception:
            pass
        try:
            if self._cap is not None:
                self._cap.release()
        except Exception:
            pass
        self._cap = None

    def _open_cap(self):
        try:
            cap = _cv2.VideoCapture(self.dev)
            try:
                cap.set(_cv2.CAP_PROP_FRAME_WIDTH, self.w)
                cap.set(_cv2.CAP_PROP_FRAME_HEIGHT, self.h)
                cap.set(_cv2.CAP_PROP_FPS, self.fps)
            except Exception:
                pass
            ok, _ = cap.read()
            if not ok:
                cap.release()
                return None
            return cap
        except Exception:
            return None

    def _encode_jpeg(self, frame) -> Optional[bytes]:
        try:
            ok, buf = _cv2.imencode(".jpg", frame, [_cv2.IMWRITE_JPEG_QUALITY, self.q])
            if not ok:
                return None
            return bytes(buf)
        except Exception:
            return None

    def _pack_vf2(self, jpg: bytes, w: int, h: int) -> bytes:
        self._seq = (self._seq + 1) & 0xFFFFFFFF
        ts = int(time.time() * 1000) & 0xFFFFFFFF
        # 'VF2'(3) ver(1) fmt(1=JPEG) flags(1=0) w(H) h(H) ts(I) seq(I)
        header = _struct.pack(">3sBBBHHII", b"VF2", 1, 1, 0, w, h, ts, self._seq)
        return header + jpg

    def _active_peers(self) -> List[str]:
        now = time.monotonic()
        with self._lock:
            # prune expired
            expired = [p for p, t in self._peers.items() if (now - t) > self.ttl_s]
            for p in expired:
                self._peers.pop(p, None)
            return list(self._peers.keys())

    def _loop(self):
        interval = 1.0 / float(self.fps)
        self._cap = self._open_cap()
        if self._cap is None:
            self._running = False
            _log("camera.err", "failed to open camera")
            return

        try:
            while self._running:
                start = time.monotonic()
                ret, frame = self._cap.read()
                peers = self._active_peers()
                if not ret or frame is None:
                    # No frame; if no peers, stop; otherwise, wait a tick
                    if not peers:
                        break
                    time.sleep(min(interval, 0.02))
                    continue

                # Ensure expected size
                try:
                    h, w = frame.shape[:2]
                    if (w != self.w) or (h != self.h):
                        frame = _cv2.resize(frame, (self.w, self.h), interpolation=_cv2.INTER_AREA)
                        h, w = frame.shape[:2]
                except Exception:
                    pass

                if peers:
                    jpg = self._encode_jpeg(frame)
                    if jpg:
                        if self.send_vf2:
                            payload = self._pack_vf2(jpg, w, h)
                            for pub in peers:
                                self.bridge.send_binary_to_pub(pub, payload)
                        else:
                            b64 = base64.b64encode(jpg).decode("ascii")
                            msg = {"ver":1,"type":"video_frame","fmt":"jpeg","w":w,"h":h,"b64":b64,"ts":int(time.time()*1000)}
                            for pub in peers:
                                self.bridge.send_json_to_pub(pub, msg)

                # Sleep to maintain fps
                elapsed = time.monotonic() - start
                delay = max(0.0, interval - elapsed)
                time.sleep(delay)

                # Stop if no peers for a while
                if not peers and (time.monotonic() - start) > self.ttl_s:
                    break
        finally:
            try:
                if self._cap is not None:
                    self._cap.release()
            except Exception:
                pass
            self._cap = None
            self._running = False

# Instantiate + shutdown hook
camera_feeder = CameraFeeder(wm_bridge)
atexit.register(lambda: camera_feeder.stop())

# ──────────────────────────────────────────────────────────────────────
# XI.f. MicFeeder — capture system mic and mirror to active peers
# Env:
#   MIC_ENABLE=1
#   MIC_DEVICE=default     → sounddevice device name/index (optional)
#   MIC_SR=16000           → capture sample rate
#   MIC_CH=1               → 1 or 2
#   MIC_CHUNK_MS=20        → frame size to send
#   MIC_ENC=mulaw8         → mulaw8 | pcm16
#   MIC_TTL_S=10           → peer stays active this long
# ──────────────────────────────────────────────────────────────────────
class MicFeeder:
    def __init__(self, bridge: "WebMeshBridge"):
        self.bridge = bridge
        self.enabled = str(os.environ.get("MIC_ENABLE", "1")).lower() not in ("0","false","no","off")
        self.dev = os.environ.get("MIC_DEVICE", None)
        self.sr = int(os.environ.get("MIC_SR", "16000"))
        self.ch = int(os.environ.get("MIC_CH", "1"))
        self.chunk_ms = int(os.environ.get("MIC_CHUNK_MS", "20"))
        self.enc = (os.environ.get("MIC_ENC", "mulaw8") or "mulaw8").lower()
        self.ttl_s = float(os.environ.get("MIC_TTL_S", "10"))

        self._peers: Dict[str, float] = {}
        self._lock = threading.RLock()
        self._running = False
        self._stream = None
        self._q = _rq.Queue(maxsize=128)  # holds int16 blocks
        self._sender_thr: Optional[threading.Thread] = None

    def see_peer(self, pub: Optional[str]):
        if not self.enabled or not pub:
            return
        now = time.monotonic()
        with self._lock:
            self._peers[pub] = now
            if not self._running:
                self._start()

    def _active_peers(self) -> List[str]:
        now = time.monotonic()
        with self._lock:
            dead = [p for p, t in self._peers.items() if (now - t) > self.ttl_s]
            for p in dead:
                self._peers.pop(p, None)
            return list(self._peers.keys())

    def _sd_cb(self, indata, frames, time_info, status):
        try:
            if status:
                pass
            # indata: float32 [-1, 1]
            f = _np.clip(indata, -1.0, 1.0)
            i16 = (f * 32768.0).astype(_np.int16)
            try:
                self._q.put_nowait(i16.copy())
            except _rq.Full:
                try: self._q.get_nowait()
                except Exception: pass
                try: self._q.put_nowait(i16.copy())
                except Exception: pass
        except Exception:
            pass

    def _start(self):
        if not self.enabled or self._running:
            return
        self._running = True
        # sender thread
        self._sender_thr = threading.Thread(target=self._sender_loop, daemon=True)
        self._sender_thr.start()
        # input stream
        try:
            kw = dict(samplerate=self.sr, channels=self.ch, dtype="float32",
                      blocksize=int(self.sr * self.chunk_ms / 1000.0) or 0, callback=self._sd_cb)
            if self.dev not in (None, "", "default"):
                kw["device"] = self.dev
            self._stream = _sd.InputStream(**kw)
            self._stream.start()
        except Exception as e:
            _log("mic.err", f"{e}")
            self._running = False
            self._stream = None

    def _sender_loop(self):
        frame_len = int(self.sr * self.chunk_ms / 1000.0) or 1
        while self._running:
            try:
                blk = self._q.get(timeout=0.25)
            except _rq.Empty:
                # stop if no peers
                if not self._active_peers():
                    time.sleep(0.25)
                continue
            if blk is None or len(blk) == 0:
                continue
            # ensure exact frame_len
            if len(blk) > frame_len:
                blk = blk[:frame_len, :]
            elif len(blk) < frame_len:
                pad = _np.zeros((frame_len - len(blk), blk.shape[1]), dtype=_np.int16)
                blk = _np.concatenate([blk, pad], axis=0)

            raw = blk.astype(_np.int16).tobytes()
            if self.enc in ("mulaw8", "mulaw", "ulaw8", "ulaw"):
                payload = _pcm16_to_mulaw(raw)
                fmt = "mulaw8"
            else:
                payload = raw
                fmt = "pcm16"

            b64 = base64.b64encode(payload).decode("ascii")
            msg = {"ver": 1, "type": "audio_frame", "fmt": fmt, "sr": self.sr, "ch": self.ch, "b64": b64, "ts": int(time.time()*1000)}

            peers = self._active_peers()
            for pub in peers:
                try:
                    self.bridge.send_json_to_pub(pub, msg)
                except Exception:
                    pass

    def stop(self):
        self._running = False
        try:
            if self._stream:
                self._stream.stop()
                self._stream.close()
        except Exception:
            pass
        self._stream = None

# Instantiate + shutdown hook
mic_feeder = MicFeeder(wm_bridge)
atexit.register(lambda: mic_feeder.stop())


# ── Media DM shim: intercept media events, else fall through to original handler
def _handle_media_dm(src_addr: str, ev: str, body: dict) -> bool:
    ev = (ev or "").strip().lower()
    # Presence / subscription symmetry (keep same behavior as your handler)
    if ev == "media.video":
        peers_by_addr[src_addr] = {"lat": 0.0, "lon": 0.0, "ts": _now_ms()}
        clients.add(src_addr)
        try:
            # Best-effort pub extraction: 'nkn:<pub>' or 'id.<pub>' or '<pub>'
            _s = (src_addr or "").strip()
            if _s.startswith("nkn:"):
                _s = _s[4:]
            _pub_guess = _s.split(".")[-1]
            if re.fullmatch(r"[0-9a-f]{40,66}", _pub_guess):
                camera_feeder.see_peer(_pub_guess)
                mic_feeder.see_peer(_pub_guess)
        except Exception:
            pass

        try:
            _, _pub = _wm_split_addr(src_addr)
            if _pub:
                camera_feeder.see_peer(_pub)
        except Exception:
            pass
        try:
            _, peer_pub = _wm_split_addr(src_addr)
            if peer_pub:
                wm_bridge.send_json_to_pub(peer_pub, {"ver":1,"type":"video_offer","from": wm_bridge.my_pub,"to":peer_pub,"ts":_now_ms()})
        except Exception:
            pass
        try:
            media.video_subscribe(src_addr)
        except Exception:
            pass
        return True

    if ev == "media.audio":
        peers_by_addr[src_addr] = {"lat": 0.0, "lon": 0.0, "ts": _now_ms()}
        clients.add(src_addr)
        try:
            # Best-effort pub extraction: 'nkn:<pub>' or 'id.<pub>' or '<pub>'
            _s = (src_addr or "").strip()
            if _s.startswith("nkn:"):
                _s = _s[4:]
            _pub_guess = _s.split(".")[-1]
            if re.fullmatch(r"[0-9a-f]{40,66}", _pub_guess):
                camera_feeder.see_peer(_pub_guess)
                mic_feeder.see_peer(_pub_guess)
        except Exception:
            pass

        try:
            _, _pub = _wm_split_addr(src_addr)
            if _pub:
                camera_feeder.see_peer(_pub)
        except Exception:
            pass
        try:
            media.audio_subscribe(src_addr)
        except Exception:
            pass
        return True

    # Actual payloads (accept a few naming variants)
    if ev in ("media.video.frame", "frame-color", "video.jpeg", "video.frame"):
        remote_av.on_video_frame(src_addr, body, ev)
        return True

    if ev in ("media.audio.pcm", "audio.pcm", "audio.pcm16"):
        remote_av.on_audio_chunk(src_addr, body, ev)
        return True

    return False


_DATAURL_PREFIX = "data:"

def _decode_b64_to_bytes(s: str) -> Optional[bytes]:
    try:
        if not isinstance(s, str): return None
        b64 = s
        if s.startswith(_DATAURL_PREFIX):
            _, _, tail = s.partition(",")
            b64 = tail or s
        return base64.b64decode(b64, validate=False)
    except Exception:
        return None

# ── μ-law helpers (numpy if available; pure-Python fallback) ─────────
try:
    _HAS_NP = (_np is not None)
except NameError:
    _HAS_NP = False

# 8-bit μ-law → int16 PCM
def _mulaw_to_pcm16(u8: bytes) -> bytes:
    if not u8:
        return b""
    if _HAS_NP:
        x = _np.frombuffer(u8, dtype=_np.uint8).astype(_np.int16)
        x = ~x
        sign = (x & 0x80)
        x = x & 0x7F
        x = ((x << 2) + 0x84)
        x = (x << 1) + 1
        pcm = ((x << 2) - 33)
        pcm = _np.where(sign != 0, -pcm, pcm).astype(_np.int16)
        return pcm.tobytes()
    # fallback table
    out = bytearray()
    for b in u8:
        b = ~b & 0xFF
        sign = b & 0x80
        exponent = (b >> 4) & 0x07
        mantissa = b & 0x0F
        sample = ((mantissa << 4) + 0x08) << (exponent + 3)
        sample -= 0x84 << (exponent + 3)
        out += int(-sample if sign else sample).to_bytes(2, "little", signed=True)
    return bytes(out)

# int16 PCM → 8-bit μ-law
def _pcm16_to_mulaw(pcm: bytes) -> bytes:
    if not pcm:
        return b""
    if _HAS_NP:
        x = _np.frombuffer(pcm, dtype=_np.int16).astype(_np.int32)
        sign = (x < 0)
        x = _np.abs(x)
        x = x + 132
        x = _np.where(x > 32635, 32635, x)
        exponent = _np.zeros_like(x)
        mask = 0x4000
        for i in range(7, -1, -1):
            exponent = _np.where((x & mask) != 0, i, exponent)
            mask >>= 1
        mantissa = (x >> (exponent + 3)) & 0x0F
        mu = (~((sign.astype(_np.int32) << 7) | ((exponent & 0x07) << 4) | mantissa)) & 0xFF
        return mu.astype(_np.uint8).tobytes()
    # simple scalar fallback
    out = bytearray()
    for i in range(0, len(pcm), 2):
        s = int.from_bytes(pcm[i:i+2], "little", signed=True)
        sign = 0x80 if s < 0 else 0
        s = abs(s) + 132
        if s > 32635: s = 32635
        exp = 7
        mask = 0x4000
        while exp and not (s & mask):
            mask >>= 1; exp -= 1
        mant = (s >> (exp + 3)) & 0x0F
        mu = (~(sign | (exp << 4) | mant)) & 0xFF
        out.append(mu)
    return bytes(out)


def _resolve_blob_ref(src_addr: str, ref: str) -> Optional[bytes]:
    if not isinstance(ref, str): return None
    bid = ref.split(":", 1)[1] if ref.startswith("blob:") else ref
    key = _blob_key(src_addr, bid)
    with _BLOBS_LOCK:
        meta = _BLOBS.get(key)
        if not meta or not meta.get("done"): return None
    p = _blob_path(bid)
    try:
        return p.read_bytes()
    except Exception:
        return None

INLINE_IMAGE_MAX_B = int(os.environ.get("INLINE_IMAGE_MAX_B", str(256 * 1024)))
MAX_BLOB_BYTES     = int(os.environ.get("MAX_BLOB_BYTES", str(25 * 1024 * 1024)))

def _massage_images_in_messages(
    msgs: List[Dict[str, Any]],
    src_addr: Optional[str] = None,
    *,
    log_prefix: str = ""
) -> List[Dict[str, Any]]:
    g = globals()
    INLINE_IMAGE_MAX_B = int(g.get("INLINE_IMAGE_MAX_B", 64 * 1024))
    MAX_REASSEMBLED_IMAGE_BYTES = int(g.get("MAX_BLOB_BYTES", 10 * 1024 * 1024))

    def _strip_dataurl_prefix(s: str) -> str:
        if isinstance(s, str) and s.startswith(_DATAURL_PREFIX):
            _, _, tail = s.partition(",")
            return tail or ""
        return s or ""

    def _is_chunk_obj(x: Any) -> bool:
        if not isinstance(x, dict): return False
        if isinstance(x.get("parts") or x.get("chunks"), (list, tuple)): return True
        has_seq = ("seq" in x or "chunkIndex" in x)
        has_total = ("total" in x or "chunkTotal" in x)
        has_id = ("id" in x or "chunkId" in x)
        return has_seq and has_total and has_id and ("data" in x)

    def _collect_chunks_from_list(items: List[Any]) -> List[bytes]:
        bin_out: List[bytes] = []
        buckets: Dict[str, Dict[str, Any]] = {}
        seen_hashes: set = set()
        import hashlib

        for it in items:
            if isinstance(it, (bytes, bytearray)):
                b = bytes(it)
                if b:
                    h = hashlib.sha256(b).hexdigest()
                    if h not in seen_hashes:
                        seen_hashes.add(h); bin_out.append(b)
                continue

            if isinstance(it, str):
                b = _decode_b64_to_bytes(it)
                if b:
                    if len(b) > INLINE_IMAGE_MAX_B:
                        _log("vision.drop", f"inline image too large ({len(b)} bytes) — dropped")
                        continue
                    h = hashlib.sha256(b).hexdigest()
                    if h not in seen_hashes:
                        seen_hashes.add(h); bin_out.append(b)
                continue

            if _is_chunk_obj(it):
                parts_arr = it.get("parts") or it.get("chunks")
                if isinstance(parts_arr, (list, tuple)) and parts_arr:
                    try:
                        joined_b64 = "".join(_strip_dataurl_prefix(str(p) or "") for p in parts_arr)
                        b = _decode_b64_to_bytes(joined_b64)
                        if b:
                            if len(b) > MAX_REASSEMBLED_IMAGE_BYTES:
                                _log("vision.drop", f"chunked image too large ({len(b)} bytes) — dropped")
                            else:
                                h = hashlib.sha256(b).hexdigest()
                                if h not in seen_hashes:
                                    seen_hashes.add(h); bin_out.append(b)
                    except Exception as e:
                        _log("vision.chunk.err", f"parts join/decode failed: {e}")
                    continue

                cid = str(it.get("id") or it.get("chunkId") or "")
                if not cid:
                    b = _decode_b64_to_bytes(it.get("data") or "")
                    if b:
                        h = hashlib.sha256(b).hexdigest()
                        if h not in seen_hashes:
                            seen_hashes.add(h); bin_out.append(b)
                    continue

                total = int(it.get("total") or it.get("chunkTotal") or 0)
                seq = int(it.get("seq") if it.get("seq") is not None else it.get("chunkIndex") or 0)
                data_b64 = _strip_dataurl_prefix(str(it.get("data") or ""))

                bkt = buckets.setdefault(cid, {"total": max(0, total), "parts": {}})
                if bkt["total"] <= 0 and total > 0:
                    bkt["total"] = total
                if seq not in bkt["parts"] and data_b64:
                    bkt["parts"][seq] = data_b64
                continue

            try:
                s = str(it)
                b = _decode_b64_to_bytes(s)
                if b:
                    h = hashlib.sha256(b).hexdigest()
                    if h not in seen_hashes:
                        seen_hashes.add(h); bin_out.append(b)
            except Exception:
                pass

        for cid, rec in buckets.items():
            total = int(rec.get("total") or 0)
            parts: Dict[int, str] = rec.get("parts") or {}
            if total <= 0:
                total = max(parts.keys(), default=-1) + 1
            if total > 0 and len(parts) >= total:
                try:
                    joined_b64 = "".join(parts[i] for i in range(total))
                except Exception:
                    missing = [i for i in range(total) if i not in parts]
                    _log("vision.chunk.warn", f"{cid} missing sequences: {missing[:8]}{'…' if len(missing)>8 else ''}")
                    joined_b64 = None

                if joined_b64:
                    try:
                        b = _decode_b64_to_bytes(joined_b64)
                        if b:
                            if len(b) > MAX_REASSEMBLED_IMAGE_BYTES:
                                _log("vision.drop", f"⚠️ chunked image {cid} too large ({len(b)} bytes) — dropped")
                            else:
                                h = hashlib.sha256(b).hexdigest()
                                if h not in seen_hashes:
                                    seen_hashes.add(h); bin_out.append(b)
                    except Exception as e:
                        _log("vision.chunk.err", f"{cid} join/decode failed: {e}")
            else:
                _log("vision.chunk.warn", f"{cid} incomplete: have {len(parts)}/{total}")

        return bin_out

    out: List[Dict[str, Any]] = []
    inline_ct = 0; inline_chunked_ct = 0; ref_ct = 0; total_bytes = 0

    for i, m in enumerate(msgs or []):
        m2 = dict(m); bin_list: List[bytes] = []
        imgs = m2.get("images") or m2.get("images_b64")
        if isinstance(imgs, (list, tuple)) and imgs:
            for it in imgs:
                if isinstance(it, dict) and ("parts" in it or "chunks" in it or "seq" in it or "chunkIndex" in it):
                    inline_chunked_ct += 1
                else:
                    inline_ct += 1
            try:
                decoded = _collect_chunks_from_list(list(imgs))
                if decoded:
                    bin_list.extend(decoded); total_bytes += sum(len(b) for b in decoded)
            except Exception as e:
                _log("vision.inline.err", f"decode/reassemble failed: {e}")

        if src_addr and isinstance(m2.get("images_ref"), (list, tuple)):
            for ref in m2["images_ref"]:
                b = _resolve_blob_ref(src_addr, ref)
                if b:
                    bin_list.append(b); ref_ct += 1; total_bytes += len(b)

        if bin_list:
            m2["images"] = [bytes(x) for x in bin_list]
            m2.pop("images_b64", None); m2.pop("images_ref", None)
        out.append(m2)

    if inline_ct or inline_chunked_ct or ref_ct:
        _log("vision.attach",
             f"🖼️ {log_prefix} inline={inline_ct} inline_chunked={inline_chunked_ct} blobs={ref_ct} bytes≈{total_bytes}")
    return out

class _LLMStream:
    # ── timing / windows ─────────────────────────────────────────────
    RESEND_INTERVAL = 0.75                 # seconds between resend sweeps
    WINDOW_LIMIT    = 1024                 # soft eviction threshold
    MAX_WINDOW_PKTS = 4096                 # hard safety cap (no abort on hit)
    FINAL_SWEEPS    = 3
    FINAL_GAP_SECS  = 0.12
    ACK_STALL_SECS   = 25.0                # “overall” stall (for watchdog)
    SEVERE_ACK_STALE_SECS = 2.0            # ↓ enter panic sooner

    # ── coalescing thresholds (normal/panic) ─────────────────────────
    BULK_UNACK_THRESHOLD = 6               # ↓ start bulking quickly
    BULK_MAX_MS          = 90              # normal flush cadence (ms)
    BULK_MAX_PARTS       = 300             # normal max parts per flush
    BULK_PANIC_MS        = 120             # panic cadence (ms)
    BULK_PANIC_PARTS     = 9999            # huge bulks while behind

    # ── freeze (hold-then-burst) gating ──────────────────────────────
    FREEZE_E2E_MS         = int(os.environ.get("LLM_FREEZE_E2E_MS", "1500"))
    FREEZE_UNACK          = int(os.environ.get("LLM_FREEZE_UNACK", "256"))
    FREEZE_ACK_STALE_S    = float(os.environ.get("LLM_FREEZE_ACK_STALE_S", "1.2"))
    FREEZE_RENDERED_GAP   = int(os.environ.get("LLM_FREEZE_RENDERED_GAP", "128"))
    FREEZE_MAX_HOLD_S     = float(os.environ.get("LLM_FREEZE_MAX_HOLD_S", "0.25"))
    FREEZE_MAX_BYTES      = int(os.environ.get("LLM_FREEZE_MAX_BYTES", str(2 * 1024 * 1024)))

    # ── resend tail-bulk controls ────────────────────────────────────
    RESEND_TAIL_MAX       = int(os.environ.get("LLM_RESEND_TAIL_MAX", "256"))   # resend at most last N
    RESEND_BULK_MAX_BYTES = int(os.environ.get("LLM_RESEND_BULK_MAX_BYTES", str(700_000)))  # ~< 1MB
    DONE_RESEND_MS       = float(os.environ.get("LLM_DONE_RESEND_MS", "350"))  # resend llm.done cadence
    DONE_EXIT_GRACE_S    = float(os.environ.get("LLM_DONE_EXIT_GRACE_S", "0")) # 0 = wait forever

    STATS_INTERVAL_SECS = 0.5

    _ALLOWED_CHAT_KW = {"messages", "format", "options", "keep_alive", "tools", "tool_choice"}
    _ALLOWED_GEN_KW  = {"prompt", "images", "options", "keep_alive", "template", "system"}

    def __init__(self, src_addr: str, req: dict,
                 on_start=None, on_delta=None, on_done=None):
        self.src_addr = src_addr
        self.id       = req.get("id") or secrets.token_hex(8)
        self.api      = (req.get("api") or "chat").strip().lower()
        self.model    = req.get("model")
        self.think   = bool(req.get("think", False))
        self.stream   = bool(req.get("stream", False))
        self.client_cfg = req.get("client") or {}
        self.kwargs   = req.get("kwargs") or {}

        self.seq      = 0
        self.last_acked = 0
        self._last_ack_change = time.monotonic()

        self.last_recv_seq = 0
        self.last_rendered_seq = 0
        self._last_recv_change = time.monotonic()
        self._e2e_latency_ema_ms = None   # client_now - pkt.ts (ms)
        self._ack_rtt_ema_ms = None       # server_now - pkt.ts (fallback if client_now missing)

        # [QOS] bridge queue → send latency EMA (ms) and ack-from-send EMA (ms)
        self._queue_ema_ms = None                 # send_ts - enq_ts (per seq/event)
        self._ack_from_send_ema_ms = None         # ack_now - send_ts
        self._send_ts_by_seq: Dict[int, int] = {} # map seq -> last send_ts actually observed

        self.window   = {}                # seq -> pkt (llm.chunk)
        self.window_order = []            # seq in send order
        self.done_sent  = False
        self.done_seq   = 0
        self.cancelled  = False
        self._lock    = threading.Lock()
        self._resender = threading.Thread(target=self._resend_loop, daemon=True)

        # callbacks
        self.on_start = on_start
        self.on_delta = on_delta
        self.on_done  = on_done
        self.done_sent       = False
        self.done_seq        = 0
        self.done_seen       = False         # ← set True only when client acks *done*
        self._last_done_send = 0.0
        self._first_done_at  = 0.0
        
        self.sid     = self.client_cfg.get("sid") or self.kwargs.get("sid") or req.get("sid")

        # stats book
        self._stats = {
            "t0": None, "tlast": None, "chars": 0,
            "eval_count": None, "eval_duration_s": None,
        }
        self._last_stats_emit = 0.0

        # client / Ollama
        host = self.client_cfg.get("host") or OLLAMA_HOST
        headers = self.client_cfg.get("headers") or {}
        try:
            self.client = OllamaClient(host=host, headers=headers)
        except Exception as e:
            self.client = None
            self._send_error(f"ollama client init failed: {e}", kind="client_init")

        # ── escalation hint overrides from client ACKs ────────────────
        self._panic_until = 0.0
        self._force_freeze_until = 0.0
        self._bulk_max_ms_override = None   # type: Optional[int]
        self._bulk_parts_override = None    # type: Optional[int]

    # ────────────────────────────────────────────────────────────────
    # DM helpers
    # ────────────────────────────────────────────────────────────────
    def _dm(self, payload: dict):
        _dm(self.src_addr, payload)

    def _send_start(self):
        self._dm({"event":"llm.start","id":self.id,"api":self.api,"model":self.model,"stream":self.stream,"think": bool(getattr(self, "think", False)),})
        try:
            if callable(self.on_start): self.on_start()
        except Exception as e:
            _log("llm.on_start.err", str(e))

    def _send_error(self, message: str, kind: str = "runtime"):
        self._dm({"event":"llm.error","id":self.id,"message":str(message),"kind":kind,"ts":_now_ms()})

    def _send_result(self, data: dict):
        try:
            if isinstance(data, dict):
                if "eval_count" in data: self._stats["eval_count"] = int(data["eval_count"])
                if "eval_duration" in data: self._stats["eval_duration_s"] = _dur_to_seconds(data["eval_duration"])
            now = time.monotonic()
            if self._stats["t0"] is None: self._stats["t0"] = now
            self._stats["tlast"] = now
        except Exception:
            pass
        self._dm({"event":"llm.result","id":self.id,"data":_to_jsonable2(data),"ts":_now_ms()})
        try:
            if callable(self.on_done):
                txt = _extract_full_text(self.api, _to_jsonable2(data))
                self.on_done(txt)
        except Exception as e:
            _log("llm.on_done.err", str(e))
        try: self._emit_stats("nonstream")
        except Exception: pass

    # [QOS] Called when the bridge confirms a successful send for a chunk or bulk
    def on_dm_sent(self, first_seq: int, last_seq: int, bridge_send_ts: int):
        # Optional: keep an EMA of bridge queue latency if you’re tracking it
        try:
            with self._lock:
                # sample the oldest item’s enq_ts among [first_seq..last_seq]
                anchors = []
                for s in range(first_seq, last_seq + 1):
                    pkt = self.window.get(s)
                    if pkt:
                        anchors.append(int(pkt.get("bridge_enq_ts") or pkt.get("ts") or 0))
                if not anchors:
                    return
                enq_ts = min(anchors)
            if enq_ts:
                sample = max(0, int(bridge_send_ts) - int(enq_ts))
                # stash on the object for stats emit if you want
                setattr(self, "_bridge_queue_latency_ema_ms",
                        sample if not hasattr(self, "_bridge_queue_latency_ema_ms")
                        else 0.8 * getattr(self, "_bridge_queue_latency_ema_ms") + 0.2 * sample)
        except Exception:
            pass

    def _send_chunk(self, data: dict):
        """
        Send a single llm.chunk and track it in the window for resend/bulk replay.
        """
        with self._lock:
            self.seq += 1
            seq = self.seq
            pkt = {"event":"llm.chunk","id":self.id,"seq":seq,"data":_to_jsonable2(data),"ts":_now_ms()}
            pkt["bridge_enq_ts"] = pkt["ts"]
            self.window[seq] = pkt
            self.window_order.append(seq)
            # Soft eviction (only for already-acked seqs)
            if len(self.window_order) > self.WINDOW_LIMIT:
                oldest = self.window_order[0]
                if oldest <= self.last_acked:
                    self.window.pop(oldest, None)
                    self.window_order.pop(0)
            # NO aborts on window growth; we rely on bulk/freeze/resend-tail to depressurize
            self._dm(pkt)

        # stats + callbacks
        try:
            self._update_stats_from_part(data)
            now = time.monotonic()
            if (now - self._last_stats_emit) >= self.STATS_INTERVAL_SECS:
                self._emit_stats("stream")
                self._last_stats_emit = now
        except Exception:
            pass
        try:
            if callable(self.on_delta):
                delta = _extract_delta_from_part(self.api, data)
                if delta: self.on_delta(delta)
        except Exception as e:
            _log("llm.on_delta.err", str(e))

    def _send_bulk(self, seqs: list[int]):
        if not seqs:
            return
        items = []
        total_bytes = 0
        for s in seqs:
            pkt = self.window.get(s)
            if not pkt:
                continue
            try:
                b = len(json.dumps(pkt).encode("utf-8"))
            except Exception:
                b = 0
            if self.RESEND_BULK_MAX_BYTES and (total_bytes + b) > self.RESEND_BULK_MAX_BYTES:
                break
            items.append(pkt)
            total_bytes += b

        if not items:
            return

        first = items[0]["seq"]; last = items[items.length - 1]["seq"];
        # Fix Python -> JS translation mistake above would not occur here;
        # keeping consistency with Python sender below.
        # (This comment left intentionally to mirror previous structure.)

        first = items[0]["seq"]; last = items[-1]["seq"]
        bulk_ts = _now_ms()
        self._dm({
            "event": "llm.bulk",
            "id": self.id,
            "items": items,
            "first_seq": first,
            "last_seq": last,
            "ts": bulk_ts,
            "bridge_enq_ts": bulk_ts,
        })


    def _sweep_resend_unacked_tail_bulk(self, force=False):
        with self._lock:
            start = self.last_acked + 1
            end   = self.seq
            if end < start and not (self.done_sent and not self.done_seen):
                return
            if end >= start:
                unacked = end - start + 1
                if not force and unacked <= 2:
                    pass
                else:
                    take = min(self.RESEND_TAIL_MAX, unacked)
                    seqs = list(range(end - take + 1, end + 1))
                    self._send_bulk(seqs)

            # also re-send the done frame if it hasn't been seen
            if self.done_sent and not self.done_seen:
                # small guard to avoid spamming at microsecond intervals
                if (time.monotonic() - self._last_done_send) * 1000.0 >= self.DONE_RESEND_MS:
                    self._send_done({"mode": "stream", "api": self.api, "retry": True})


    def _send_done(self, meta: dict):
        with self._lock:
            if not self.done_sent:
                self.done_seq = self.seq
                self.done_sent = True
                self._first_done_at = time.monotonic()
            frame = {
                "event": "llm.done",
                "id": self.id,
                "last_seq": self.done_seq,
                "meta": meta,
                "ts": _now_ms(),
            }
            self._dm(frame)
            self._last_done_send = time.monotonic()


    # ────────────────────────────────────────────────────────────────
    # ACK + pressure hints from client
    # ────────────────────────────────────────────────────────────────
    def ack(self, upto: int, meta: Optional[dict] = None):
        client_now = None
        rendered = None
        pressure = None
        panic_for_ms = 0
        bulk_max_ms = None
        bulk_parts = None
        seen_done = False
        if isinstance(meta, dict):
            client_now   = meta.get("client_now")
            rendered     = meta.get("rendered")
            pressure     = meta.get("pressure")
            panic_for_ms = int(meta.get("panic_for_ms", 0) or 0)
            bulk_max_ms  = meta.get("bulk_max_ms")
            bulk_parts   = meta.get("bulk_parts")
            seen_done    = bool(meta.get("seen_done"))

        now_ms = int(time.time() * 1000)

        with self._lock:
            upto = int(upto)

            # Track receive progress
            if upto > self.last_recv_seq:
                self.last_recv_seq = upto
                self._last_recv_change = time.monotonic()

            # Delivery ACK
            if upto > self.last_acked:
                self.last_acked = upto
                self._last_ack_change = time.monotonic()

            # Latency using our packet timestamp (fallback E2E/RTT you already had)
            pkt = self.window.get(upto)
            pkt_ts = int(pkt.get("ts") or 0) if isinstance(pkt, dict) else 0

            if pkt_ts and isinstance(client_now, (int, float)):
                sample = max(0.0, float(client_now) - float(pkt_ts))
                self._e2e_latency_ema_ms = sample if self._e2e_latency_ema_ms is None \
                    else (0.8 * self._e2e_latency_ema_ms + 0.2 * sample)

            if pkt_ts:
                sample_rtt = max(0, now_ms - pkt_ts)
                self._ack_rtt_ema_ms = sample_rtt if self._ack_rtt_ema_ms is None \
                    else (0.8 * self._ack_rtt_ema_ms + 0.2 * sample_rtt)

            # [QOS] Ack latency relative to the *actual send* time
            # fold in all seqs <= upto that have a send_ts recorded
            to_del = []
            for seq, send_ts in self._send_ts_by_seq.items():
                if seq <= upto and isinstance(send_ts, int) and send_ts > 0:
                    ack_ms = max(0.0, float(now_ms - send_ts))
                    self._ack_from_send_ema_ms = ack_ms if self._ack_from_send_ema_ms is None \
                        else (0.78 * self._ack_from_send_ema_ms + 0.22 * ack_ms)
                    to_del.append(seq)
            for seq in to_del:
                self._send_ts_by_seq.pop(seq, None)

            # rendered progress (optional)
            if isinstance(rendered, int) and rendered > self.last_rendered_seq:
                self.last_rendered_seq = rendered

            if seen_done:
                self.done_seen = True

            # Evict anything <= max(received, acked)
            hi = max(self.last_recv_seq, self.last_acked)
            for s in [s for s in list(self.window.keys()) if s <= hi]:
                self.window.pop(s, None)
            self.window_order = [s for s in self.window_order if s > hi]

            # Pressure hints from client
            if pressure in ("panic", "bulk"):
                dur_s = (panic_for_ms or 2500) / 1000.0
                self._panic_until = max(self._panic_until, time.monotonic() + dur_s)
            elif pressure == "freeze":
                dur_s = (panic_for_ms or 2000) / 1000.0
                self._force_freeze_until = max(self._force_freeze_until, time.monotonic() + dur_s)

            if isinstance(bulk_max_ms, (int, float)) and bulk_max_ms > 0:
                self._bulk_max_ms_override = int(bulk_max_ms)
            if isinstance(bulk_parts, int) and bulk_parts > 0:
                self._bulk_parts_override = int(bulk_parts)


    def cancel(self):
        with self._lock:
            self.cancelled = True

    # ────────────────────────────────────────────────────────────────
    # Resender: tail-bulk instead of flooding
    # ────────────────────────────────────────────────────────────────
    def _resend_loop(self):
        while True:
            if self.cancelled:
                return
            time.sleep(self.RESEND_INTERVAL)
            now = time.monotonic()
            with self._lock:
                ack_stalled  = (now - self._last_ack_change) > self.ACK_STALL_SECS
                recv_stalled = (now - self._last_recv_change) > self.ACK_STALL_SECS
                unacked      = self.seq - self.last_acked
                need_done    = self.done_sent and not self.done_seen

            # keep resending llm.done until the client confirms it
            if need_done:
                if (now - self._last_done_send) * 1000.0 >= self.DONE_RESEND_MS:
                    self._send_done({"mode": "stream", "api": self.api, "retry": True})
                # optional escape if you set DONE_EXIT_GRACE_S > 0
                if self.DONE_EXIT_GRACE_S > 0 and (now - self._first_done_at) >= self.DONE_EXIT_GRACE_S:
                    return
                # continue nudging tail while we wait for the done ack
                if unacked > 0:
                    self._sweep_resend_unacked_tail_bulk(force=False)
                continue

            # watchdog-ish bulk resend when both sides look stalled
            if ack_stalled and recv_stalled and unacked > 0:
                self._sweep_resend_unacked_tail_bulk(force=True)
                continue

            # normal pressure resend
            if unacked > 4:
                self._sweep_resend_unacked_tail_bulk(force=False)

            # only exit after all chunks acked AND done seen
            with self._lock:
                if self.done_sent and self.last_acked >= self.done_seq and self.done_seen:
                    return


    # ────────────────────────────────────────────────────────────────
    # Send helpers for coalesced text
    # ────────────────────────────────────────────────────────────────
    def _send_coalesced_field(self, field: str, text: str):
        """
        Coalesce either assistant 'content' or 'thinking'/'reasoning' into a chat-style chunk.
        We always normalize to 'thinking' on the wire so the client has one place to read it.
        """
        if not text:
            return
        fld = "thinking" if field in ("thinking", "reasoning") else field
        if self.api == "chat":
            data = {"message": {"role": "assistant", fld: text}}
        else:
            # Non-chat APIs don’t have a formal thinking field; using response is safest.
            data = {"response": text}
        self._send_chunk(data)

    def _update_stats_from_part(self, part: dict):
        # count thinking chars for cps/tokens approximation
        now = time.monotonic()
        think_delta = _extract_thinking_from_part(self.api, part)
        if think_delta:
            if self._stats["t0"] is None:
                self._stats["t0"] = now
            self._stats["tlast"] = now
            self._stats["chars"] += len(think_delta)
        try:
            if isinstance(part, dict):
                if "eval_count" in part: self._stats["eval_count"] = int(part["eval_count"])
                if "eval_duration" in part: self._stats["eval_duration_s"] = _dur_to_seconds(part["eval_duration"])
                if (not self._stats.get("eval_duration_s")) and ("total_duration" in part):
                    self._stats["eval_duration_s"] = _dur_to_seconds(part["total_duration"])
                if "prompt_eval_count" in part: self._stats["prompt_eval_count"] = int(part["prompt_eval_count"])
                if "prompt_eval_duration" in part: self._stats["prompt_eval_duration_s"] = _dur_to_seconds(part["prompt_eval_duration"])
        except Exception:
            pass


    def _emit_stats(self, phase: str = "stream"):
        t0 = self._stats["t0"]; tlast = self._stats["tlast"]
        elapsed_s = max(0.0, (tlast - t0)) if (t0 is not None and tlast is not None) else 0.0
        cps = (self._stats["chars"] / elapsed_s) if elapsed_s > 0 else 0.0
        tps_real = None
        if (self._stats.get("eval_count") is not None) and (self._stats.get("eval_duration_s") not in (None, 0.0)):
            tps_real = float(self._stats["eval_count"]) / float(self._stats["eval_duration_s"])
        approx_tokens = int(self._stats["chars"] / 4.0) if self._stats["chars"] else 0
        approx_tps = (approx_tokens / elapsed_s) if elapsed_s > 0 else None

        with self._lock:
            unacked = max(0, self.seq - self.last_acked)
            recv_gap = max(0, self.seq - self.last_recv_seq)
            rendered_gap = max(0, self.seq - self.last_rendered_seq)
            e2e = self._e2e_latency_ema_ms
            rtt = self._ack_rtt_ema_ms
            qms = self._queue_ema_ms
            acks = self._ack_from_send_ema_ms

        payload = {
            "event": "llm.stats",
            "id": self.id,
            "sid": self.sid,
            "model": self.model,
            "phase": phase,
            "ts": _now_ms(),
            "elapsed_ms": int(elapsed_s * 1000.0) if elapsed_s else 0,
            "approx": {
                "chars": self._stats["chars"],
                "chars_per_sec": cps,
                "tokens": approx_tokens,
                "tokens_per_sec": approx_tps,
            },
            "ollama": {
                "eval_count": self._stats.get("eval_count"),
                "eval_duration_ms": int((self._stats.get("eval_duration_s") or 0.0) * 1000.0) or None,
                "tokens_per_sec": tps_real,
            },
            "net": {
                "last_seq": self.seq,
                "last_acked": self.last_acked,
                "last_recv": self.last_recv_seq,
                "last_rendered": self.last_rendered_seq,
                "unacked": unacked,
                "recv_gap": recv_gap,
                "rendered_gap": rendered_gap,
                "e2e_latency_ema_ms": e2e,
                "ack_rtt_ema_ms": rtt,
                "queue_ema_ms": qms,               # ← NEW
                "ack_from_send_ema_ms": acks,      # ← NEW
            },
        }
        self._dm(payload)


    # ────────────────────────────────────────────────────────────────
    # Main loop
    # ────────────────────────────────────────────────────────────────
    def run(self):
        if self.client is None: return
        self._send_start()
        self._resender.start()
        try:
            apis_need_model = {"chat","generate","embed","show","pull","delete","copy","create"}
            if self.api in apis_need_model:
                if not isinstance(self.model, str) or not self.model:
                    self._send_error("missing or invalid 'model'", kind="bad_request")
                    return
            if not self.stream:
                data = self._invoke_once(self.api)
                self._send_result(data)
                self._send_done({"mode":"non-stream","api":self.api})
                return

            gen, meta = self._invoke_stream(self.api)

            bulk_buf_c: list[str] = []   # content
            bulk_buf_t: list[str] = []   # thinking
            last_flush = time.monotonic()

            # freeze state
            freeze_mode = False
            freeze_started = 0.0
            freeze_buf_c: list[str] = []
            freeze_buf_t: list[str] = []
            freeze_bytes = 0

            def _bulk_flush():
                nonlocal bulk_buf_c, bulk_buf_t, last_flush
                if bulk_buf_t:
                    self._send_coalesced_field("thinking", "".join(bulk_buf_t))
                    bulk_buf_t = []
                if bulk_buf_c:
                    self._send_coalesced_field("content", "".join(bulk_buf_c))
                    bulk_buf_c = []
                last_flush = time.monotonic()


            def _freeze_flush():
                nonlocal freeze_buf_c, freeze_buf_t, freeze_bytes
                if freeze_buf_t:
                    self._send_coalesced_field("thinking", "".join(freeze_buf_t))
                    freeze_buf_t = []
                if freeze_buf_c:
                    self._send_coalesced_field("content", "".join(freeze_buf_c))
                    freeze_buf_c = []
                freeze_bytes = 0


            for part in gen:
                if self.cancelled:
                    break

                now = time.monotonic()
                with self._lock:
                    unacked = self.seq - self.last_acked
                    ack_stalled_s = (now - self._last_ack_change)
                    rendered_gap = self.seq - self.last_rendered_seq
                    e2e_ms = (self._e2e_latency_ema_ms or 0.0)
                    rtt_ms = (self._ack_rtt_ema_ms or 0.0)
                # Client-requested overrides
                in_panic_hint  = (now < self._panic_until)
                in_freeze_hint = (now < self._force_freeze_until)

                # Should we FREEZE?
                q_ms = (self._queue_ema_ms or 0.0)
                want_freeze = (
                    in_freeze_hint or
                    (unacked >= self.FREEZE_UNACK) or
                    ((ack_stalled_s >= self.FREEZE_ACK_STALE_S) and (e2e_ms >= self.FREEZE_E2E_MS or rtt_ms >= self.FREEZE_E2E_MS)) or
                    (rendered_gap >= self.FREEZE_RENDERED_GAP) or
                    (q_ms >= 120.0 and unacked >= 4)  # ← NEW: queue pressure
                )


                if want_freeze and not freeze_mode:
                    freeze_mode = True
                    freeze_started = now
                    _bulk_flush()

                # extract once (both channels)
                think_delta, delta = _extract_both_deltas(self.api, part)

                if freeze_mode:
                    added = False
                    if think_delta:
                        freeze_buf_t.append(think_delta)
                        freeze_bytes += len(think_delta.encode("utf-8", "ignore"))
                        added = True
                    if delta:
                        freeze_buf_c.append(delta)
                        freeze_bytes += len(delta.encode("utf-8", "ignore"))
                        added = True

                    if added:
                        if freeze_bytes >= self.FREEZE_MAX_BYTES:
                            _freeze_flush()
                    else:
                        _freeze_flush()
                        self._send_chunk(part)

                    with self._lock:
                        recovered = (self.seq - self.last_acked) <= max(8, self.FREEZE_UNACK // 4)
                    held_too_long = (now - freeze_started) >= self.FREEZE_MAX_HOLD_S

                    if recovered or held_too_long:
                        _freeze_flush()
                        freeze_mode = False
                    continue  # skip normal bulk


                # ── Normal / Panic bulk logic ─────────────────────────
                with self._lock:
                    unacked = self.seq - self.last_acked
                    ack_stalled_s = (now - self._last_ack_change)

                ack_stale = ack_stalled_s > 0.8
                panic = in_panic_hint or (ack_stalled_s >= self.SEVERE_ACK_STALE_SECS) or ((self._queue_ema_ms or 0.0) >= 120.0)

                # pick caps (allow client override while in panic)
                max_parts = (self._bulk_parts_override if panic and self._bulk_parts_override else
                             (self.BULK_PANIC_PARTS if panic else self.BULK_MAX_PARTS))
                max_ms    = (self._bulk_max_ms_override if panic and self._bulk_max_ms_override else
                             (self.BULK_PANIC_MS if panic else self.BULK_MAX_MS))

                if (panic or (unacked >= self.BULK_UNACK_THRESHOLD) or ack_stale):
                    added = False
                    if think_delta:
                        bulk_buf_t.append(think_delta); added = True
                    if delta:
                        bulk_buf_c.append(delta); added = True
                    if added:
                        parts_ct = len(bulk_buf_t) + len(bulk_buf_c)
                        too_many = parts_ct >= max_parts
                        too_old  = (now - last_flush) * 1000.0 >= max_ms
                        if too_many or too_old:
                            _bulk_flush()
                        continue
                    else:
                        _bulk_flush()
                        self._send_chunk(part)
                else:
                    _bulk_flush()
                    self._send_chunk(part)


            # end of stream — flush
            if not self.cancelled:
                _freeze_flush()
                _bulk_flush()

            for _ in range(self.FINAL_SWEEPS):
                if self.cancelled: break
                # use tail-bulk sweep instead of spamming
                self._sweep_resend_unacked_tail_bulk(force=False)
                with self._lock:
                    if self.last_acked >= self.seq: break
                time.sleep(self.FINAL_GAP_SECS)

            self._emit_stats("final")
            self._send_done(meta or {"mode":"stream","api":self.api})

        except OllamaResponseError as e:
            self._send_error(f"Ollama error: {e.error}", kind=f"http_{getattr(e,'status_code', 'unknown')}")
        except Exception as e:
            self._send_error(f"{type(e).__name__}: {e}", kind="exception")


    def _kw_for_client(self, api: str) -> dict:
        kw = dict(self.kwargs or {})
        # Never pass 'think' into the Ollama client
        kw.pop("think", None)
        allow = self._ALLOWED_CHAT_KW if api == "chat" else self._ALLOWED_GEN_KW
        return {k: v for k, v in kw.items() if k in allow}

    def _invoke_once(self, api: str) -> dict:
        kw = self._kw_for_client(api)
        if api == "chat":
            if isinstance(kw.get("messages"), list):
                kw["messages"] = _massage_images_in_messages(
                    kw["messages"], src_addr=self.src_addr,
                    log_prefix=f"{self.src_addr} → {self.model}"
                )
            return self.client.chat(model=self.model, stream=False, **kw)
        elif api == "generate":
            return self.client.generate(model=self.model, stream=False, **kw)
        elif api == "embed":
            return self.client.embed(model=self.model, **kw)
        elif api == "show":
            raw = self.client.show(self.model)
            return _slim_show_payload_keep_modelfile_no_license(raw)
        elif api == "list":
            return self.client.list()
        elif api == "ps":
            return self.client.ps()
        elif api == "pull":
            return self.client.pull(self.model)
        elif api == "delete":
            return self.client.delete(self.model)
        elif api == "copy":
            src = self.model
            dst = kw.get("dst") or kw.get("to")
            return self.client.copy(src, dst)
        elif api == "create":
            return self.client.create(model=self.model, **kw)
        else:
            raise ValueError(f"unsupported api '{api}'")

    def _invoke_stream(self, api: str):
        meta = {"mode": "stream", "api": api}
        kw = self._kw_for_client(api)
        if api == "chat":
            if isinstance(kw.get("messages"), list):
                kw["messages"] = _massage_images_in_messages(
                    kw["messages"], src_addr=self.src_addr,
                    log_prefix=f"{self.src_addr} → {self.model}"
                )
            gen = self.client.chat(model=self.model, stream=True, **kw)
            return gen, meta
        elif api == "generate":
            gen = self.client.generate(model=self.model, stream=True, **kw)
            return gen, meta
        else:
            raise ValueError(f"streaming not supported for api '{api}'")

# Registry of active LLM streams by id
_llm_streams: Dict[str, _LLMStream] = {}

def _normalize_think_on_body(body: dict) -> dict:
    """
    Normalize 'think' so downstream code sees it consistently.
    - Keep a top-level 'think' (bool) for telemetry.
    - Do not pass 'think' directly to the client lib.
    - Map to kwargs.options.thinking=True (providers that support 'reasoning' will ignore/accept gracefully).
    """
    out = dict(body or {})
    incoming_kw = (out.get("kwargs") or {})
    think = bool(out.get("think") or incoming_kw.get("think") or False)

    out["think"] = think
    kw = out.setdefault("kwargs", {})
    kw.pop("think", None)
    if think:
        opts = kw.setdefault("options", {})
        # Prefer the common 'thinking' switch; add 'reasoning' too if your provider expects it.
        opts["thinking"] = True
        # opts["reasoning"] = True  # <-- uncomment if your backend uses this flag
    return out

def _start_llm(src_addr: str, body: dict,
               on_start=None, on_delta=None, on_done=None):
    # Normalize 'think' into kwargs/options so the client library sees it.
    body = _normalize_think_on_body(body)

    stream = _LLMStream(src_addr, body, on_start=on_start, on_delta=on_delta, on_done=on_done)
    _llm_streams[stream.id] = stream
    threading.Thread(target=stream.run, daemon=True).start()
    return stream.id

def _ack_llm(body: dict):
    sid = body.get("id")
    upto = body.get("upto")                 # highest contiguous RECEIVED
    upto_recv = body.get("upto_recv")       # alias; prefer this if present
    upto_rendered = body.get("upto_rendered")  # highest CONTIGUOUS RENDERED (optional)
    client_now = body.get("clientNow")      # client ms clock (optional)
    seen_done = bool(body.get("seen_done"))            # ← NEW
    if not isinstance(sid, str): return
    seq = upto_recv if isinstance(upto_recv, int) else upto
    if not isinstance(seq, int): return
    stream = _llm_streams.get(sid)
    if stream:
        stream.ack(seq, {"rendered": upto_rendered if isinstance(upto_rendered, int) else None,
                         "client_now": client_now if isinstance(client_now, (int, float)) else None,
                         "seen_done":     seen_done,                          # ← NEW
                         })

def _cancel_llm(body: dict):
    sid = body.get("id")
    if not isinstance(sid, str): return
    stream = _llm_streams.get(sid)
    if stream: stream.cancel()

# Advertised control-ops this node supports
CTRL_CAPS = {"models", "info", "peers", "caps", "llm.bulk"}

def _send_ctrl_caps(dst: str, req_id: Optional[str] = None):
    _dm(dst, {
        "event": "ctrl.caps",
        "id": req_id,
        "ts": _now_ms(),
        "version": 1,
        "supports": sorted(CTRL_CAPS)
    })

def _send_ctrl_peers(dst: str, detail: str = "count", req_id: Optional[str] = None):
    try:
        c = len(clients)
    except Exception:
        c = 0
    payload = {"event": "ctrl.peers", "id": req_id, "ts": _now_ms(), "count": c}
    det = (detail or "count").lower()
    if det == "addrs":
        try:
            payload["addrs"] = list(clients)
        except Exception:
            payload["addrs"] = []
    elif det == "geo":
        rows = []
        try:
            for addr in list(clients):
                p = peers_by_addr.get(addr, None) or {"lat": 0.0, "lon": 0.0, "ts": 0}
                rows.append({"addr": addr, "lat": p["lat"], "lon": p["lon"], "ts": p["ts"]})
        except Exception:
            pass
        payload["peers"] = rows
    _dm(dst, payload)

# ──────────────────────────────────────────────────────────────────────
# IX. DM handler (control + sessions + LLM + legacy globe)
# ──────────────────────────────────────────────────────────────────────
def _handle_dm(src_addr: str, body: dict):
    ev = (body.get("event") or "").strip()
    if _handle_media_dm(src_addr, ev, body):
        return
    return _old__handle_dm(src_addr, body)
    ev = (body.get("event") or "").strip()

    # Control
    if ev == "ctrl.ping":
        _dm(src_addr, {
            "event": "ctrl.pong",
            "id": body.get("id"),
            "sent": body.get("ts") or body.get("sent"),
            "ts": _now_ms(),
            "nknAddress": state.get("nkn_address"),
            "topicPrefix": state.get("topic_prefix"),
            "llmActive": len(_llm_streams),
            "sessions": len(SESSIONS),
        })
        return

    if not ev:
        _log("dm", f"from {src_addr}  event=<missing>  body={body}")
        return

    if ev == "ctrl.request":
        op = (body.get("op") or "").strip().lower()
        req_id = body.get("id")
        if op == "models":
            _send_models_list(src_addr, req_id)
            return
        elif op == "info":
            _dm(src_addr, {
                "event": "ctrl.info",
                "id": req_id,
                "ts": _now_ms(),
                "nknAddress": state.get("nkn_address"),
                "topicPrefix": state.get("topic_prefix"),
                "ollamaHost": OLLAMA_HOST
            })
            return
        elif op in ("caps", "hello", "capabilities"):
            _send_ctrl_caps(src_addr, req_id)
            return
        elif op == "peers":
            detail = (body.get("detail") or body.get("include") or "count")
            _send_ctrl_peers(src_addr, detail=detail, req_id=req_id)
            return
        else:
            _dm(src_addr, {
                "event": "ctrl.error",
                "id": req_id,
                "ts": _now_ms(),
                "op": op,
                "message": "unknown op",
                "supports": sorted(CTRL_CAPS)
            })
            return

    # BLOB ingest
    if ev.startswith("blob."):
        try: be = ev.split(".", 1)[1]
        except Exception: be = ""
        if be == "init":
            bid = str(body.get("id") or "")
            name = str(body.get("name") or "")
            mime = str(body.get("mime") or "")
            size = int(body.get("size") or 0)
            BLOB_MAX_SIZE = int(os.environ.get("BLOB_MAX_SIZE", str(200 * 1024 * 1024)))
            if size <= 0 or size > BLOB_MAX_SIZE:
                _dm(src_addr, {"event": "blob.error", "id": bid, "message": f"invalid size (max {BLOB_MAX_SIZE} bytes)"})
                return
            csz  = int(body.get("chunkSize") or 0)
            total= int(body.get("total") or 0)
            sha  = str(body.get("sha256") or "") or None
            if not (bid and size > 0 and csz > 0 and total > 0):
                _dm(src_addr, {"event":"blob.error","id":bid,"message":"invalid init"}); return
            key = _blob_key(src_addr, bid)
            with _BLOBS_LOCK:
                if key in _BLOBS:
                    meta = _BLOBS[key]; _blob_touch(meta)
                    resume_from = len(meta.get("received", set()))
                    _dm(src_addr, {"event":"blob.accept","id":bid,"resumeFrom":resume_from}); return
                tmp = _blob_tmp_path(bid)
                try:
                    with open(tmp, "wb") as f: f.truncate(size)
                except Exception as e:
                    _dm(src_addr, {"event":"blob.error","id":bid,"message":f"init write failed: {e}"}); return
                meta = {
                    "id": bid, "name": name, "mime": mime, "size": size,
                    "chunk": csz, "total": total, "received": set(),
                    "created_at": time.time(), "updated_at": time.time(),
                    "sha256_client": sha, "done": False
                }
                _BLOBS[key] = meta
            _dm(src_addr, {"event":"blob.accept","id":bid,"resumeFrom":0}); return

        if be == "part":
            bid = str(body.get("id") or "")
            seq = int(body.get("seq") or -1)
            data = body.get("data")
            key = _blob_key(src_addr, bid)
            with _BLOBS_LOCK: meta = _BLOBS.get(key)
            if not meta or seq < 0 or seq >= meta["total"]:
                _dm(src_addr, {"event":"blob.error","id":bid,"message":"bad part"}); return
            b = _decode_b64_to_bytes(data) if isinstance(data, str) else None
            if b is None:
                _dm(src_addr, {"event":"blob.error","id":bid,"message":"decode fail"}); return
            try:
                off = seq * meta["chunk"]
                with open(_blob_tmp_path(bid), "r+b") as f:
                    f.seek(off); f.write(b)
                with _BLOBS_LOCK:
                    meta["received"].add(seq); _blob_touch(meta)
                _dm(src_addr, {"event":"blob.ack","id":bid,"seq":seq})
            except Exception as e:
                _dm(src_addr, {"event":"blob.error","id":bid,"message":f"write fail: {e}"})
            return

        if be == "done":
            bid = str(body.get("id") or "")
            key = _blob_key(src_addr, bid)
            with _BLOBS_LOCK: meta = _BLOBS.get(key)
            if not meta:
                _dm(src_addr, {"event":"blob.error","id":bid,"message":"unknown id"}); return
            missing = [i for i in range(meta["total"]) if i not in meta["received"]]
            if missing:
                _dm(src_addr, {"event":"blob.error","id":bid,"message":f"missing parts: {len(missing)}"}); return
            try:
                tmp = _blob_tmp_path(bid); final = _blob_path(bid); tmp.replace(final)
                sha_hex = None
                try:
                    import hashlib; sha = hashlib.sha256()
                    with open(final, "rb") as f:
                        for chunk in iter(lambda: f.read(1024*1024), b""): sha.update(chunk)
                    sha_hex = sha.hexdigest()
                except Exception: pass
                with _BLOBS_LOCK:
                    meta["done"] = True; meta["sha256"] = sha_hex; _blob_touch(meta)
                _dm(src_addr, {
                    "event":"blob.ready","id": bid,"ref": f"blob:{bid}",
                    "name": meta["name"],"mime": meta["mime"],"size": meta["size"],"sha256": sha_hex
                })
            except Exception as e:
                _dm(src_addr, {"event":"blob.error","id":bid,"message":f"finalize fail: {e}"})
            return

        if be == "cancel":
            bid = str(body.get("id") or "")
            key = _blob_key(src_addr, bid)
            with _BLOBS_LOCK: meta = _BLOBS.pop(key, None)
            try:
                if meta:
                    _blob_tmp_path(bid).unlink(missing_ok=True)
                    _blob_path(bid).unlink(missing_ok=True)
            except Exception: pass
            _dm(src_addr, {"event":"blob.ack","id":bid,"seq":-1})
            return

        _dm(src_addr, {"event":"blob.error","id":body.get("id"),"message":"unknown blob op"})
        return

    # ── Media symmetry & subscriptions ───────────────────────────────
    if ev == "media.subscribe":
        kind = (body.get("kind") or "").lower()
        if kind == "video":
            media.video_subscribe(src_addr)
        elif kind == "audio":
            media.audio_subscribe(src_addr)
        _dm(src_addr, {"event": "ctrl.info", "ts": _now_ms(), "message": f"subscribed {kind}"})
        return

    if ev == "media.unsubscribe":
        kind = (body.get("kind") or "").lower()
        if kind == "video":
            media.video_unsubscribe(src_addr)
        elif kind == "audio":
            media.audio_unsubscribe(src_addr)
        _dm(src_addr, {"event": "ctrl.info", "ts": _now_ms(), "message": f"unsubscribed {kind}"})
        return

    if ev == "media.request":
        want = (body.get("type") or body.get("kind") or "").lower()
        if want == "video":
            media.video_subscribe(src_addr)
        elif want == "audio":
            media.audio_subscribe(src_addr)
        return

    # If a peer sends us media, mirror back that same kind automatically.
    if ev == "media.video":
        # mark peer present
        peers_by_addr[src_addr] = {"lat": 0.0, "lon": 0.0, "ts": _now_ms()}
        clients.add(src_addr)
        # start sending our video to them
        media.video_subscribe(src_addr)
        return

    if ev == "media.audio":
        peers_by_addr[src_addr] = {"lat": 0.0, "lon": 0.0, "ts": _now_ms()}
        clients.add(src_addr)
        media.audio_subscribe(src_addr)
        return


    # Sessions
    if ev == "session.open":
        sid    = body.get("sid")
        model  = body.get("model")
        system = body.get("system")
        options= body.get("options") or {}
        history= body.get("history")
        replace= bool(body.get("replace", False))
        try:
            s = _open_session(src_addr, sid, model=model, system=system, default_options=options,
                              history=history, replace=replace)
            _dm(src_addr, {"event":"session.ready","sid":sid,"model":s.model,"count":len(s.messages),"ts":_now_ms()})
            _log("session.ready", f"{src_addr} sid={sid} model={s.model} count={len(s.messages)} replace={replace and bool(history)}")
        except Exception as e:
            _dm(src_addr, {"event":"ctrl.error","message":str(e),"ts":_now_ms()})
        return

    if ev == "session.seed":
        sid    = body.get("sid")
        model  = body.get("model")
        system = body.get("system")
        options= body.get("options") or {}
        history= body.get("history")
        try:
            s = _open_session(src_addr, sid, model=model, system=system, default_options=options,
                              history=history, replace=True)
            _dm(src_addr, {"event":"session.ready","sid":sid,"model":s.model,"count":len(s.messages),"ts":_now_ms()})
            _log("session.seed", f"{src_addr} sid={sid} model={s.model} count={len(s.messages)}")
        except Exception as e:
            _dm(src_addr, {"event":"ctrl.error","message":str(e),"ts":_now_ms()})
        return

    if ev == "session.reset":
        sid = body.get("sid")
        _reset_session(src_addr, sid)
        _dm(src_addr, {"event":"session.ready","sid":sid,"reset":True,"count":0,"ts":_now_ms()})
        _log("session.reset", f"{src_addr} sid={sid}")
        return

    if ev == "session.info":
        sid = body.get("sid")
        s = _get_session(src_addr, sid)
        if not s:
            _dm(src_addr, {"event":"ctrl.error","message":"session not found","ts":_now_ms()})
            return
        _dm(src_addr, {"event":"session.info","sid":sid,
                       "model":s.model,"system":s.system,
                       "messages":len(s.messages),"ts":_now_ms()})
        return

    # LLM
    if ev == "llm.request":
        api    = (body.get("api") or "chat").strip().lower()
        stream = bool(body.get("stream", False))
        sid    = body.get("sid")
        delta  = body.get("delta")
        kwargs = body.get("kwargs") or {}
        model  = (body.get("model") or "").strip() or None

        if api == "list":
            _send_models_list(src_addr, body.get("id"))
            _log("llm.list", f"{src_addr} id={body.get('id')} → models sent (stream={stream})")
            return

        if sid and delta is not None:
            s = _get_session(src_addr, sid)
            if not s:
                _dm(src_addr, {"event":"llm.error","id":body.get("id") or "req",
                               "message":"session not found","kind":"bad_request","ts":_now_ms()})
                return
            if model: s.model = model
            if not s.model:
                _dm(src_addr, {"event":"llm.error","id":body.get("id") or "req",
                               "message":"session has no model; call session.open with model","kind":"bad_request","ts":_now_ms()})
                return
            _append_user(src_addr, sid, delta)
            req_messages = _build_chat_messages(s, new_user=None)

            imgs_b64 = body.get("images") or body.get("images_b64")
            imgs_ref = body.get("images_ref")
            if (imgs_b64 or imgs_ref) and isinstance(req_messages, list) and req_messages:
                for j in range(len(req_messages) - 1, -1, -1):
                    if req_messages[j].get("role") == "user":
                        if imgs_b64: req_messages[j]["images_b64"] = imgs_b64
                        if imgs_ref: req_messages[j]["images_ref"] = imgs_ref
                        b64_ct = len(imgs_b64 or []); ref_ct = len(imgs_ref or [])
                        _log("vision.recv", f"📥 {src_addr} sid={sid} b64={b64_ct} blobs={ref_ct}")
                        break


            opts = _merge_options(s, (kwargs.get("options") or {}))
            call_kwargs = dict(kwargs)
            call_kwargs["messages"] = req_messages
            call_kwargs["options"]  = opts

            # Preserve and apply 'think' from the incoming body/kwargs
            think_flag = bool(body.get("think") or kwargs.get("think"))
            # never pass as a raw kwarg to the client
            call_kwargs.pop("think", None)
            if think_flag:
                call_kwargs.setdefault("options", {})["thinking"] = True

            def on_start():
                if stream: _start_assistant(src_addr, sid)

            def on_delta_fn(text:str):
                if text: _append_assistant_delta(src_addr, sid, text)

            def on_done_fn(final_text: Optional[str]):
                if not stream:
                    _start_assistant(src_addr, sid)
                    if final_text: _append_assistant_delta(src_addr, sid, final_text)
                _finish_assistant(src_addr, sid)

            req_body = {
                "event": "llm.request",
                "api":   api,
                "model": s.model,
                "stream": stream,
                "kwargs": call_kwargs,
                "id": body.get("id"),
                "sid": sid,
                "think": think_flag,   # ← carry to _start_llm → _normalize_think_on_body
            }
            rid = _start_llm(src_addr, req_body, on_start=on_start, on_delta=on_delta_fn, on_done=on_done_fn)

            _log("llm.start", f"{src_addr} sid={sid} id={rid} api={api} model={s.model} stream={stream} think={think_flag}")
            return
        else:
            top_msgs = body.get("messages")
            if isinstance(top_msgs, (list, tuple)):
                msgs = _sanitize_history(top_msgs)
                kw = body.get("kwargs") or {}
                kw["messages"] = msgs
                if "tools" in body and "tools" not in kw: kw["tools"] = body["tools"]
                if "tool_choice" in body and "tool_choice" not in kw: kw["tool_choice"] = body["tool_choice"]
                body["kwargs"] = kw
                body.pop("messages", None); body.pop("tools", None); body.pop("tool_choice", None)
            rid = _start_llm(src_addr, body)
            _log("llm.start", f"{src_addr} id={rid} api={api} model={model} stream={stream} (compat/messages={bool(top_msgs)})")
            return

    if ev == "llm.ack":
        _ack_llm(body); return

    if ev == "llm.cancel":
        _cancel_llm(body)
        _log("llm.cancel", f"{src_addr} id={body.get('id')}"); return

    # Legacy demo globe
    if ev == "ping":
        _dm(src_addr, {"event":"pong","ts":_now_ms()})
        _log("ping", f"{src_addr}"); return

    if ev == "join":
        st = _sanitize_state(body.get("state") or {})
        peers_by_addr[src_addr] = {"lat": st["lat"], "lon": st["lon"], "ts": _now_ms()}
        clients.add(src_addr)
        _log("join", f"{src_addr}  lat={st['lat']:.2f} lon={st['lon']:.2f}  clients={len(clients)}")
        _send_world_snapshot([src_addr]); return

    if ev == "state":
        st = _sanitize_state(body.get("state") or {})
        peers_by_addr[src_addr] = {"lat": st["lat"], "lon": st["lon"], "ts": _now_ms()}
        return

    if ev == "leave":
        peers_by_addr.pop(src_addr, None)
        clients.discard(src_addr)
        _log("leave", f"{src_addr}  clients={len(clients)}")
        _send_world_snapshot(); return

    if ev == "announce":
        peers_by_addr[src_addr] = {"lat": 0.0, "lon": 0.0, "ts": _now_ms()}
        clients.add(src_addr)
        _log("announce", f"{src_addr}")
        _send_world_snapshot([src_addr])
        # Present models like before (auto-push on announce)
        _send_models_list(src_addr, req_id=f"models:auto:{_now_ms()}")
        return

    if ev in ("frame-color", "frame-depth"):
        data = body.get("data"); size = 0
        if isinstance(data, str):
            try: size = len(base64.b64decode(data.encode("ascii"), validate=True))
            except Exception: size = len(data)
        _log(ev, f"{src_addr} bytes≈{size}"); return

    _log("dm-unknown", f"from {src_addr}  event={ev}  body={body}")

# ──────────────────────────────────────────────────────────────────────
# X. HTTP (metadata + models + bootstrap)
# ──────────────────────────────────────────────────────────────────────
app = Flask(__name__)
CORS(app, resources={r"/*": {"origins": "*"}})

@app.route("/")
def root():
    return jsonify(
        ok=True,
        nknAddress=state["nkn_address"],
        topicPrefix=state["topic_prefix"],
        clients=len(clients),
        peers=len(peers_by_addr),
        llmActive=len(_llm_streams),
        ollamaHost=OLLAMA_HOST,
        sessions=len(SESSIONS),
        bridgeStarts=_bridge_starts,
        readyAt=_ready_at,
        lastHeartbeat=_last_hb,
    )

# --- Bootstrap oracle: provide rotating seedWsAddr + ICE servers ---
_BOOT_WS_SEEDS = [
    "wss://66-113-14-95.ipv4.nknlabs.io:30004",
    "wss://3-137-144-60.ipv4.nknlabs.io:30004",
    "wss://144-202-102-11.ipv4.nknlabs.io:30004",
    # add more here...
]
_boot_idx = 0
_boot_lock = threading.Lock()

def _rotate_ws_seeds(k=6):
    global _boot_idx
    with _boot_lock:
        if not _BOOT_WS_SEEDS:
            return []
        out = []
        n = len(_BOOT_WS_SEEDS)
        for i in range(min(k, n)):
            out.append(_BOOT_WS_SEEDS[(_boot_idx + i) % n])
        _boot_idx = (_boot_idx + 1) % n
        return out

_DEFAULT_ICE = (
    {
        "iceServers": [
            {"urls": "stun:stun.l.google.com:19302"},
            {"urls": "stun:global.stun.twilio.com:3478"},
            # {"urls": "turn:your.turn.server:3478", "username": "user", "credential": "pass"}
        ],
        "iceCandidatePoolSize": 2,
    }
    if not DISABLE_WEBRTC
    else {"iceServers": [], "iceCandidatePoolSize": 0}
)
@app.route("/media/subscribe")
def http_media_sub():
    kind = (request.args.get("kind") or "video").lower()
    peer = request.args.get("peer")
    if not peer:
        return jsonify(ok=False, error="peer required"), 400
    if kind == "video":
        media.video_subscribe(peer)
    elif kind == "audio":
        media.audio_subscribe(peer)
    else:
        return jsonify(ok=False, error="kind must be video|audio"), 400
    return jsonify(ok=True)

@app.route("/media/unsubscribe")
def http_media_unsub():
    kind = (request.args.get("kind") or "video").lower()
    peer = request.args.get("peer")
    if not peer:
        return jsonify(ok=False, error="peer required"), 400
    if kind == "video":
        media.video_unsubscribe(peer)
    elif kind == "audio":
        media.audio_unsubscribe(peer)
    else:
        return jsonify(ok=False, error="kind must be video|audio"), 400
    return jsonify(ok=True)

@app.route("/bootstrap")
def bootstrap():
    try:
        k = int(request.args.get("k", "6"))
        if k < 2: k = 2
        if k > 16: k = 16
    except Exception:
        k = 6
    seeds = _rotate_ws_seeds(k)
    policy = "websocket-only" if DISABLE_WEBRTC else "auto"
    payload = {
        "ok": True,
        "nknAddress": state.get("nkn_address"),
        "topicPrefix": state.get("topic_prefix"),
        "seeds_ws": seeds,
        "seedWsAddr": seeds,
        "wsOnly": (policy == "websocket-only"),
        "rtc": _DEFAULT_ICE,
        "retry": {
            "reconnectIntervalMin": 1000,
            "reconnectIntervalMax": 10000,
            "wsConnHeartbeatTimeout": 120000,
            "connectTimeoutMs": 15000
        },
        "ts": _now_ms()
    }
    return jsonify(payload)

@app.route("/models")
def models():
    try:
        data = _ollama_list()
        return jsonify(ok=True, host=OLLAMA_HOST, **data)
    except Exception as e:
        return jsonify(ok=False, error=str(e), host=OLLAMA_HOST), 500


# ──────────────────────────────────────────────────────────────────────
# XI.a. Camera QR scanner (OpenCV) + MJPEG relay + peer connect
# ──────────────────────────────────────────────────────────────────────
try:
    import cv2
except Exception:
    cv2 = None

import threading as _thr
from collections import deque

CAM_DISABLED = str(os.environ.get("DISABLE_CAMERA", "0")).lower() in ("1","true","yes","on")
CAM_INDEX    = int(os.environ.get("CAMERA_DEVICE", "0"))
CAM_W        = int(os.environ.get("CAMERA_WIDTH", "1280"))
CAM_H        = int(os.environ.get("CAMERA_HEIGHT","720"))
CAM_FPS      = int(os.environ.get("CAMERA_FPS", "30"))

class QRCameraScanner:
    """Background camera reader with QR detection + last-scan state."""
    def __init__(self, index=0, width=1280, height=720, fps=30):
        self.index = index
        self.w, self.h, self.fps = width, height, fps
        self.running = False
        self.lock = _thr.RLock()
        self._t = None
        self.cap = None
        self.detector = None
        self.frame = None        # latest BGR frame with annotations
        self.last_text = None
        self.last_bbox = None    # np.ndarray of 4 points
        self.last_ok_ts = 0.0
        self._frame_q = deque(maxlen=2)  # tiny buffer for MJPEG streamers

    def start(self):
        if CAM_DISABLED or cv2 is None:
            return False
        with self.lock:
            if self.running:
                return True
            self.detector = cv2.QRCodeDetector()
            # CAP_DSHOW helps Windows pick the device quickly; 0 for others
            backend = cv2.CAP_DSHOW if os.name == "nt" else 0
            self.cap = cv2.VideoCapture(self.index, backend)
            self.cap.set(cv2.CAP_PROP_FRAME_WIDTH, self.w)
            self.cap.set(cv2.CAP_PROP_FRAME_HEIGHT,self.h)
            self.cap.set(cv2.CAP_PROP_FPS, self.fps)
            self.running = True
            self._t = _thr.Thread(target=self._loop, daemon=True)
            self._t.start()
            return True

    def stop(self):
        with self.lock:
            self.running = False
        if self._t:
            try: self._t.join(timeout=1.0)
            except Exception: pass
        if self.cap:
            try: self.cap.release()
            except Exception: pass
        self.cap = None
        self._t = None

    def _draw_box(self, img, pts, color_ok):
        try:
            pts = pts.astype(int).reshape((-1,1,2))
            cv2.polylines(img, [pts], True, (0,255,0) if color_ok else (0,0,255), 2)
        except Exception:
            pass

    def _loop(self):
        import time
        ok_color_ms = 1200  # box stays green for ~1.2s after successful decode
        while True:
            with self.lock:
                if not self.running:
                    break
            if not (self.cap and self.cap.isOpened()):
                time.sleep(0.05)
                continue
            ret, frame = self.cap.read()
            if not ret:
                time.sleep(0.01)
                continue

            text, bbox = None, None
            try:
                # OpenCV QR decode
                txt, pts, _ = self.detector.detectAndDecode(frame)
                if txt:
                    text = txt.strip()
                if pts is not None and len(pts) >= 4:
                    bbox = pts
            except Exception:
                pass

            now = time.time()
            color_ok = False
            if text:
                # Successful scan
                with self.lock:
                    self.last_text = text
                    self.last_bbox = bbox
                    self.last_ok_ts = now
                color_ok = True
                # Attempt peer connect if it looks like an NKN addr or bootstrap URL
                try:
                    self._maybe_connect_peer(text)
                except Exception as e:
                    _log("qr.connect.err", str(e))
            else:
                with self.lock:
                    color_ok = (now - self.last_ok_ts) < (ok_color_ms / 1000.0)
                    bbox = bbox or self.last_bbox

            # annotate
            annotated = frame.copy()
            if bbox is not None:
                self._draw_box(annotated, bbox, color_ok)
            label = f"QR: {'OK' if color_ok else '…'}"
            try:
                cv2.putText(annotated, label, (12, 28), cv2.FONT_HERSHEY_SIMPLEX, 0.8, (0,255,0) if color_ok else (0,0,255), 2, cv2.LINE_AA)
            except Exception:
                pass

            with self.lock:
                self.frame = annotated
                if len(self._frame_q) == self._frame_q.maxlen:
                    self._frame_q.popleft()
                self._frame_q.append(annotated)

        # cleanup
        with self.lock:
            self.frame = None

    def get_frame(self):
        with self.lock:
            if self._frame_q:
                return self._frame_q[-1]
            return self.frame

    def status(self):
        with self.lock:
            return {
                "running": self.running,
                "width": self.w, "height": self.h, "fps": self.fps,
                "lastText": self.last_text,
                "lastOkTs": self.last_ok_ts,
            }

    def _maybe_connect_peer(self, text: str):
        """
        Accept strings like:
          - "<prefix>.<address>"  (preferred)
          - "<prefix>:<address>"
          - "<prefix>/<address>"
          - raw "<address>"
        Make it appear as a peer and ping it.
        """
        t = (text or "").strip()

        # >>> CHANGE: extract "<address>" from "<prefix>[.:/]<address>"
        addr = t
        for sep in (".", ":", "/"):
            if sep in t:
                left, sep_, right = t.partition(sep)
                # Left part is a "prefix" we don't care about; take the right side as address
                if left and right and len(right) > 3:
                    addr = right.strip()
                break

        # Very light sanity
        if not addr or " " in addr or "/" in addr:
            return

        # >>> ADD: Make it appear locally as a peer
        try:
            peers_by_addr[addr] = {"lat": 0.0, "lon": 0.0, "ts": _now_ms()}
            clients.add(addr)
        except Exception:
            pass

        # Ping so the remote can list us too
        _dm(addr, {"event": "ctrl.ping", "id": "qrscan", "ts": _now_ms()})

scanner = QRCameraScanner(index=CAM_INDEX, width=CAM_W, height=CAM_H, fps=CAM_FPS)

# Ensure camera gets released on interpreter exit as a safety net
atexit.register(lambda: scanner.stop())

# ──────────────────────────────────────────────────────────────────────
# XI.b. HTTP: QR image, camera start/stop/status, MJPEG relay, pair page
# ──────────────────────────────────────────────────────────────────────
def _qr_png_bytes(text: str, box_size=10, border=2):
    import qrcode
    qr = qrcode.QRCode(border=border, box_size=box_size)
    qr.add_data(text); qr.make(fit=True)
    img = qr.make_image(fill_color="black", back_color="white")
    buf = io.BytesIO()
    img.save(buf, format="PNG")
    buf.seek(0)
    return buf

@app.route("/qr.png")
@app.route("/qr.png")
def qr_png():
    """
    Render a QR as PNG. mode=addr | bootstrap (default=addr)
    """
    mode = (request.args.get("mode") or "addr").lower()
    if mode == "bootstrap":
        host = request.host.split(":")[0] or "localhost"
        url  = f"http://{host}:{state.get('http_port')}/bootstrap"
        buf = _qr_png_bytes(url)
    else:
        addr   = state.get("nkn_address") or "(connecting)"
        prefix = state.get("topic_prefix") or "client"
        # >>> CHANGE: no nkn: scheme — raw "<prefix>.<address>"
        buf = _qr_png_bytes(f"{prefix}.{addr}")
    return send_file(buf, mimetype="image/png")


@app.route("/camera/start", methods=["POST","GET"])
def camera_start():
    if CAM_DISABLED or cv2 is None:
        return jsonify(ok=False, error="camera disabled or OpenCV not available"), 400
    ok = scanner.start()
    return jsonify(ok=bool(ok), status=scanner.status())

@app.route("/camera/stop", methods=["POST","GET"])
def camera_stop():
    scanner.stop()
    return jsonify(ok=True, status=scanner.status())

@app.route("/camera/status")
def camera_status():
    return jsonify(ok=True, status=scanner.status())

def _encode_jpeg(bgr):
    # encode BGR → JPEG
    try:
        ret, buf = cv2.imencode(".jpg", bgr, [int(cv2.IMWRITE_JPEG_QUALITY), 80])
        if not ret:
            return None
        return buf.tobytes()
    except Exception:
        return None

@app.route("/camera/stream.mjpg")
def camera_stream():
    """
    Multipart MJPEG stream with QR bbox overlay.
    """
    if CAM_DISABLED or cv2 is None:
        return jsonify(ok=False, error="camera disabled or OpenCV not available"), 400
    if not scanner.running:
        scanner.start()

    def gen():
        boundary = b"--frame"
        while True:
            frame = scanner.get_frame()
            if frame is None:
                eventlet.sleep(0.02)
                continue
            jpg = _encode_jpeg(frame)
            if jpg is None:
                eventlet.sleep(0.02)
                continue
            yield boundary + b"\r\nContent-Type: image/jpeg\r\nContent-Length: " + str(len(jpg)).encode("ascii") + b"\r\n\r\n" + jpg + b"\r\n"
            eventlet.sleep(1.0 / max(1, scanner.fps))

    return Response(gen(), mimetype="multipart/x-mixed-replace; boundary=frame")

@app.route("/pair")
def pair_page():
    """
    Tiny helper page that shows:
      - Your QR (NKN address by default)
      - Live camera stream with detection box
    """
    mode = request.args.get("mode","addr")
    return r"""
<!doctype html>
<html>
<head>
  <meta charset="utf-8" />
  <title>NKN Pair</title>
  <style>
    body {{ font-family: system-ui, sans-serif; margin: 0; padding: 16px; background:#0b0b0c; color:#f2f2f2; }}
    .row {{ display:flex; gap:24px; align-items:flex-start; }}
    .card {{ background:#161618; border-radius:16px; padding:16px; box-shadow: 0 8px 24px rgba(0,0,0,0.35); }}
    img, video {{ border-radius:12px; max-width:100%; height:auto; }}
    h2 {{ margin: 8px 0 12px; }}
    .hint {{ opacity:0.7; font-size:0.9rem; }}
    .qr {{ width: 320px; height: 320px; background:#fff; display:flex; align-items:center; justify-content:center; }}
  </style>
</head>
<body>
  <h1>NKN Pairing</h1>
  <div class="row">
    <div class="card">
      <h2>Your QR</h2>
      <div class="qr">
        <img src="/qr.png?mode={mode}" alt="QR" />
      </div>
      <div class="hint">Scan this from the other device.</div>
    </div>
    <div class="card">
      <h2>Camera (QR detect)</h2>
      <img src="/camera/stream.mjpg" alt="camera stream" />
      <div class="hint">Box turns green when a QR is successfully decoded. On success we send <code>ctrl.ping</code> to the scanned peer.</div>
    </div>
  </div>
  <script>
    fetch('/camera/start').catch(()=>{});
  </script>
</body>
</html>
    """
# ──────────────────────────────────────────────────────────────────────
# XI.c. Media hub — symmetrical video/audio send on demand
# ──────────────────────────────────────────────────────────────────────
import base64 as _b64x
import struct as _struct
import threading as _thx

VIDEO_TX_FPS   = int(os.environ.get("VIDEO_TX_FPS", "6"))      # send ~6 fps
VIDEO_MAX_W    = int(os.environ.get("VIDEO_MAX_W", "640"))     # resize width
VIDEO_JPEG_Q   = int(os.environ.get("VIDEO_JPEG_Q", "65"))     # JPEG quality

AUDIO_SR       = int(os.environ.get("AUDIO_SR", "16000"))      # Hz
AUDIO_CH       = int(os.environ.get("AUDIO_CH", "1"))
AUDIO_BLOCK_MS = int(os.environ.get("AUDIO_BLOCK_MS", "200"))  # 200ms per packet

try:
    import sounddevice as sd
    import numpy as np
except Exception:
    sd = None
    np = None

class AudioCapture:
    def __init__(self, sr=AUDIO_SR, ch=AUDIO_CH, block_ms=AUDIO_BLOCK_MS):
        self.sr = sr; self.ch = ch; self.block_ms = block_ms
        self.blocksize = max(1, int(self.sr * self.block_ms / 1000))
        self.q = deque(maxlen=32)
        self.running = False
        self._stream = None
        self._lock = _thr.RLock()

    def start(self):
        if sd is None or np is None:
            return False
        with self._lock:
            if self.running:
                return True
            def _cb(indata, frames, time_info, status):
                if status:
                    pass
                try:
                    b = indata.astype(np.int16).tobytes()
                    if len(self.q) == self.q.maxlen:
                        self.q.popleft()
                    self.q.append(b)
                except Exception:
                    pass
            self._stream = sd.InputStream(
                samplerate=self.sr, channels=self.ch, dtype="int16",
                blocksize=self.blocksize, callback=_cb
            )
            self._stream.start()
            self.running = True
            return True

    def stop(self):
        with self._lock:
            self.running = False
            try:
                if self._stream:
                    self._stream.stop(); self._stream.close()
            except Exception:
                pass
            self._stream = None
            self.q.clear()

    def read(self):
        with self._lock:
            if not self.q:
                return None
            return self.q.popleft()

class MediaHub:
    def __init__(self, camera: QRCameraScanner):
        self.cam = camera
        self.video_subs = set()
        self.audio_subs = set()
        self._v_thr = None
        self._a_thr = None
        self._v_run = False
        self._a_run = False
        self.audio = AudioCapture()

    def _ensure_video_loop(self):
        if self._v_run:
            return
        self._v_run = True
        def _loop():
            try:
                # always have camera running if someone wants video
                if not self.cam.running:
                    self.cam.start()
                while self._v_run:
                    if not self.video_subs:
                        eventlet.sleep(0.05)
                        continue
                    frame = self.cam.get_frame()
                    if frame is None:
                        eventlet.sleep(0.02)
                        continue
                    # Resize for bitrate safety
                    h, w = frame.shape[:2]
                    if w > VIDEO_MAX_W:
                        new_w = VIDEO_MAX_W
                        new_h = int(h * (new_w / float(w)))
                        frame = cv2.resize(frame, (new_w, new_h), interpolation=cv2.INTER_AREA)
                        h, w = new_h, new_w
                    ok, jpg = cv2.imencode(".jpg", frame, [int(cv2.IMWRITE_JPEG_QUALITY), VIDEO_JPEG_Q])
                    if not ok:
                        eventlet.sleep(0.01)
                        continue
                    payload = {
                        "event": "media.video",
                        "w": int(w), "h": int(h),
                        "fps": VIDEO_TX_FPS,
                        "jpeg_b64": _b64x.b64encode(jpg.tobytes()).decode("ascii"),
                        "ts": _now_ms()
                    }
                    subs = list(self.video_subs)
                    for peer in subs:
                        _dm(peer, payload)
                    eventlet.sleep(max(0.0, 1.0 / max(1, VIDEO_TX_FPS)))
            finally:
                pass
        self._v_thr = _thx.Thread(target=_loop, daemon=True)
        self._v_thr.start()

    def _ensure_audio_loop(self):
        if self._a_run:
            return
        self._a_run = True
        def _loop():
            try:
                if sd is not None and np is not None:
                    self.audio.start()
                seq = 0
                while self._a_run:
                    if not self.audio_subs:
                        eventlet.sleep(0.05)
                        continue
                    block = self.audio.read()
                    if block is None:
                        eventlet.sleep(self.audio.block_ms / 1000.0)
                        continue
                    seq += 1
                    payload = {
                        "event": "media.audio",
                        "sr": self.audio.sr, "ch": self.audio.ch,
                        "fmt": "s16le",
                        "block_ms": self.audio.block_ms,
                        "seq": seq,
                        "pcm_b64": _b64x.b64encode(block).decode("ascii"),
                        "ts": _now_ms(),
                    }
                    for peer in list(self.audio_subs):
                        _dm(peer, payload)
            finally:
                try:
                    self.audio.stop()
                except Exception:
                    pass
        self._a_thr = _thx.Thread(target=_loop, daemon=True)
        self._a_thr.start()

    def video_subscribe(self, peer: str):
        self.video_subs.add(peer)
        self._ensure_video_loop()

    def video_unsubscribe(self, peer: str):
        self.video_subs.discard(peer)
        if not self.video_subs:
            self._v_run = False

    def audio_subscribe(self, peer: str):
        self.audio_subs.add(peer)
        self._ensure_audio_loop()

    def audio_unsubscribe(self, peer: str):
        self.audio_subs.discard(peer)
        if not self.audio_subs:
            self._a_run = False

    def stop_all(self):
        self._v_run = False
        self._a_run = False
        try: self.audio.stop()
        except Exception: pass

media = MediaHub(scanner)

# Ensure media capture stops on exit/signals too
def _shutdown_media_and_camera(*_args):
    try: media.stop_all()
    except Exception: pass
    try: scanner.stop()
    except Exception: pass

signal.signal(signal.SIGINT, _shutdown_media_and_camera)
signal.signal(signal.SIGTERM, _shutdown_media_and_camera)
atexit.register(_shutdown_media_and_camera)

# ──────────────────────────────────────────────────────────────────────
# XI. Run (with Git auto-update + self-restart)
# ──────────────────────────────────────────────────────────────────────
def _shutdown(*_):
    # Ensure camera device is released cleanly
    try: scanner.stop()
    except Exception: pass
    try: bridge.terminate()
    except Exception: pass
    os._exit(0)

signal.signal(signal.SIGINT, _shutdown)
signal.signal(signal.SIGTERM, _shutdown)

if __name__ == "__main__":
    import os, sys, time, errno, threading, subprocess, shutil
    from eventlet import wsgi

    print("→ NKN client hub running. HTTP is metadata only (no websockets).")
    _print_models_on_start()

    if state.get("nkn_address"):
        print(f"   Hub NKN address: {state['nkn_address']}")
    else:
        print("   (Waiting for NKN bridge to connect…)")

    def _bind_http(host: str = "0.0.0.0", base_port: int = None, tries: int = 50):
        """Bind to base_port or the next available. If all tried, use ephemeral."""
        if base_port is None:
            try:
                base_port = int(os.environ.get("PORT", "3000") or 3000)
            except Exception:
                base_port = 3000

        # Try base_port .. base_port+tries-1
        for i in range(max(1, tries)):
            port = base_port + i
            try:
                listener = eventlet.listen((host, port))
                return listener, port
            except OSError as e:
                # EADDRINUSE (Linux=98, macOS=48, Windows=10048). Keep scanning.
                if getattr(e, "errno", None) in (errno.EADDRINUSE, 48, 98, 10048):
                    continue
                # Permission denied or other fatal errors -> re-raise.
                raise

        # Fallback: ephemeral port
        listener = eventlet.listen((host, 0))
        port = listener.getsockname()[1]
        return listener, port

    # ── Git auto-update watchdog ───────────────────────────────────────
    _RESTARTING = False
    _RESTART_LOCK = threading.Lock()

    def _run(cmd, cwd=None):
        """Run a command, returning (rc, stdout). Never raises."""
        try:
            out = subprocess.check_output(cmd, cwd=cwd, stderr=subprocess.STDOUT, text=True)
            return 0, (out or "").strip()
        except subprocess.CalledProcessError as e:
            return e.returncode, (e.output or "").strip()
        except FileNotFoundError:
            return 127, "not-found"

    def _repo_root():
        rc, out = _run(["git", "rev-parse", "--show-toplevel"])
        return out if rc == 0 and out else None

    def _upstream_ref():
        """Return upstream like 'origin/main' if set, else None."""
        rc, out = _run(["git", "rev-parse", "--abbrev-ref", "--symbolic-full-name", "@{u}"])
        if rc == 0 and out and out != "@{u}":
            return out
        return None

    def _head_hash(ref="HEAD"):
        rc, out = _run(["git", "rev-parse", ref])
        return out if rc == 0 and out else None

    def _schedule_restart(listener):
        """Pull latest code and re-exec the current process."""
        global _RESTARTING
        with _RESTART_LOCK:
            if _RESTARTING:
                return
            _RESTARTING = True


        print("↻ [autoupdate] Update detected; pulling latest and restarting…", flush=True)
        # Fetch + pull (prefer rebase/autostash; continue even if pull fails)
        _run(["git", "fetch", "--all", "-p"])
        rc, out = _run(["git", "pull", "--rebase", "--autostash"])
        if rc != 0:
            print(f"[autoupdate] pull failed (continuing anyway):\n{out}", flush=True)

        # Close listener to avoid port conflicts on exec, then exec the same script.
        try:
            try:
                listener.close()
            except Exception:
                pass
            time.sleep(0.2)  # small grace for accept loop
            sys.stdout.flush()
            sys.stderr.flush()
            os.execv(sys.executable, [sys.executable] + sys.argv)
        except Exception as e:
            print(f"[autoupdate] exec failed: {e}; exiting", flush=True)
            os._exit(0)

    def _git_autoupdater(listener, poll_secs=None):
        """Background thread: poll for remote changes and trigger restart."""
        if shutil.which("git") is None:
            print("[autoupdate] git not found; auto-restart disabled", flush=True)
            return
        root = _repo_root()
        if not root:
            print("[autoupdate] not a git repo; auto-restart disabled", flush=True)
            return

        poll = poll_secs or int(os.environ.get("GIT_POLL_SECS", "30") or 30)
        remote = os.environ.get("GIT_REMOTE", "origin")

        upstream = os.environ.get("GIT_UPSTREAM") or _upstream_ref()
        if not upstream:
            # Fallback: derive from current branch if no explicit upstream set
            rc, cur = _run(["git", "rev-parse", "--abbrev-ref", "HEAD"])
            branch = cur if rc == 0 else None
            if branch:
                upstream = f"{remote}/{branch}"

        print(f"[autoupdate] watching {upstream or 'HEAD'} every {poll}s", flush=True)

        while True:
            if _RESTARTING:
                return
            # Fetch just the remote we care about (faster on large repos)
            _run(["git", "fetch", remote, "-p"])

            local = _head_hash("HEAD")
            remote_hash = _head_hash(upstream) if upstream else None

            if local and remote_hash and local != remote_hash:
                print(f"[autoupdate] local {local[:7]} != remote {remote_hash[:7]}", flush=True)
                _schedule_restart(listener)
                return

            time.sleep(poll)

    # ── Start HTTP and the watchdog ─────────────────────────────────────
    listener, http_port = _bind_http()
    state["http_port"] = http_port  # optional: expose chosen port in / metadata
    print(f"   HTTP listening on http://0.0.0.0:{http_port}")

    _start_tui_if_possible(http_port)

    # Start git watchdog in a native thread (subprocess is blocking; avoid greenlets here)
    threading.Thread(target=_git_autoupdater, args=(listener,), daemon=True).start()

    # Blocking WSGI server (will be replaced by exec on update)
    wsgi.server(listener, app)
