// Shared sticky notes over a public MQTT relay (retained messages, one topic per note).
// No dependencies, no login. Anything received from the relay is treated as untrusted.
const RELAY = 'wss://broker.emqx.io:8084/mqtt';
const ROOM = new URLSearchParams(location.search).get('test') ? 'mtg-board-test-7f3a91c2e5' : 'mtg-board-b84e2d19c6a04f57';
const MAX_NOTES = 80, MAX_LEN = 200, COLORS = 4, W = 1200, H = 800, NW = 170, NH = 130;

const $ = id => document.getElementById(id);
const enc = new TextEncoder(), dec = new TextDecoder();
const notes = new Map();   // id -> {data, el}
let ws, ready = false, buf = new Uint8Array(0), ping, lastAdd = 0, dragging = null;

// --- minimal MQTT 3.1.1 ---
function str(s) { const b = enc.encode(s); return [b.length >> 8, b.length & 255, ...b]; }
function packet(head, body) {
  const len = []; let n = body.length;
  do { let d = n % 128; n = Math.floor(n / 128); len.push(n ? d | 128 : d); } while (n);
  return new Uint8Array([head, ...len, ...body]);
}
function send(p) { if (ws && ws.readyState === 1) ws.send(p); }
// QoS 0, retained. An empty payload removes the retained note.
function publish(id, payload) { send(packet(0x31, [...str(`${ROOM}/${id}`), ...enc.encode(payload)])); }

function onData(chunk) {
  const all = new Uint8Array(buf.length + chunk.length);
  all.set(buf); all.set(chunk, buf.length); buf = all;
  for (;;) {
    let i = 1, len = 0, mul = 1, d;
    do { if (i >= buf.length) return; d = buf[i++]; len += (d & 127) * mul; mul *= 128; } while (d & 128 && i < 5);
    if (len > 65536) { ws.close(); return; }
    if (buf.length < i + len) return;
    handle(buf[0], buf.subarray(i, i + len));
    buf = buf.slice(i + len);
  }
}

function handle(head, body) {
  const type = head >> 4;
  if (type === 2) {                       // CONNACK
    if (body[1] !== 0) return ws.close();
    send(packet(0x82, [0, 1, ...str(`${ROOM}/+`), 0]));
  } else if (type === 9) {                // SUBACK
    if (body[2] === 0x80) return ws.close();
    [...notes.keys()].forEach(remove);    // after a reconnect, reload from the relay
    ready = true; status(true);
  } else if (type === 3) {                // PUBLISH
    const tl = (body[0] << 8) | body[1];
    const id = dec.decode(body.subarray(2, 2 + tl)).slice(ROOM.length + 1);
    receive(id, body.subarray(2 + tl + ((head & 6) ? 2 : 0)));
  }
}

function connect() {
  buf = new Uint8Array(0);
  ws = new WebSocket(RELAY, 'mqtt');
  ws.binaryType = 'arraybuffer';
  ws.onopen = () => {
    const client = 'b' + Math.random().toString(36).slice(2, 14);
    send(packet(0x10, [...str('MQTT'), 4, 2, 0, 60, ...str(client)]));
    ping = setInterval(() => send(new Uint8Array([0xc0, 0])), 30000);
  };
  ws.onmessage = e => onData(new Uint8Array(e.data));
  ws.onclose = () => { ready = false; clearInterval(ping); status(false); setTimeout(connect, 3000); };
}

// --- notes ---
const clamp = (v, max) => Math.min(max, Math.max(0, Math.round(v)));
function receive(id, bytes) {
  if (!/^[a-z0-9]{6,20}$/.test(id)) return;
  if (!bytes.length) return remove(id);
  if (bytes.length > 1500) return;
  let m;
  try { m = JSON.parse(dec.decode(bytes)); } catch { return; }
  if (!m || typeof m.t !== 'string' || !m.t.trim() || !Number.isFinite(m.x) || !Number.isFinite(m.y)) return;
  const data = { t: m.t.slice(0, MAX_LEN), x: clamp(m.x, W - NW), y: clamp(m.y, H - NH), c: Number.isInteger(m.c) ? Math.abs(m.c) % COLORS : 0 };
  let n = notes.get(id);
  if (!n) {
    if (notes.size >= MAX_NOTES) return;
    n = { el: makeNote(id) }; notes.set(id, n); $('board').appendChild(n.el);
  }
  n.data = data;
  n.el.className = 'note c' + data.c;
  n.el.querySelector('p').textContent = data.t;
  if (dragging !== id) place(n.el, data.x, data.y);
  count();
}
function remove(id) {
  const n = notes.get(id);
  if (n) { n.el.remove(); notes.delete(id); count(); }
}
function place(el, x, y) { el.style.left = x + 'px'; el.style.top = y + 'px'; }

function makeNote(id) {
  const el = document.createElement('div');
  el.tabIndex = 0;
  const del = document.createElement('button');
  del.textContent = '×'; del.title = 'Delete for everyone'; del.setAttribute('aria-label', del.title);
  const p = document.createElement('p');
  el.append(del, p);
  del.onclick = () => { if (ready && confirm('Delete this note for everyone?')) publish(id, ''); };
  let start;
  el.onpointerdown = e => {
    if (e.target === del || !ready) return;
    const d = notes.get(id).data;
    start = { px: e.clientX, py: e.clientY, x: d.x, y: d.y, nx: d.x, ny: d.y };
    dragging = id; el.setPointerCapture(e.pointerId);
  };
  el.onpointermove = e => {
    if (!start) return;
    start.nx = clamp(start.x + e.clientX - start.px, W - NW);
    start.ny = clamp(start.y + e.clientY - start.py, H - NH);
    place(el, start.nx, start.ny);
  };
  el.onpointerup = el.onpointercancel = () => {
    if (!start) return;
    const n = notes.get(id), s = start;
    start = null; dragging = null;
    if (!n) return;
    place(el, n.data.x, n.data.y);   // the move shows once the relay echoes it back
    if (ready && (s.nx !== s.x || s.ny !== s.y)) publish(id, JSON.stringify({ ...n.data, x: s.nx, y: s.ny }));
  };
  el.onkeydown = e => {
    const step = { ArrowLeft: [-20, 0], ArrowRight: [20, 0], ArrowUp: [0, -20], ArrowDown: [0, 20] }[e.key];
    const n = notes.get(id);
    if (!step || !n || !ready) return;
    e.preventDefault();
    publish(id, JSON.stringify({ ...n.data, x: clamp(n.data.x + step[0], W - NW), y: clamp(n.data.y + step[1], H - NH) }));
  };
  return el;
}

function count() { $('count').textContent = `${notes.size}/${MAX_NOTES} notes`; }
function status(on) {
  $('status').textContent = on ? '● Connected to the shared relay' : '○ Not connected: the board is not being shared right now. Retrying…';
  $('status').className = on ? 'on' : 'off';
  $('add').disabled = !on;
}

$('form').onsubmit = e => {
  e.preventDefault();
  const t = $('text').value.trim().slice(0, MAX_LEN);
  if (!t || !ready) return;
  if (notes.size >= MAX_NOTES) return alert('The board is full. Delete a note first.');
  if (Date.now() - lastAdd < 1500) return;
  lastAdd = Date.now();
  const wrap = $('wrap'), k = notes.size % 6;
  const id = Math.random().toString(36).slice(2, 12).padEnd(8, '0');
  publish(id, JSON.stringify({ t, c: Number($('color').value), x: clamp(wrap.scrollLeft + 20 + k * 25, W - NW), y: clamp(wrap.scrollTop + 20 + k * 25, H - NH) }));
  $('text').value = '';
};

status(false); count(); connect();
