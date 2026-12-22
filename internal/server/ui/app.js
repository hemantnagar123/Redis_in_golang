"use strict";

const $ = (id) => document.getElementById(id);
const SPANS = [["5 min", 300e3], ["1 hour", 3600e3], ["1 day", 86400e3], ["all", 0]];
const OLDER = 120;
const NEWER = 15;

let token = sessionStorage.getItem("token") || "";
let user = JSON.parse(sessionStorage.getItem("user") || "{}");
let span = null;
let timeline = null;
let stats = null;
// null means now. Otherwise {pos, at}: the last change before this moment, and the time on the clock.
let past = null;
// The log shows only changes to this key. null means all keys.
let key = null;
let rows = [];
let next = "";
let timer = 0;
let busy = false;
let offline = false;
let dragging = false;
let rest = 0;
let loading = null;
let shown = "";
let typed = [];
let typedAt = -1;

// Text always goes in with textContent, because keys and values can contain HTML.
function el(tag, props = {}, ...children) {
  const n = document.createElement(tag);
  Object.assign(n, props);
  n.append(...children);
  return n;
}

async function api(path, body, signal) {
  const opt = { headers: { Authorization: "Bearer " + token }, signal };
  if (body) {
    opt.method = "POST";
    opt.body = JSON.stringify(body);
  }
  const res = await fetch("/api/" + path, opt);
  const data = await res.json().catch(() => ({ error: "The server sent an unexpected answer." }));
  if (res.status === 401 && path !== "login") showLogin();
  if (!res.ok) throw Object.assign(new Error(data.error), { status: res.status });
  return data;
}

const query = (o) => Object.entries(o).filter(([, v]) => v !== null && v !== undefined)
  .map(([k, v]) => k + "=" + encodeURIComponent(v)).join("&");
const count = (n) => Math.round(n).toLocaleString("en-US");
const plural = (n, word) => count(n) + " " + word + (n === 1 ? "" : "s");

function bytes(n) {
  if (n < 1024) return Math.round(n) + " B";
  const units = ["KB", "MB", "GB", "TB"];
  let i = -1;
  do {
    n /= 1024;
    i++;
  } while (n >= 1024 && i < units.length - 1);
  return n.toFixed(n < 10 ? 1 : 0) + " " + units[i];
}

function duration(ms) {
  const s = Math.max(0, Math.floor(ms / 1000));
  if (s < 60) return s + " s";
  if (s < 3600) return Math.floor(s / 60) + " min " + (s % 60) + " s";
  if (s < 86400) return Math.floor(s / 3600) + " h " + Math.floor((s % 3600) / 60) + " min";
  return Math.floor(s / 86400) + " d " + Math.floor((s % 86400) / 3600) + " h";
}

const clock = (ms) => new Date(ms).toLocaleTimeString("en-GB");
const day = (ms) => new Date(ms).toLocaleDateString("en-GB", { day: "numeric", month: "short" });
const isToday = (ms) => new Date(ms).toDateString() === new Date().toDateString();
const moment = (ms) => (isToday(ms) ? "" : day(ms) + " ") + clock(ms);

// Login

function showLogin() {
  clearInterval(timer);
  token = "";
  sessionStorage.removeItem("token");
  $("app").hidden = true;
  $("login").hidden = false;
  $("password").focus();
}

async function login(name, password) {
  const r = await api("login", { user: name, password });
  token = r.token;
  user = { name: r.user, readOnly: r.readOnly, password: password !== "" };
  sessionStorage.setItem("token", token);
  sessionStorage.setItem("user", JSON.stringify(user));
  showApp();
}

function showApp() {
  $("login").hidden = true;
  $("app").hidden = false;
  $("logout").hidden = !user.password;
  $("logout").textContent = "log out " + user.name;
  stats = null;
  clearInterval(timer);
  timer = setInterval(tick, 1000);
  goLive();
}

$("login").addEventListener("submit", async (e) => {
  e.preventDefault();
  $("login-error").textContent = "";
  try {
    await login($("user").value.trim(), $("password").value);
    $("password").value = "";
  } catch (err) {
    $("login-error").textContent = err.message;
  }
});

$("logout").addEventListener("click", async () => {
  await api("logout", {}).catch(() => {});
  showLogin();
});

// Now: everything is read again once per second.

async function tick() {
  showTop();
  if (busy || document.hidden) return;
  busy = true;
  try {
    const s = await api("stats");
    s.at = performance.now();
    s.ops = stats && s.commands >= stats.commands ? (s.commands - stats.commands) / ((s.at - stats.at) / 1000) : 0;
    stats = s;
    offline = false;
    if (!past) await Promise.all([loadTimeline(), loadLog(), loadKeys(), loadDetail()]);
  } catch (err) {
    if (err.status !== 401) offline = true;
  } finally {
    busy = false;
  }
  showTop();
}

function showTop() {
  const ms = past ? past.at : Date.now();
  document.body.classList.toggle("past", !!past);
  $("clock").textContent = clock(ms);
  $("live").hidden = !past;
  const ago = (isToday(ms) ? "" : day(ms) + ", ") + duration(Date.now() - ms) + " ago";
  $("moment").textContent = !past ? "now" : past.pos === "start" ? "oldest data in the log" : ago;
  $("line").disabled = $("run-button").disabled = !!past;
  $("line").placeholder = past ? "go back to now to run a command" : "SET name ana EX 60";
  const bad = (text) => el("span", { className: "error", textContent: text });
  if (offline) {
    $("facts").replaceChildren(bad("server not reachable, trying again"));
    $("facts2").textContent = "";
    return;
  }
  const s = stats;
  if (!s) return;
  $("facts").textContent = `${s.isReplica ? "replica" : "master"} ${s.addr}, ${plural(s.clients, "client")}, ${plural(Math.round(s.ops), "command")} per second`;
  const copies = !s.isReplica ? (s.replicas.length ? plural(s.replicas.length, "replica") : "no replica")
    : s.linkUp ? "follows " + s.master.replace(/\s+/, ":") : bad("master not reachable");
  const log = !s.aof ? bad("not saved to disk") : s.aofFailed ? bad("disk error, writes are refused")
    : "log " + bytes(timeline ? timeline.bytes : s.aofSize);
  $("facts2").replaceChildren(`${plural(s.keys, "key")}, ${bytes(s.memory)}${s.maxMemory ? " of " + bytes(s.maxMemory) : ""}, `, copies, ", ", log);
}

// Timeline

async function loadTimeline() {
  if (!stats.aof) {
    $("timeline").hidden = true;
    return;
  }
  if (span === null) {
    // A young server would show an almost empty hour, so it starts with everything.
    const t = await api("history?span=0");
    span = t.to - t.first < 3600e3 ? 0 : 3600e3;
  }
  const t = await api("history?" + query({ span }));
  if (past) return;
  timeline = t;
  drawTimeline();
}

$("spans").append(...SPANS.map(([text, ms]) => {
  const b = el("button", { type: "button", textContent: text });
  b.dataset.ms = ms;
  b.addEventListener("click", async () => {
    span = ms;
    timeline = await api("history?" + query({ span })).catch(() => timeline);
    drawTimeline();
  });
  return b;
}));

function svg(tag, attrs) {
  const n = document.createElementNS("http://www.w3.org/2000/svg", tag);
  for (const k in attrs) n.setAttribute(k, attrs[k]);
  return n;
}

const track = $("track");
const trackX = (e) => e.clientX - track.getBoundingClientRect().left;
const timeAt = (x) => timeline.from + Math.max(0, Math.min(1, x / track.clientWidth)) * (timeline.to - timeline.from);

// hover is the position of the pointer, if it is over the track.
function drawTimeline(hover) {
  const t = timeline;
  if (!t) return;
  const w = track.clientWidth, h = track.clientHeight;
  const g = svg("svg", { viewBox: `0 0 ${w} ${h}`, "aria-hidden": "true" });
  // A square root scale, so that single changes stay visible next to a burst.
  const top = Math.sqrt(Math.max(...t.steps, 1));
  const step = w / t.steps.length;
  const headX = past ? ((past.at - t.from) / (t.to - t.from)) * w : w;
  const path = { bars: "", later: "" };
  t.steps.forEach((n, i) => {
    if (!n) return;
    const high = Math.max(2, (Math.sqrt(n) / top) * (h - 12)).toFixed(1);
    path[i * step <= headX ? "bars" : "later"] += `M${(i * step).toFixed(1)} ${h - 1}v-${high}h${Math.max(1, step - 1).toFixed(1)}v${high}z`;
  });
  const x = Math.max(6, Math.min(w - 6, headX));
  g.append(svg("line", { class: "base", x1: 0, x2: w, y1: h - 0.5, y2: h - 0.5 }),
    svg("path", { class: "bars", d: path.bars }), svg("path", { class: "later", d: path.later }),
    svg("path", { class: "head", d: `M${x - 1} 0h2v${h}h-2zM${x - 6} 0h12l-6 9z` }));
  track.replaceChildren(g);
  if (hover !== undefined) {
    g.append(svg("line", { class: "ghost", x1: hover, x2: hover, y1: 0, y2: h }));
    const n = t.steps[Math.max(0, Math.min(t.steps.length - 1, Math.floor(hover / step)))];
    const tip = el("span", { className: "tip", textContent: `${moment(timeAt(hover))}  ${plural(n, "change")}` });
    track.append(tip);
    tip.style.left = Math.max(0, Math.min(w - tip.offsetWidth, hover - tip.offsetWidth / 2)) + "px";
  }
  track.setAttribute("aria-valuemin", Math.round(t.from));
  track.setAttribute("aria-valuemax", Math.round(t.to));
  track.setAttribute("aria-valuenow", Math.round(past ? past.at : t.to));
  track.setAttribute("aria-valuetext", past ? moment(past.at) : "now");
  $("from").textContent = moment(t.from);
  $("to").textContent = past ? moment(t.to) : "now";
  for (const b of $("spans").children) b.setAttribute("aria-pressed", String(+b.dataset.ms === span));
}

track.addEventListener("pointerdown", (e) => {
  if (!timeline || e.button !== 0) return;
  track.setPointerCapture(e.pointerId);
  dragging = true;
  drag(e);
});
track.addEventListener("pointermove", (e) => (dragging ? drag(e) : drawTimeline(trackX(e))));
track.addEventListener("pointerup", () => (dragging = false));
track.addEventListener("pointercancel", () => (dragging = false));
track.addEventListener("pointerleave", () => drawTimeline());
addEventListener("resize", () => drawTimeline());

// While dragging, the clock moves at once. The data follows when the pointer rests for a moment.
function drag(e) {
  const x = trackX(e);
  clearTimeout(rest);
  if (x >= track.clientWidth - 2) {
    if (past) goLive();
    return;
  }
  past = { pos: past ? past.pos : "", at: Math.round(timeAt(x)) };
  showTop();
  drawTimeline();
  rest = setTimeout(() => goTo({ at: past.at }), 90);
}

// Moving in time

async function goTo(where) {
  if (loading) loading.abort();
  const mine = (loading = new AbortController());
  // With a big log this can take some seconds.
  const slow = setTimeout(() => ($("log-note").textContent = "rebuilding the data"), 300);
  try {
    const r = await api("log?" + query({ ...where, older: OLDER, newer: NEWER, key }), null, mine.signal);
    past = { pos: r.pos, at: where.at || r.time || timeline.from };
    rows = r.rows;
    next = r.next;
    showTop();
    drawTimeline();
    drawLog();
    $("log").querySelector("[aria-current=true]")?.scrollIntoView({ block: "nearest" });
    await loadDetail(mine.signal);
    await loadKeys(mine.signal);
    $("log-note").textContent = hint();
  } catch (err) {
    if (err.name === "AbortError" || err.status === 401) return;
    $("log-note").textContent = err.message || "Could not load this moment.";
  } finally {
    clearTimeout(slow);
  }
}

function goLive() {
  if (loading) loading.abort();
  clearTimeout(rest);
  past = null;
  shown = "";
  rows = [];
  $("log").scrollTop = 0;
  busy = false;
  tick();
}
$("live").addEventListener("click", goLive);

function comparePos(a, b) {
  if (a === b) return 0;
  if (a === "start" || b === "start") return a === "start" ? -1 : 1;
  const [x, y] = [a.split("-").map(Number), b.split("-").map(Number)];
  return x[0] - y[0] || x[1] - y[1];
}

// Goes to the change before this moment (1) or after it (-1).
function stepBy(dir) {
  if (!past) {
    if (dir > 0 && rows.length) goTo({ pos: rows[0].pos });
    return;
  }
  let i = rows.findIndex((r) => comparePos(r.pos, past.pos) <= 0);
  if (i < 0) i = rows.length;
  if (dir > 0 && rows[i]?.pos === past.pos) i++;
  if (dir < 0) i--;
  if (i < 0) goLive();
  else if (rows[i]) goTo({ pos: rows[i].pos });
}

addEventListener("keydown", (e) => {
  if ($("app").hidden || e.ctrlKey || e.metaKey || e.altKey) return;
  if (e.key === "Escape" && past) goLive();
  if (e.target.tagName === "INPUT" || (e.key !== "ArrowLeft" && e.key !== "ArrowRight")) return;
  e.preventDefault();
  stepBy(e.key === "ArrowLeft" ? 1 : -1);
});

// Log of changes

async function loadLog() {
  if (!stats.aof) {
    $("log").replaceChildren(el("p", { textContent: "The disk log is off, so there is no history. Start the server without --appendonly=false to turn it on." }));
    return;
  }
  // Do not move the rows while somebody wants to click one.
  const paused = rows.length > 0 && ($("log").matches(":hover") || $("log").scrollTop > 0);
  $("log-note").textContent = paused ? "paused" : "";
  if (paused) return;
  const r = await api("log?" + query({ older: OLDER, key }));
  if (past) return;
  rows = r.rows;
  next = r.next;
  drawLog();
}

const REMOVES = /^(DEL|LPOP|RPOP|ZREM|XDEL|XTRIM|XGROUP DESTROY|XGROUP DELCONSUMER)$/;

const hint = () => (matchMedia("(hover: hover)").matches ? "← → step, Esc now" : "");

function drawLog() {
  $("log-title").textContent = key === null ? "Changes" : "Changes to " + key;
  $("all").hidden = key === null;
  if (past) $("log-note").textContent = hint();
  let lastTime = "";
  const list = rows.map((r) => {
    // A time that repeats is only shown once.
    const time = r.time ? clock(r.time) : "earlier";
    const b = el("button", { type: "button", className: "row", title: r.time ? moment(r.time) : "" },
      el("span", { className: "dim", textContent: time === lastTime ? "" : time }),
      el("span", { className: REMOVES.test(r.name) ? "name gone" : "name", textContent: r.name }),
      el("span", { textContent: r.key }),
      el("span", { className: "rest dim", textContent: r.rest }));
    lastTime = time;
    b.dataset.pos = r.pos;
    if (past && r.pos === past.pos) b.setAttribute("aria-current", "true");
    if (past && comparePos(r.pos, past.pos) > 0) b.classList.add("later");
    return b;
  });
  if (!rows.length) {
    list.push(el("p", { textContent: key !== null ? "No change to this key was found here." : past ? "No changes before this moment."
      : "No changes yet. Run a command below, for example SET name ana" }));
  }
  if (next) {
    const more = el("button", { type: "button", className: "more", textContent: "Show older changes" });
    more.addEventListener("click", showOlder);
    list.push(more);
  }
  $("log").replaceChildren(...list);
}

async function showOlder() {
  const top = $("log").scrollTop;
  const r = await api("log?" + query({ before: next, older: 200, key })).catch(() => null);
  if (!r) return;
  rows = [...rows, ...r.rows];
  next = r.next;
  drawLog();
  // At least 1, so that the list does not jump back to the newest changes.
  $("log").scrollTop = Math.max(1, top);
}

$("log").addEventListener("click", (e) => {
  const row = e.target.closest("[data-pos]");
  if (row) goTo({ pos: row.dataset.pos });
});

// Keys

async function loadKeys(signal) {
  const match = $("match").value;
  const when = past ? past.pos : null;
  const r = await api((past ? "then?" : "keys?") + query({ pos: when, match }), null, signal);
  if (match !== $("match").value || when !== (past ? past.pos : null)) return;
  $("key-count").textContent = r.more ? `${count(r.keys.length)} of ${count(r.total)}` : count(r.keys.length);
  const list = r.keys.map((k) => {
    // In the past, ttl is the exact time when the key ends.
    const left = k.ttl < 0 ? "" : duration(past ? k.ttl - past.at : k.ttl) + "  ";
    const b = el("button", { type: "button", className: "row", title: k.name }, el("span", { textContent: k.name }),
      el("span", { className: "dim", textContent: left + k.type }));
    b.setAttribute("aria-current", String(k.name === key));
    return b;
  });
  if (!list.length) list.push(el("p", { textContent: match ? "No key contains this text." : past ? "There were no keys." : "No keys yet." }));
  const box = $("key-list");
  const focused = box.contains(document.activeElement) ? document.activeElement.title : null;
  const top = box.scrollTop;
  box.replaceChildren(...list);
  box.scrollTop = top;
  if (focused !== null) list.find((n) => n.title === focused)?.focus({ preventScroll: true });
}

$("match").addEventListener("input", () => loadKeys().catch(() => {}));
$("key-list").addEventListener("click", (e) => {
  const row = e.target.closest(".row");
  if (row) pick(row.title === key ? null : row.title);
});
$("all").addEventListener("click", () => pick(null));

function pick(name) {
  key = name;
  shown = "";
  if (past) {
    goTo({ pos: past.pos, at: past.at });
    return;
  }
  rows = [];
  $("log").scrollTop = 0;
  Promise.all([loadLog(), loadKeys(), loadDetail()]).catch(() => {});
}

// The selected key

async function loadDetail(signal) {
  if (past) {
    const r = await api("change?" + query({ pos: past.pos, key }), null, signal);
    if (past && r.pos === past.pos) drawChange(r);
    return;
  }
  if (key === null) {
    if (shown !== "hint") {
      $("detail").replaceChildren(
        el("p", { textContent: "Click a change to see what it did." }),
        el("p", { textContent: "Click a key to see its value and only its changes." }),
        el("p", { textContent: "Drag the timeline to see all data at an earlier moment." }));
    }
    shown = "hint";
    return;
  }
  const name = key;
  let d = null;
  try {
    d = await api("key?" + query({ name }));
  } catch (err) {
    if (err.status !== 404) throw err;
  }
  if (past || name !== key) return;
  // Draw again only when the value changed, so the delete button and the scroll position stay.
  const state = JSON.stringify([name, d && [d.type, d.text, d.rows, d.groups && d.groups.map((g) => [g.name, g.waiting, g.jobs])]]);
  if (state === shown) {
    if (d) $("detail").children[1].textContent = describe(d, Date.now() + d.ttl);
    return;
  }
  shown = state;
  const title = el("h2", { textContent: name });
  if (!d) {
    $("detail").replaceChildren(title, el("p", { textContent: "This key does not exist now. Click one of its changes to see an older value and to restore it." }));
    return;
  }
  $("detail").replaceChildren(title, el("p", { textContent: describe(d, Date.now() + d.ttl) }), ...value(d),
    ...(user.readOnly || stats.isReplica ? [] : [el("div", { className: "actions" }, deleteButton(name))]));
}

function describe(d, end) {
  const size = d.type === "string" ? bytes(d.length) : plural(d.length, "item");
  return `${d.type}, ${size}, ${d.ttl < 0 ? "no time limit" : "ends at " + moment(end)}`;
}

function deleteButton(name) {
  const b = el("button", { type: "button", textContent: "Delete" });
  let sure = false;
  b.addEventListener("click", () => {
    if (sure) {
      run({ args: ["DEL", name] }, "DEL " + name);
      return;
    }
    sure = true;
    b.textContent = "Click again to delete";
    setTimeout(() => {
      sure = false;
      b.textContent = "Delete";
    }, 3000);
  });
  return b;
}

const cells = (tag, list) => el("tr", {}, ...list.map((c) => el(tag, { textContent: c })));

function value(d) {
  const out = [];
  // Groups first, because a stream can be long.
  for (const g of d.groups || []) {
    out.push(el("h3", { textContent: `Group ${g.name}: ${count(g.waiting)} waiting, ${count(g.pending)} in progress` }));
    if (g.jobs.length) {
      out.push(el("table", {}, cells("th", ["job", "worker", "taken at", "tries"]),
        ...g.jobs.map((j) => cells("td", [j.id, j.consumer, clock(j.at), j.tries]))));
    }
  }
  if (d.groups?.length) out.push(el("h3", { textContent: "Entries" }));
  if (d.type === "string") out.push(el("div", { className: "value", textContent: d.text || "(empty)" }));
  else if (d.rows.length) out.push(el("table", {}, ...d.rows.map((r) => cells("td", r))));
  if (d.type === "string" ? d.length > 8192 : d.length > d.rows.length) out.push(el("p", { textContent: "Only the first part is shown." }));
  return out;
}

const line = (cls, sign, text) => el("div", { className: cls }, el("span", { textContent: sign }), el("span", { textContent: text }));

function diff(d) {
  const text = (row) => (row[1] ? row[0] + "  " + row[1] : row[0] || "(empty)");
  return [
    ...d.removed.map((x) => line("gone", "−", text(x))),
    ...(d.moreRemoved ? [line("gone", "−", plural(d.moreRemoved, "more item"))] : []),
    ...d.added.map((x) => line("new", "+", text(x))),
    ...(d.moreAdded ? [line("new", "+", plural(d.moreAdded, "more item"))] : []),
  ];
}

// What one command did to a key: removed lines, added lines, and buttons to bring a version back.
function drawChange(r) {
  shown = "";
  if (!r.key) {
    $("detail").replaceChildren(el("p", { textContent: "This is the oldest data in the log. Click a key to see its value at this time." }));
    return;
  }
  const { before, after } = r;
  const out = [el("h2", { textContent: r.key })];
  if (!r.touched) {
    out.push(el("p", { textContent: after ? describe(after, after.ttl) : "This key did not exist at this moment." }));
    if (after) out.push(...value(after));
  } else {
    const did = !before && !after ? " did not change anything" : !before ? " created this key" : !after ? " deleted this key" : " changed this key";
    out.push(el("p", { textContent: r.row.name + did + " at " + moment(r.time) }));
    const limit = (d) => "time limit: " + (d.ttl < 0 ? "none" : moment(d.ttl));
    const lines = [...diff(r.rows), ...diff(r.jobs)];
    if (before && after && limit(before) !== limit(after)) lines.push(line("gone", "−", limit(before)), line("new", "+", limit(after)));
    if (lines.length) out.push(el("div", { className: "diff" }, ...lines));
    else if (before && after) out.push(el("p", { textContent: "The value stayed the same." }));
    if (r.rows.same && after.type !== "string") out.push(el("p", { textContent: plural(r.rows.same, "other item") + " not changed" }));
  }
  if (!user.readOnly && !stats.isReplica) {
    const buttons = [];
    if (r.touched && before) buttons.push(restoreButton(r, true, "Restore the value before"));
    if (after) buttons.push(restoreButton(r, false, r.touched ? "Restore the value after" : "Restore this value"));
    if (buttons.length) out.push(el("div", { className: "actions" }, ...buttons));
  }
  $("detail").replaceChildren(...out);
  $("detail").scrollTop = 0;
}

function restoreButton(r, before, text) {
  const b = el("button", { type: "button", textContent: text });
  b.addEventListener("click", async () => {
    b.disabled = true;
    const note = el("p", { role: "status" });
    try {
      note.textContent = (await api("restore", { pos: r.pos, key: r.key, before })).note;
      const go = el("button", { type: "button", textContent: "See it now" });
      go.addEventListener("click", () => {
        key = r.key;
        goLive();
      });
      b.parentNode.replaceWith(note, el("div", { className: "actions" }, go));
      go.focus();
    } catch (err) {
      $("detail").querySelector("p.error")?.remove();
      note.textContent = err.message;
      note.className = "error";
      b.disabled = false;
      b.parentNode.after(note);
    }
  });
  return b;
}

// Commands

function nanos(n) {
  // The Windows clock moves in steps of about half a millisecond, so a fast command can measure as 0.
  if (n === 0) return "under 1 ms";
  if (n < 1000) return "under 1 µs";
  return n < 1e6 ? Math.round(n / 1000) + " µs" : (n / 1e6).toFixed(1) + " ms";
}

// One line about the way of the command through the server.
function trace(t) {
  if (t.queued) return "Waits in the transaction until EXEC.";
  if (!t.ran) return "Refused before it ran.";
  const out = [`Ran ${t.func} (${t.file.split("/").pop()}) in ${nanos(t.nanos)}.`];
  if (!t.logged.length) out.push("Nothing changed, so nothing was logged.");
  else if (t.aof) out.push(`Logged ${bytes(t.logBytes)}: ${t.logged.join("; ")}.`);
  if (t.logged.length && t.replicas && !t.isReplica) out.push(`Sent to ${plural(t.replicas, "replica")}.`);
  return out.join(" ");
}

async function run(body, text) {
  let reply, about = "", bad;
  try {
    const t = await api("command", body);
    reply = t.reply;
    about = trace(t);
    bad = t.isError;
  } catch (err) {
    reply = err.status ? err.message : "Could not reach the server.";
    bad = true;
  }
  const hide = el("button", { type: "button", textContent: "Hide" });
  hide.addEventListener("click", () => {
    $("out").hidden = true;
    $("line").focus();
  });
  $("out").replaceChildren(el("pre", {}, el("span", { className: "dim", textContent: "> " + text + "\n" }),
    el("span", { className: bad ? "error" : "", textContent: reply })), hide, el("p", { className: "dim", textContent: about }));
  $("out").hidden = false;
  if (!past) tick();
}

$("run").addEventListener("submit", (e) => {
  e.preventDefault();
  const text = $("line").value.trim();
  if (!text) return;
  $("line").value = "";
  typed = [text, ...typed].slice(0, 50);
  typedAt = -1;
  run({ line: text }, text);
});

$("line").addEventListener("keydown", (e) => {
  if (e.key !== "ArrowUp" && e.key !== "ArrowDown") return;
  e.preventDefault();
  typedAt = Math.max(-1, Math.min(typed.length - 1, typedAt + (e.key === "ArrowUp" ? 1 : -1)));
  $("line").value = typedAt < 0 ? "" : typed[typedAt];
});

// Without a server password an empty login works, so try that first.
if (token) showApp();
else login("", "").catch(showLogin);
