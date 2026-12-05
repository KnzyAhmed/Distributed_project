// Cloud P2P Image Sharing: browser simulation.
// The rules below mirror the Rust code in this repository:
//   src/bin/server.rs  RaftConfig: election timeout 4-10 s, heartbeat 2 s; only the leader accepts client work
//   src/lib.rs         load score = 0.4*cpu/100 + 0.4*connections/50 + 0.2*avg_response_ms/10000
//   src/bin/server.rs  estimated CPU = 10% per active connection (max 100%)
//   src/raft.rs        a candidate that reaches no peer promotes itself (single-server mode)
//   src/bin/stress_test.rs  clients retry up to 5 times with exponential backoff from 100 ms
//   src/directory_service.rs  users go offline after 30 s without a heartbeat; offline permission updates are queued
// Timings of message travel and image processing are illustrative.
(function () {
  'use strict';
  const NS = 'http://www.w3.org/2000/svg';
  const $ = (id) => document.getElementById(id);
  const fmt1 = (v) => (Math.round(v * 10) / 10).toFixed(1);
  const esc = (s) => String(s).replace(/[&<>"]/g, (c) => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;' }[c]));
  const PK = { hb: 'var(--pk-hb)', vote: 'var(--pk-vote)', req: 'var(--pk-req)', fwd: 'var(--pk-fwd)', res: 'var(--pk-res)', rej: 'var(--pk-rej)' };

  // ---------------------------------------------------------------- cluster
  const CFG = { hb: 2000, emin: 4000, emax: 10000, travel: 500, voteWait: 1800, procBase: 1500, procPerConn: 450,
    clientTimeout: 1800, maxRetries: 5, backoff: 100, concurrency: 3 };
  const POS = { S1: { x: 120, y: 80 }, S2: { x: 520, y: 80 }, S3: { x: 320, y: 226 }, C: { x: 320, y: 384 } };
  const IDS = ['S1', 'S2', 'S3'];
  let now, speed = 2, nodes, packets, timers, queue, inflight, counters, knownLeader, rrIndex, jobSeq;

  const rndTimeout = () => CFG.emin + Math.random() * (CFG.emax - CFG.emin);
  const node = (id) => nodes.find((n) => n.id === id);
  const cpu = (n) => Math.min(n.conns * 10, 100);
  const score = (n) => 0.4 * cpu(n) / 100 + 0.4 * n.conns / 50 + 0.2 * n.avgResp / 10000;
  const label = (id) => (id === 'C' ? 'Client' : 'Server ' + id.slice(1));

  function clog(html, lvl = 'INFO') {
    const li = document.createElement('li');
    li.innerHTML = `<span class="t">[${fmt1(now / 1000).padStart(5, '0')}s]</span><span class="lvl ${lvl}">[${lvl}]</span>${html}`;
    const ol = $('clusterLog');
    ol.prepend(li);
    while (ol.children.length > 60) ol.lastChild.remove();
  }
  const at = (delay, fn) => timers.push({ at: now + delay, fn });
  function send(from, to, type, onArrive) { packets.push({ from, to, type, t0: now, dur: CFG.travel, onArrive }); }

  function resetCluster() {
    now = 0; packets = []; timers = []; queue = []; inflight = 0; knownLeader = null; rrIndex = 0; jobSeq = 0;
    counters = { sent: 0, done: 0, retry: 0, fail: 0 };
    nodes = IDS.map((id, i) => ({ id, port: 8080 + i, up: true, role: 'follower', term: 0, votedFor: null,
      deadline: rndTimeout(), nextHb: 0, epoch: 0, conns: 0, avgResp: 0, handled: 0, votes: 0, responded: 0, electionEnd: null }));
    $('clusterLog').innerHTML = '';
    clog('3 servers start as <b>followers</b>; the first one to time out will start an election.');
    renderCrashRow(); updateCounters();
  }

  // --- Raft
  function startElection(n) {
    n.term += 1; n.role = 'candidate'; n.votedFor = n.id; n.votes = 1; n.responded = 0;
    n.electionEnd = now + CFG.voteWait; n.deadline = Infinity;
    clog(`<b>${label(n.id)}</b> timed out and starts an election for term ${n.term}.`, 'WARN');
    const term = n.term;
    nodes.filter((p) => p !== n).forEach((p) => send(n.id, p.id, 'vote', () => {
      if (!p.up) return; // no reply from a crashed server
      if (term > p.term) { p.term = term; p.votedFor = null; if (p.role !== 'follower') { p.role = 'follower'; } }
      const grant = term === p.term && (p.votedFor === null || p.votedFor === n.id);
      if (grant) { p.votedFor = n.id; p.deadline = now + rndTimeout(); }
      send(p.id, n.id, 'vote', () => {
        if (!n.up || n.role !== 'candidate' || n.term !== term) return;
        n.responded += 1;
        if (grant) n.votes += 1;
        if (n.votes >= 2) becomeLeader(n, `won ${n.votes} of 3 votes`);
      });
    }));
  }
  function becomeLeader(n, why) {
    n.role = 'leader'; n.electionEnd = null; n.deadline = Infinity; n.nextHb = now;
    clog(`<b>${label(n.id)}</b> is now <b>leader</b> for term ${n.term} (${why}).`);
  }
  function heartbeat(L) {
    L.nextHb = now + CFG.hb;
    const term = L.term;
    nodes.filter((p) => p !== L).forEach((p) => send(L.id, p.id, 'hb', () => {
      if (!p.up) return;
      if (term >= p.term) {
        if (p.role !== 'follower') clog(`<b>${label(p.id)}</b> hears leader ${label(L.id)} and steps back to follower.`);
        p.term = term; p.role = 'follower'; p.deadline = now + rndTimeout(); p.electionEnd = null;
      } else {
        const higher = p.term;
        send(p.id, L.id, 'rej', () => {
          if (L.up && L.role === 'leader' && higher > L.term) {
            L.term = higher; L.role = 'follower'; L.deadline = now + rndTimeout();
            clog(`<b>${label(L.id)}</b> sees a newer term and steps down.`);
          }
        });
      }
    }));
  }
  function crash(n) {
    n.up = false; n.role = 'down'; n.conns = 0; n.electionEnd = null; n.epoch += 1;
    clog(`<b>${label(n.id)}</b> crashed (fault injected).`, 'ERROR');
    renderCrashRow();
  }
  function restart(n) {
    n.up = true; n.role = 'follower'; n.votedFor = null; n.deadline = now + rndTimeout();
    clog(`<b>${label(n.id)}</b> restarts as a follower (its term was saved to disk).`);
    renderCrashRow();
  }

  // --- client and load balancing
  function enqueue(k) {
    for (let i = 0; i < k; i++) queue.push({ id: ++jobSeq, tries: 0 });
    counters.sent += k; updateCounters(); pump();
  }
  function pump() {
    while (inflight < CFG.concurrency && queue.length) { inflight += 1; dispatch(queue.shift()); }
  }
  function pickTarget() {
    if (knownLeader) return knownLeader;
    const id = IDS[rrIndex % 3]; rrIndex += 1; return id;
  }
  function dispatch(job) {
    const target = pickTarget();
    const t = node(target);
    send('C', target, 'req', () => {
      if (!t.up) { at(CFG.clientTimeout, () => retry(job, `${label(target)} did not answer`, true)); return; }
      if (t.role !== 'leader') {
        const hint = nodes.find((x) => x.up && x.role === 'leader');
        send(target, 'C', 'rej', () => {
          knownLeader = hint ? hint.id : null;
          retry(job, hint ? `NOT_LEADER, redirected to ${label(hint.id)}` : 'no leader yet', false);
        });
        return;
      }
      atLeader(t, job);
    });
  }
  function retry(job, reason, forgetLeader) {
    if (forgetLeader) knownLeader = null;
    job.tries += 1; counters.retry += 1;
    if (job.tries > CFG.maxRetries) {
      counters.fail += 1; inflight -= 1; updateCounters();
      clog(`Image #${job.id} <b>failed</b> after ${CFG.maxRetries} retries.`, 'ERROR'); pump(); return;
    }
    updateCounters();
    if (job.tries === 1 || job.tries === CFG.maxRetries) clog(`Image #${job.id} retry ${job.tries}: ${esc(reason)}.`, 'WARN');
    at(CFG.backoff * Math.pow(2, job.tries - 1), () => dispatch(job));
  }
  function atLeader(L, job) {
    const candidates = nodes.filter((n) => n.up);
    candidates.sort((a, b) => score(a) - score(b) || (a === L ? -1 : b === L ? 1 : 0));
    const best = candidates[0];
    const sc = score(best).toFixed(2);
    const reply = (from) => send(from, 'C', 'res', () => finish(job, from));
    if (best === L) {
      process(L, job, () => reply(L.id));
      if (job.tries === 0 && job.id % 3 === 1) clog(`${label(L.id)} keeps image #${job.id} (lowest load score ${sc}).`);
    } else {
      if (job.id % 3 === 1) clog(`Leader ${label(L.id)} delegates image #${job.id} to ${label(best.id)} (load score ${sc}).`);
      send(L.id, best.id, 'fwd', () => {
        if (!best.up) { send(L.id, 'C', 'rej', () => retry(job, `${label(best.id)} went down`, false)); return; }
        process(best, job, () => send(best.id, L.id, 'fwd', () => {
          if (!L.up) { at(CFG.clientTimeout, () => retry(job, 'leader went down before replying', true)); return; }
          reply(L.id);
        }));
      });
    }
  }
  function process(n, job, done) {
    n.conns += 1; job.at = n.id;
    const epoch = n.epoch;
    const dur = CFG.procBase + CFG.procPerConn * (n.conns - 1);
    at(dur, () => {
      if (!n.up || n.epoch !== epoch || job.at !== n.id) {
        if (job.at === n.id) { job.at = null; at(CFG.clientTimeout, () => retry(job, `${label(n.id)} crashed while processing`, true)); }
        return;
      }
      n.conns = Math.max(0, n.conns - 1); n.handled += 1; job.at = null;
      n.avgResp = n.avgResp ? 0.7 * n.avgResp + 0.3 * dur : dur;
      done();
    });
  }
  function finish(job) { counters.done += 1; inflight -= 1; updateCounters(); pump(); }

  // --- loop
  function step(dt) {
    now += dt;
    for (const n of nodes) {
      if (!n.up) continue;
      if (n.role === 'leader' && now >= n.nextHb) heartbeat(n);
      if ((n.role === 'follower' || n.role === 'candidate') && now >= n.deadline) startElection(n);
      if (n.role === 'candidate' && n.electionEnd !== null && now >= n.electionEnd) {
        n.electionEnd = null;
        if (n.responded === 0) becomeLeader(n, 'no other server reachable, so it leads alone');
        else { n.deadline = now + rndTimeout(); clog(`${label(n.id)} did not get a majority; it will retry.`, 'WARN'); }
      }
    }
    const due = packets.filter((p) => now >= p.t0 + p.dur);
    packets = packets.filter((p) => now < p.t0 + p.dur);
    due.forEach((p) => p.onArrive && p.onArrive());
    const ready = timers.filter((t) => now >= t.at);
    timers = timers.filter((t) => now < t.at);
    ready.forEach((t) => t.fn());
  }

  // --- render
  const ROLE_COLOR = { leader: 'var(--leader)', candidate: 'var(--candidate)', follower: 'var(--follower)', down: 'var(--down)' };
  function renderCluster() {
    const s = [];
    const L = (a, b) => s.push(`<line class="link" x1="${POS[a].x}" y1="${POS[a].y}" x2="${POS[b].x}" y2="${POS[b].y}"/>`);
    L('S1', 'S2'); L('S1', 'S3'); L('S2', 'S3'); L('C', 'S1'); L('C', 'S2'); L('C', 'S3');
    for (const n of nodes) {
      const p = POS[n.id]; const col = ROLE_COLOR[n.role];
      const dash = n.up ? '' : ' stroke-dasharray="6 5"';
      s.push(`<circle class="node-ring" cx="${p.x}" cy="${p.y}" r="46" style="stroke:${col}"${dash}/>`);
      s.push(`<text class="node-title" x="${p.x}" y="${p.y - 10}" text-anchor="middle">${label(n.id)}</text>`);
      s.push(`<text class="node-role" x="${p.x}" y="${p.y + 8}" text-anchor="middle" style="fill:${col}">${n.up ? n.role.toUpperCase() : 'CRASHED'}</text>`);
      s.push(`<text class="node-sub" x="${p.x}" y="${p.y + 25}" text-anchor="middle">${n.up ? 'term ' + n.term : ':' + n.port}</text>`);
      const below = p.y + 64;
      let sub;
      if (!n.up) sub = 'offline';
      else if (n.role === 'follower') sub = `election timeout in ${fmt1(Math.max(0, n.deadline - now) / 1000)} s`;
      else if (n.role === 'candidate') sub = `votes ${n.votes} of 3`;
      else sub = 'sending heartbeats';
      s.push(`<text class="svg-label" x="${p.x}" y="${below}" text-anchor="middle">${sub}</text>`);
      if (n.up) {
        const w = 96, sc = score(n), fill = Math.min(1, sc / 0.5) * w;
        s.push(`<rect class="loadbar-bg" x="${p.x - w / 2}" y="${below + 8}" width="${w}" height="5" rx="2.5"/>`);
        s.push(`<rect x="${p.x - w / 2}" y="${below + 8}" width="${fill}" height="5" rx="2.5" style="fill:var(--pk-fwd)"/>`);
        s.push(`<text class="svg-label" x="${p.x}" y="${below + 28}" text-anchor="middle">load ${sc.toFixed(2)} · ${n.conns} working · ${n.handled} done</text>`);
      }
    }
    const c = POS.C;
    s.push(`<rect class="node-ring" x="${c.x - 100}" y="${c.y - 24}" width="200" height="44" rx="10" style="stroke:var(--text-secondary)"/>`);
    s.push(`<text class="node-title" x="${c.x}" y="${c.y - 4}" text-anchor="middle">Client</text>`);
    s.push(`<text class="node-sub" x="${c.x}" y="${c.y + 12}" text-anchor="middle">${queue.length} waiting · ${inflight} in flight</text>`);
    for (const p of packets) {
      const a = POS[p.from], b = POS[p.to];
      const k = Math.min(1, (now - p.t0) / p.dur);
      const x = a.x + (b.x - a.x) * k, y = a.y + (b.y - a.y) * k;
      s.push(`<circle cx="${x.toFixed(1)}" cy="${y.toFixed(1)}" r="6" style="fill:${PK[p.type]};stroke:var(--surface-1);stroke-width:2"/>`);
    }
    $('clusterSvg').innerHTML = s.join('');
    const upCount = nodes.filter((n) => n.up).length;
    const health = upCount === 3 ? ['HEALTHY', 'var(--green)'] : upCount ? ['DEGRADED', 'var(--yellow)'] : ['CRITICAL', 'var(--red)'];
    const leader = nodes.find((n) => n.up && n.role === 'leader');
    $('health').innerHTML = `LEADER: ${leader ? label(leader.id).toUpperCase() : '<span style="color:var(--yellow)">NONE</span>'} · CLUSTER_HEALTH: <span style="color:${health[1]}">${health[0]}</span>`;
  }
  function updateCounters() {
    $('cSent').textContent = counters.sent; $('cDone').textContent = counters.done;
    $('cRetry').textContent = counters.retry; $('cFail').textContent = counters.fail;
  }
  function renderCrashRow() {
    const row = $('crashRow');
    row.innerHTML = '';
    nodes.forEach((n) => {
      const b = document.createElement('button');
      b.className = 'btn ' + (n.up ? 'danger' : 'warn');
      b.textContent = (n.up ? 'Crash ' : 'Restart ') + label(n.id);
      b.onclick = () => (n.up ? crash(n) : restart(n));
      row.appendChild(b);
    });
  }

  let last = performance.now();
  function frame(t) {
    let dt = Math.min(100, t - last); last = t;
    dt *= speed;
    while (dt > 0) { const d = Math.min(dt, 25); step(d); dt -= d; }
    renderCluster();
    requestAnimationFrame(frame);
  }

  $('send1').onclick = () => enqueue(1);
  $('send10').onclick = () => enqueue(10);
  $('speed').onchange = (e) => { speed = Number(e.target.value); };
  $('resetCluster').onclick = resetCluster;
  resetCluster();
  requestAnimationFrame(frame);

  // ---------------------------------------------------------------- sharing
  const SP = { A: { x: 95, y: 150 }, D: { x: 320, y: 62 }, B: { x: 545, y: 150 }, K: { x: 320, y: 246 } };
  let sh, busy = false, shPackets = [];
  function resetShare() {
    sh = { aliceOn: false, bobOn: false, protectedImg: false, bobHas: false, quota: 0, requests: [], pending: [] };
    $('shareLog').innerHTML = '';
    slog('Alice has a photo she wants to share with Bob.');
    showScreen(); renderShare(); renderShareControls();
  }
  function slog(html) {
    const li = document.createElement('li'); li.innerHTML = `<span class="lvl INFO">[INFO]</span>${html}`;
    const ol = $('shareLog'); ol.prepend(li);
  }
  function fly(from, to, type, ms = 700) {
    return new Promise((resolve) => {
      const p = { from, to, type, t0: performance.now(), ms };
      shPackets.push(p);
      setTimeout(() => { shPackets = shPackets.filter((q) => q !== p); resolve(); }, ms);
    });
  }
  const wait = (ms) => new Promise((r) => setTimeout(r, ms));
  function box(p, w, h, title, lines, stroke) {
    const s = [`<rect class="node-ring" x="${p.x - w / 2}" y="${p.y - h / 2}" width="${w}" height="${h}" rx="12" style="stroke:${stroke}"/>`,
      `<text class="node-title" x="${p.x}" y="${p.y - h / 2 + 22}" text-anchor="middle">${title}</text>`];
    lines.forEach((l, i) => s.push(`<text class="node-sub" x="${p.x}" y="${p.y - h / 2 + 41 + i * 16}" text-anchor="middle">${l}</text>`));
    return s.join('');
  }
  function renderShare() {
    const s = [];
    const L = (a, b) => s.push(`<line class="link" x1="${SP[a].x}" y1="${SP[a].y}" x2="${SP[b].x}" y2="${SP[b].y}"/>`);
    L('A', 'D'); L('B', 'D'); L('A', 'B'); L('A', 'K');
    s.push(`<text class="svg-label" x="320" y="168" text-anchor="middle">direct peer-to-peer transfer</text>`);
    const on = (v) => (v ? 'var(--leader)' : 'var(--down)');
    s.push(box(SP.A, 150, 82, 'Alice', [sh.aliceOn ? 'online' : 'offline', sh.protectedImg ? 'photo protected' : 'photo not protected'], on(sh.aliceOn)));
    s.push(box(SP.B, 150, 82, 'Bob', [sh.bobOn ? 'online' : 'offline', sh.bobHas ? `${sh.quota} view${sh.quota === 1 ? '' : 's'} left` : 'no image yet'], on(sh.bobOn)));
    s.push(box(SP.D, 210, 82, 'Directory service ×3', [`${sh.requests.length} open request${sh.requests.length === 1 ? '' : 's'}`,
      `${sh.pending.length} queued update${sh.pending.length === 1 ? '' : 's'}`], 'var(--text-secondary)'));
    s.push(box(SP.K, 170, 52, 'Cloud cluster', [], 'var(--text-secondary)'));
    const t = performance.now();
    for (const p of shPackets) {
      const a = SP[p.from], b = SP[p.to]; const k = Math.min(1, (t - p.t0) / p.ms);
      s.push(`<circle cx="${a.x + (b.x - a.x) * k}" cy="${a.y + (b.y - a.y) * k}" r="7" style="fill:${PK[p.type]};stroke:var(--surface-1);stroke-width:2"/>`);
    }
    $('shareSvg').innerHTML = s.join('');
  }

  const PHOTO = `<svg viewBox="0 0 320 170" preserveAspectRatio="xMidYMid slice" aria-label="Alice's photo"><defs><linearGradient id="sky" x1="0" y1="0" x2="0" y2="1"><stop offset="0" stop-color="#7cc4f2"/><stop offset="1" stop-color="#d9f0fb"/></linearGradient></defs><rect width="320" height="170" fill="url(#sky)"/><circle cx="250" cy="45" r="20" fill="#ffd35c"/><path d="M0 150 L70 70 L120 120 L175 55 L250 135 L320 95 L320 170 L0 170Z" fill="#3f7d5a"/><path d="M0 170 L0 140 Q80 120 160 145 T320 140 L320 170Z" fill="#2c5e43"/></svg>`;
  const DENIED = `<svg viewBox="0 0 320 170" aria-label="Access denied image"><rect width="320" height="170" fill="#2b2f35"/><rect x="138" y="62" width="44" height="36" rx="5" fill="#d03b3b"/><path d="M146 62 v-10 a14 14 0 0 1 28 0 v10" fill="none" stroke="#d03b3b" stroke-width="6"/><text x="160" y="128" text-anchor="middle" fill="#efefef" font-size="16" font-family="sans-serif" font-weight="700">ACCESS DENIED</text></svg>`;
  function showScreen(kind) {
    const el = $('screen');
    if (!kind) { el.className = 'screen empty'; el.textContent = 'Bob has not received any image'; }
    else { el.className = 'screen'; el.innerHTML = kind === 'photo' ? PHOTO : DENIED; }
    $('quota').textContent = sh.bobHas ? `${sh.quota} view${sh.quota === 1 ? '' : 's'} left` : 'No image yet';
  }

  const ACTIONS = [
    { id: 'protect', text: () => 'Alice protects her photo', ok: () => !sh.protectedImg, run: async () => {
      await fly('A', 'K', 'req'); await fly('K', 'A', 'res');
      sh.protectedImg = true; slog('The cluster hid Alice\'s permissions inside the photo\'s pixels (LSB steganography).'); } },
    { id: 'alice', text: () => (sh.aliceOn ? 'Alice goes offline' : 'Alice goes online'), ok: () => true, run: async () => {
      await fly('A', 'D', 'hb'); sh.aliceOn = !sh.aliceOn;
      slog(sh.aliceOn ? 'Alice registered with the directory and shares her photo.' : 'Alice went offline.'); } },
    { id: 'bob', text: () => (sh.bobOn ? 'Bob goes offline' : 'Bob goes online'), ok: () => true, run: async () => {
      await fly('B', 'D', 'hb'); sh.bobOn = !sh.bobOn;
      if (!sh.bobOn) { slog('Bob went offline.'); return; }
      slog('Bob registered with the directory.');
      if (sh.pending.length) {
        await fly('D', 'B', 'fwd');
        const u = sh.pending.pop(); sh.quota = u.quota;
        slog(`<b>The queued update reached Bob:</b> his copy now allows ${u.quota} views.`);
      } } },
    { id: 'request', text: () => 'Bob asks Alice for 3 views', ok: () => sh.bobOn && sh.aliceOn && sh.protectedImg && !sh.bobHas && !sh.requests.length,
      run: async () => { await fly('B', 'D', 'req'); sh.requests.push({ views: 3 }); slog('Bob found Alice through the directory and requested 3 views.'); } },
    { id: 'accept', text: () => 'Alice accepts', ok: () => sh.requests.length && sh.aliceOn && sh.bobOn, run: async () => {
      await fly('D', 'A', 'req'); await fly('A', 'B', 'res', 900);
      sh.requests = []; sh.bobHas = true; sh.quota = 3;
      slog('Alice accepted and sent the protected photo <b>directly</b> to Bob, allowing 3 views.'); showScreen(); } },
    { id: 'view', text: () => 'Bob opens the photo', ok: () => sh.bobHas, run: async () => {
      if (sh.quota > 0) { sh.quota -= 1; showScreen('photo'); slog(`Bob's client read the hidden permissions: allowed. ${sh.quota} view${sh.quota === 1 ? '' : 's'} left.`); }
      else { showScreen('denied'); slog('Bob\'s client read the hidden permissions: <b>no views left</b>, so it shows the access-denied image.'); } } },
    { id: 'revoke', text: () => 'Alice revokes Bob\'s access', ok: () => sh.bobHas && sh.aliceOn && !sh.pending.length, run: async () => {
      await fly('A', 'D', 'rej');
      if (sh.bobOn) { await fly('D', 'B', 'rej'); sh.quota = 0; slog('Bob was online, so the revocation reached him immediately.'); }
      else { sh.pending.push({ quota: 0 }); slog('Bob is offline, so the directory <b>queued</b> the revocation for him.'); } } },
  ];
  async function act(a) {
    if (busy) return; busy = true; renderShareControls();
    try { await a.run(); } finally { busy = false; renderShareControls(); showScreenQuota(); }
  }
  function showScreenQuota() { $('quota').textContent = sh.bobHas ? `${sh.quota} view${sh.quota === 1 ? '' : 's'} left` : 'No image yet'; }
  function renderShareControls() {
    const c = $('shareControls'); c.innerHTML = '';
    const row1 = document.createElement('div'); row1.className = 'row';
    const play = document.createElement('button'); play.className = 'btn primary'; play.textContent = '▶ Play the whole story';
    play.disabled = busy; play.onclick = playStory; row1.appendChild(play);
    const rs = document.createElement('button'); rs.className = 'btn ghost'; rs.textContent = 'Reset'; rs.disabled = busy;
    rs.onclick = resetShare; row1.appendChild(rs); c.appendChild(row1);
    const row = document.createElement('div'); row.className = 'row';
    ACTIONS.forEach((a) => {
      const b = document.createElement('button'); b.className = 'btn'; b.textContent = a.text();
      b.disabled = busy || !a.ok(); b.onclick = () => act(a); row.appendChild(b);
    });
    c.appendChild(row);
  }
  async function playStory() {
    resetShare(); busy = true; renderShareControls();
    const get = (id) => ACTIONS.find((a) => a.id === id);
    const seq = ['protect', 'alice', 'bob', 'request', 'accept', 'view', 'view', 'bob', 'revoke', 'bob', 'view'];
    try {
      for (const id of seq) { await get(id).run(); renderShareControls(); showScreenQuota(); await wait(900); }
    } finally { busy = false; renderShareControls(); }
  }
  resetShare();
  (function loop() { renderShare(); requestAnimationFrame(loop); })();

  // ---------------------------------------------------------------- results
  const S = window.STRESS;
  const SERIES = [
    { key: 'lb-no-faults', name: 'Load balancing, no faults', color: 'var(--series-1)' },
    { key: 'no-lb', name: 'No load balancing', color: 'var(--series-2)' },
    { key: 'lb-with-fault-injection', name: 'Load balancing, servers crashed', color: 'var(--series-3)' },
  ];
  const nf = (v) => v.toLocaleString('en-US');
  const pk = S.peak;
  $('peakTiles').innerHTML = [
    [nf(pk.requests), 'requests from 100 threads'], [pk.success.toFixed(2) + '%', 'returned a valid protected image'],
    [fmt1(pk.avg_ms / 1000) + ' s', 'average response time'], [nf(pk.retries), 'retries along the way'],
  ].map(([v, k]) => `<div class="tile"><div class="v">${v}</div><div class="k">${k}</div></div>`).join('') +
    '<p class="tiles-caption">Peak run: load balancing on, no deliberate crashes.</p>';

  function lineChart(fig, { title, sub, get, yMin, yMax, yTicks, yFmt, tipFmt }) {
    const W = 520, H = 280, m = { l: 46, r: 118, t: 12, b: 36 };
    const iw = W - m.l - m.r, ih = H - m.t - m.b;
    const xs = S[SERIES[0].key].map((r) => r.requests);
    const x = (v) => m.l + (v - 100) / 900 * iw;
    const y = (v) => m.t + (1 - (v - yMin) / (yMax - yMin)) * ih;
    const s = [];
    yTicks.forEach((t) => {
      s.push(`<line class="${t === yMin ? 'baseline' : 'gridline'}" x1="${m.l}" x2="${m.l + iw}" y1="${y(t)}" y2="${y(t)}"/>`);
      s.push(`<g class="axis"><text x="${m.l - 8}" y="${y(t) + 4}" text-anchor="end">${yFmt(t)}</text></g>`);
    });
    xs.forEach((v) => { if (v % 200 === 0 || v === 100) s.push(`<g class="axis"><text x="${x(v)}" y="${H - m.b + 18}" text-anchor="middle">${nf(v)}</text></g>`); });
    s.push(`<g class="axis"><text x="${m.l + iw / 2}" y="${H - 2}" text-anchor="middle">requests per run</text></g>`);
    const ends = [];
    SERIES.forEach((se) => {
      const rows = S[se.key];
      s.push(`<path class="series-line" style="stroke:${se.color}" d="${rows.map((r, i) => (i ? 'L' : 'M') + x(r.requests).toFixed(1) + ' ' + y(get(r)).toFixed(1)).join(' ')}"/>`);
      rows.forEach((r) => s.push(`<circle class="marker" cx="${x(r.requests)}" cy="${y(get(r))}" r="4" style="fill:${se.color}"/>`));
      const lastRow = rows[rows.length - 1];
      ends.push({ name: se.name, yy: y(get(lastRow)), color: se.color });
    });
    ends.sort((a, b) => a.yy - b.yy);
    for (let i = 1; i < ends.length; i++) if (ends[i].yy - ends[i - 1].yy < 15) ends[i].yy = ends[i - 1].yy + 15;
    const short = { 'Load balancing, no faults': 'LB, no faults', 'No load balancing': 'No LB', 'Load balancing, servers crashed': 'LB, crashes' };
    ends.forEach((e) => s.push(`<text class="direct" x="${m.l + iw + 10}" y="${e.yy + 4}">${short[e.name]}</text>`));
    s.push(`<line class="crosshair" id="${fig.id}-ch" x1="0" x2="0" y1="${m.t}" y2="${m.t + ih}" style="display:none"/>`);
    s.push(`<rect id="${fig.id}-hit" x="${m.l}" y="${m.t}" width="${iw}" height="${ih}" fill="transparent"/>`);
    fig.innerHTML = `<figcaption>${title}</figcaption><div class="sub">${sub}</div>
      <svg viewBox="0 0 ${W} ${H}" role="img" aria-label="${esc(title)}">${s.join('')}</svg>
      <ul class="chart-legend">${SERIES.map((se) => `<li><span class="sw" style="background:${se.color}"></span>${se.name}</li>`).join('')}</ul>
      <div class="tooltip"></div>`;
    const svg = fig.querySelector('svg'), tip = fig.querySelector('.tooltip'), ch = fig.querySelector('#' + fig.id + '-ch');
    const hit = fig.querySelector('#' + fig.id + '-hit');
    hit.addEventListener('mousemove', (ev) => {
      const pt = svg.createSVGPoint(); pt.x = ev.clientX; pt.y = ev.clientY;
      const loc = pt.matrixTransform(svg.getScreenCTM().inverse());
      const v = xs.reduce((best, cur) => (Math.abs(x(cur) - loc.x) < Math.abs(x(best) - loc.x) ? cur : best), xs[0]);
      ch.setAttribute('x1', x(v)); ch.setAttribute('x2', x(v)); ch.style.display = '';
      tip.innerHTML = `<div class="h">${nf(v)} requests</div>` + SERIES.map((se) => {
        const r = S[se.key].find((q) => q.requests === v);
        return `<div class="r"><span class="sw" style="background:${se.color}"></span>${se.name}: <b>${tipFmt(r)}</b></div>`;
      }).join('');
      tip.style.display = 'block';
      const box = fig.getBoundingClientRect(), sb = svg.getBoundingClientRect();
      const px = sb.left - box.left + x(v) / W * sb.width;
      tip.style.left = Math.min(px + 12, box.width - tip.offsetWidth - 4) + 'px';
      tip.style.top = (sb.top - box.top + 20) + 'px';
    });
    hit.addEventListener('mouseleave', () => { tip.style.display = 'none'; ch.style.display = 'none'; });
  }
  lineChart($('chartSuccess'), { title: 'Success rate', sub: 'Share of requests that returned a valid image (axis starts at 50%)',
    get: (r) => r.success, yMin: 50, yMax: 100, yTicks: [50, 60, 70, 80, 90, 100], yFmt: (t) => t + '%', tipFmt: (r) => r.success.toFixed(2) + '%' });
  lineChart($('chartTime'), { title: 'Average response time', sub: 'Seconds per successful request',
    get: (r) => r.avg_ms / 1000, yMin: 0, yMax: 350, yTicks: [0, 50, 100, 150, 200, 250, 300, 350], yFmt: (t) => t + ' s', tipFmt: (r) => fmt1(r.avg_ms / 1000) + ' s' });

  const xs = S['lb-no-faults'].map((r) => r.requests);
  $('dataTable').innerHTML = `<table><thead><tr><th>Requests</th>${SERIES.map((se) => `<th>${se.name}: success</th><th>avg time</th>`).join('')}</tr></thead><tbody>` +
    xs.map((v) => `<tr><td>${nf(v)}</td>${SERIES.map((se) => { const r = S[se.key].find((q) => q.requests === v); return `<td>${r.success.toFixed(2)}%</td><td>${fmt1(r.avg_ms / 1000)} s</td>`; }).join('')}</tr>`).join('') +
    `<tr><td>10,000 (peak)</td><td>${pk.success.toFixed(2)}%</td><td>${fmt1(pk.avg_ms / 1000)} s</td><td colspan="4"></td></tr></tbody></table>`;
})();
