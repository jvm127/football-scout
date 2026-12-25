// WIS Cheat Code Autopilot — background worker.
// Drives a working tab through WhatIfSports and The Next Guess on behalf of
// the wischeatcode.com/autopilot page, using the user's own logged-in sessions.

const WIS = 'https://www.whatifsports.com';
const TNG = 'https://www.thenextguess.com';
const GAMES_TO_ANALYZE = 7;

const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

// ─── Tab helpers ────────────────────────────────────────────────────────────

async function waitComplete(tabId, timeoutMs = 60000) {
  const start = Date.now();
  await sleep(400);
  while (Date.now() - start < timeoutMs) {
    const t = await chrome.tabs.get(tabId);
    if (t.status === 'complete' && t.url && !t.url.startsWith('about:')) return t;
    await sleep(300);
  }
  throw new Error('A page took too long to load.');
}

async function focusTab(tabId) {
  try {
    const t = await chrome.tabs.update(tabId, { active: true });
    await chrome.windows.update(t.windowId, { focused: true });
  } catch (e) { /* tab gone; the next step reports it */ }
}

async function goto(tabId, url) {
  await chrome.tabs.update(tabId, { url, active: true });
  return waitComplete(tabId);
}

// Runs func in the page. A frozen or hung page never answers, so every call
// has a time limit and fails with a clear error instead of waiting forever.
async function exec(tabId, func, args = [], timeoutMs = 45000) {
  let timer;
  const run = chrome.scripting.executeScript({ target: { tabId }, world: 'MAIN', func, args });
  const limit = new Promise((_, reject) => { timer = setTimeout(() => reject(new Error('PAGE_TIMEOUT')), timeoutMs); });
  try {
    const [res] = await Promise.race([run, limit]);
    return res ? res.result : undefined;
  } finally { clearTimeout(timer); }
}

function pgVisibility() { return document.visibilityState; }

// Runs func in the page until it returns something truthy.
async function waitFor(tabId, func, args, timeoutMs, what) {
  const start = Date.now();
  let last;
  while (Date.now() - start < timeoutMs) {
    try {
      last = await exec(tabId, func, args);
      if (last) return last;
    } catch (e) { /* page mid-navigation; try again */ }
    await sleep(700);
  }
  throw new Error(`Timed out waiting for ${what}.`);
}

// ─── Injected page functions (must be self-contained) ───────────────────────

function pgSelectWisTeam(team, world) {
  const s = document.querySelector('select[id$="TeamQuickSelect"]');
  if (!s) return { err: 'login' };
  const norm = (x) => (x || '').toLowerCase().replace(/\s+/g, ' ').trim();
  const opts = [...s.options].filter((o) => /^\d+$/.test(o.value));
  // Option text is "Team, World (msgs)". A coach has one team per world, so
  // match on the world; use the team name only if a world somehow has two.
  const worldOf = (o) => norm(o.text.split(',').pop().replace(/\(msgs\)/i, ''));
  const inWorld = opts.filter((o) => worldOf(o) === norm(world) && !/^unemployed,/i.test(o.text));
  const o = inWorld.length === 1 ? inWorld[0] : inWorld.find((o) => norm(o.text).startsWith(norm(team) + ','));
  if (!o) return { err: 'notfound', options: opts.map((o) => o.text) };
  if (s.value === o.value) return { ok: true, teamId: o.value, label: o.text };
  s.value = o.value;
  setTimeout(() => { if (typeof s.onchange === 'function') s.onchange(); else s.dispatchEvent(new Event('change', { bubbles: true })); }, 50);
  return { ok: true, switching: true, teamId: o.value, label: o.text };
}

function pgSelectedWisTeam() {
  const s = document.querySelector('select[id$="TeamQuickSelect"]');
  return s ? { value: s.value, label: s.selectedOptions[0] && s.selectedOptions[0].text } : null;
}

function pgTngWorldHref(world) {
  const w = world.toLowerCase().trim();
  const label = (a) => (a.textContent.trim() || (a.querySelector('img') && a.querySelector('img').alt) || '').trim().toLowerCase();
  const a = [...document.querySelectorAll('a[href]')].find((a) => label(a) === w + ' world');
  return a ? a.getAttribute('href') : null;
}

function pgTngDivisionPath(div) {
  const a = [...document.querySelectorAll('a[href^="/gdanalyst/"]')].find((a) => a.getAttribute('href').split('/').pop() === div);
  return a ? a.getAttribute('href') : null;
}

async function pgTngSchools(world, div) {
  const input = encodeURIComponent(JSON.stringify({ 0: { json: { world, division: div } } }));
  const r = await fetch(`/api/trpc/schools.getSchoolLocationsByWorldDivision?batch=1&input=${input}`);
  const j = await r.json();
  const list = (j && j[0] && j[0].result && j[0].result.data && j[0].result.data.json) || [];
  return list.map((s) => ({ wisid: s.wisid, name: s.school_short, coach: s.coach }));
}

// Clicks the Games tab until the games table shows (the first clicks can
// land before the page is interactive).
function pgTngOpenGames() {
  if ([...document.querySelectorAll('table tbody tr')].some((r) => r.cells.length >= 6)) return true;
  const b = [...document.querySelectorAll('button')].find((b) => /^\W*Games$/.test(b.textContent.trim()));
  if (b) {
    // Radix tabs switch on mousedown, so send the whole mouse sequence.
    ['pointerdown', 'mousedown', 'pointerup', 'mouseup'].forEach((t) => b.dispatchEvent(new (t.startsWith('pointer') ? PointerEvent : MouseEvent)(t, { bubbles: true, cancelable: true, button: 0, buttons: 1, view: window })));
    b.click();
  }
  return false;
}

function pgTngSelectGames(maxGames, humanOnly) {
  const rows = [...document.querySelectorAll('table tbody tr')].filter((r) => r.cells.length >= 6);
  if (!rows.length) return null;
  const isOn = (r) => { const t = r.cells[5].querySelector('div'); return t && !t.className.includes('bg-gray-300'); };
  const played = rows.filter((r) => {
    const type = r.cells[0].textContent.trim();
    const box = r.cells[4].textContent.trim();
    const coach = r.cells[3].textContent.trim();
    if (humanOnly && /^sim ai$/i.test(coach)) return false;
    return !/exhibition|pre-?season|next season/i.test(type) && box && box !== '-';
  });
  const pick = played.slice(-maxGames);
  rows.forEach((r) => { const want = pick.includes(r); const t = r.cells[5].querySelector('div'); if (t && isOn(r) !== want) t.click(); });
  return {
    games: pick.map((r) => ({ type: r.cells[0].textContent.trim(), date: r.cells[1].textContent.trim(), opponent: r.cells[2].textContent.trim(), coach: r.cells[3].textContent.trim(), result: r.cells[4].textContent.trim() })),
  };
}

function pgTngCountSelected() {
  return [...document.querySelectorAll('table tbody tr')].filter((r) => r.cells.length >= 6).filter((r) => { const t = r.cells[5].querySelector('div'); return t && !t.className.includes('bg-gray-300'); }).length;
}

async function pgTngAnalyzeUrl() {
  const b = [...document.querySelectorAll('button')].find((b) => /Analyze Selected Games/i.test(b.textContent));
  if (!b) return { err: 'no button' };
  const opened = [];
  const orig = window.open;
  window.open = function (u) { opened.push(u); return null; };
  try {
    b.click();
    for (let i = 0; i < 20 && !opened.length; i++) await new Promise((r) => setTimeout(r, 150));
  } finally { window.open = orig; }
  return opened.length ? { url: new URL(opened[0], location.href).href } : { err: 'nothing opened' };
}

function pgTngCheckOffense(opponent) {
  const pane = [...document.querySelectorAll('.search-pane')].find((p) => (p.querySelector('h5') || {}).textContent === 'Offense');
  const exportBtn = [...document.querySelectorAll('button')].find((b) => b.textContent.trim() === 'Export to CSV');
  if (!pane || !exportBtn) return null;
  const labels = [...pane.querySelectorAll('label.option-label')];
  if (!labels.length) return null;
  const name = (l) => (l.querySelector('.option-value') || l).textContent.trim();
  const want = opponent.toLowerCase().trim();
  const lab = labels.find((l) => name(l).toLowerCase() === want);
  if (!lab) return { err: 'notfound', options: labels.map(name) };
  const cb = lab.querySelector('input[type=checkbox]');
  if (cb && !cb.checked) cb.click();
  return { ok: true, label: name(lab), checked: !!(cb && cb.checked) };
}

async function pgTngExportCsv() {
  let csv = null;
  let filename = '';
  const origCreate = URL.createObjectURL;
  const origClick = HTMLAnchorElement.prototype.click;
  URL.createObjectURL = function (blob) {
    if (blob && typeof blob.text === 'function') blob.text().then((t) => { csv = t; });
    return 'about:blank#wcc-captured';
  };
  HTMLAnchorElement.prototype.click = function () {
    filename = this.download || filename;
    if (this.href && this.href.startsWith('data:')) {
      const body = this.href.slice(this.href.indexOf(',') + 1);
      csv = /;base64,/.test(this.href.slice(0, this.href.indexOf(',') + 1)) ? atob(body) : decodeURIComponent(body);
    }
  };
  try {
    const b = [...document.querySelectorAll('button')].find((b) => b.textContent.trim() === 'Export to CSV');
    if (!b) return { err: 'no export button' };
    b.click();
    for (let i = 0; i < 50 && csv === null; i++) await new Promise((r) => setTimeout(r, 200));
  } finally {
    URL.createObjectURL = origCreate;
    HTMLAnchorElement.prototype.click = origClick;
  }
  return csv === null ? { err: 'no csv' } : { csv, filename };
}

function pgFindDefPlaybook(name) {
  const links = [...document.querySelectorAll('a[id*="DefensivePlayBooks"][id$="PlaybookId"]')];
  if (!links.length) return null;
  const want = name.toLowerCase().trim();
  const a = links.find((a) => a.textContent.trim().toLowerCase() === want);
  if (!a) return { err: 'notfound', options: links.map((a) => a.textContent.trim()).filter((t) => !t.startsWith('*')) };
  return { ok: true, href: a.href };
}

function pgEditorReady() {
  return !!(document.getElementById('firstDownTab') && document.getElementById('ctl00_ctl00_ctl00_Main_Main_Main_MedTextBox'));
}

// Fills downs 1-4 of the open defensive playbook. Returns a log.
async function pgFillPlaybook(plan) {
  const wait = (ms) => new Promise((r) => setTimeout(r, ms));
  const P = 'ctl00_ctl00_ctl00_Main_Main_Main_';
  const fire = (e) => ['focus', 'input', 'keyup', 'change', 'blur'].forEach((t) => e.dispatchEvent(new Event(t, { bubbles: true })));
  const setVal = (e, v) => { e.value = String(v); fire(e); if (window.jQuery) window.jQuery(e).trigger('change').trigger('keyup').trigger('blur'); };
  const setSelect = (sel, text) => {
    const o = [...sel.options].find((o) => o.text.trim() === text);
    if (!o) return false;
    setVal(sel, o.value);
    return true;
  };
  const norm = (x) => (x || '').toLowerCase().replace(/[^a-z]/g, '');
  const ord = { 1: '1st', 2: '2nd', 3: '3rd', 4: '4th' };
  const tabs = { 1: 'firstDownTab', 2: 'secondDownTab', 3: 'thirdDownTab', 4: 'fourthDownTab' };
  const log = [];
  const problems = [];

  // Work out this coach's sets for the chosen defense. Option text is
  // "<defense>" for the base set and "<defense>:<name>" for the others.
  const anySelect = [...document.querySelectorAll('tr')].map((r) => r.querySelector('select')).find(Boolean);
  if (!anySelect) return { log, problems: ['Could not find the Set (Manage) dropdowns on the playbook page.'] };
  const opts = [...anySelect.options].map((o) => o.text.trim());
  const defense = plan.defense;
  const bases = opts.filter((t) => !t.includes(':'));
  if (!opts.includes(defense)) return { log, problems: [`This playbook has no "${defense}" defense. Defenses it has: ${bases.join(', ')}`] };
  const subs = opts.filter((t) => t.startsWith(defense + ':')).filter((t) => !/backup/i.test(t));
  const name = (t) => t.slice(defense.length + 1);
  const pick = (...tests) => { for (const test of tests) { const hit = subs.find((t) => test(name(t))); if (hit) return hit; } return null; };
  const sets = {
    base: defense,
    pass: pick((n) => /pass/i.test(n) && !/only/i.test(n), (n) => /pass/i.test(n)) || defense,
    blitz: pick((n) => /run/i.test(n) && /blitz/i.test(n), (n) => /blitz/i.test(n), (n) => /run/i.test(n)) || defense,
  };
  log.push(`Using your ${defense} sets: pass → "${sets.pass}", base → "${sets.base}", blitz → "${sets.blitz}"` +
    (subs.length ? '' : ` (this defense has no extra sets, so everything uses "${defense}")`));

  const second = document.getElementById('secondDownTab');
  if (!second || second.offsetParent === null) {
    const per = [...document.querySelectorAll('a,span,div,label,button')].find((e) => e.children.length === 0 && e.textContent.trim() === 'Per Down');
    if (per) { per.click(); await wait(800); }
  }

  for (const d of [1, 2, 3, 4]) {
    document.getElementById(tabs[d]).click();
    await wait(700);
    const heading = [...document.querySelectorAll('*')].find((e) => e.children.length === 0 && /Specify the Range Distances for/.test(e.textContent));
    if (!heading || !heading.textContent.includes(ord[d] + ' Down')) { problems.push(`Could not switch to the ${ord[d]} down tab.`); continue; }

    setVal(document.getElementById(P + 'MedTextBox'), plan.ranges[d].medium);
    setVal(document.getElementById(P + 'LongTextBox'), plan.ranges[d].long);

    const rows = [...document.querySelectorAll('tr')].filter((r) => r.querySelectorAll('input[type=text],select').length >= 4);
    let form = null;
    const seen = new Set();
    for (const r of rows) {
      const first = r.cells[0];
      const n = first.textContent.trim().split('\n')[0].trim();
      if (!first.querySelector('select,input') && n && !/^(Long|Medium|Short)$/.test(n)) form = n;
      const range = [...r.cells].map((c) => c.textContent.trim()).find((t) => /^(Long|Medium|Short)$/.test(t));
      const f = plan.formations.find((f) => f.wis_name && norm(f.wis_name) === norm(form));
      if (!range) continue;
      const c = [...r.querySelectorAll('input[type=text],select')];
      const b = f && f.downs[d].find((x) => x.range === range);
      // Cover is set on every row, so last week's Short never lingers.
      const cover = b && !b.skip ? b.cover : plan.normal_cover;
      for (const o of [0, 4]) {
        if (!setSelect(c[o + 3], cover)) problems.push(`${ord[d]} ${form} ${range}: no "${cover}" cover option`);
      }
      if (!f) continue;
      seen.add(f.wis_name);
      if (!b || b.skip) { log.push(`${ord[d]} ${f.wis_name} ${range}: no plays, left as is (cover ${cover})`); continue; }
      const setText = sets[b.kind];
      for (const o of [0, 4]) {
        if (!setSelect(c[o], setText)) problems.push(`${ord[d]} ${f.wis_name} ${range}: no "${setText}" option`);
        setVal(c[o + 1], b.rush);
        setVal(c[o + 2], b.blitz);
      }
      log.push(`${ord[d]} ${f.wis_name} ${range}: run ${b.rush}% → ${setText}, blitz ${b.blitz}%, cover ${cover}`);
    }
    plan.formations.filter((f) => f.wis_name && !seen.has(f.wis_name)).forEach((f) => problems.push(`${ord[d]} down: no "${f.wis_name}" row on the playbook page`));
  }
  document.getElementById(tabs[1]).click();
  return { log, problems, sets };
}

// Records every value on the defensive playbook (all 4 downs) so a run can be undone.
async function pgSnapshotPlaybook() {
  const wait = (ms) => new Promise((r) => setTimeout(r, ms));
  const P = 'ctl00_ctl00_ctl00_Main_Main_Main_';
  const tabs = { 1: 'firstDownTab', 2: 'secondDownTab', 3: 'thirdDownTab', 4: 'fourthDownTab' };
  const val = (id) => { const e = document.getElementById(P + id); return e ? e.value : null; };
  const downs = {};
  for (const d of [1, 2, 3, 4]) {
    const tab = document.getElementById(tabs[d]);
    if (!tab) continue;
    tab.click();
    await wait(600);
    const cells = {};
    let form = null;
    for (const r of [...document.querySelectorAll('tr')].filter((r) => r.querySelectorAll('input[type=text],select').length >= 4)) {
      const first = r.cells[0];
      const n = first.textContent.trim().split('\n')[0].trim();
      if (!first.querySelector('select,input') && n && !/^(Long|Medium|Short)$/.test(n)) form = n;
      const range = [...r.cells].map((c) => c.textContent.trim()).find((t) => /^(Long|Medium|Short)$/.test(t));
      if (!form || !range) continue;
      [...r.querySelectorAll('input[type=text],select')].forEach((c, i) => { cells[`${form}|${range}|${i}`] = c.value; });
    }
    downs[d] = { med: val('MedTextBox'), long: val('LongTextBox'), own: val('InsideOwnBox'), cells };
  }
  document.getElementById(tabs[1]).click();
  return { downs, cellCount: Object.values(downs).reduce((n, d) => n + Object.keys(d.cells).length, 0) };
}

// Puts a snapshot back (or, with check=true, reports how many values differ from it).
async function pgApplySnapshot(snap, check) {
  const wait = (ms) => new Promise((r) => setTimeout(r, ms));
  const P = 'ctl00_ctl00_ctl00_Main_Main_Main_';
  const tabs = { 1: 'firstDownTab', 2: 'secondDownTab', 3: 'thirdDownTab', 4: 'fourthDownTab' };
  const fire = (e) => ['focus', 'input', 'keyup', 'change', 'blur'].forEach((t) => e.dispatchEvent(new Event(t, { bubbles: true })));
  const setVal = (e, v) => { if (!e || v === null || v === undefined || e.value === v) return; e.value = v; fire(e); if (window.jQuery) window.jQuery(e).trigger('change').trigger('keyup').trigger('blur'); };
  let set = 0; let differ = 0; let missing = 0;
  for (const d of Object.keys(snap.downs)) {
    const tab = document.getElementById(tabs[d]);
    if (!tab) continue;
    tab.click();
    await wait(600);
    const want = snap.downs[d];
    for (const [id, v] of [['MedTextBox', want.med], ['LongTextBox', want.long], ['InsideOwnBox', want.own]]) {
      const e = document.getElementById(P + id);
      if (e && v !== null && e.value !== v) { differ++; if (!check) setVal(e, v); }
    }
    let form = null;
    const seen = new Set();
    for (const r of [...document.querySelectorAll('tr')].filter((r) => r.querySelectorAll('input[type=text],select').length >= 4)) {
      const first = r.cells[0];
      const n = first.textContent.trim().split('\n')[0].trim();
      if (!first.querySelector('select,input') && n && !/^(Long|Medium|Short)$/.test(n)) form = n;
      const range = [...r.cells].map((c) => c.textContent.trim()).find((t) => /^(Long|Medium|Short)$/.test(t));
      if (!form || !range) continue;
      [...r.querySelectorAll('input[type=text],select')].forEach((c, i) => {
        const key = `${form}|${range}|${i}`;
        if (!(key in want.cells)) return;
        seen.add(key);
        if (c.value !== want.cells[key]) { differ++; if (!check) { setVal(c, want.cells[key]); set++; } }
      });
    }
    missing += Object.keys(want.cells).filter((k) => !seen.has(k)).length;
  }
  document.getElementById(tabs[1]).click();
  return { set, differ, missing };
}

function pgClickSave() {
  const el = [...document.querySelectorAll('a,input[type=submit],input[type=button],button')].find((e) => (e.textContent || e.value || '').trim() === 'Save All' && e.offsetParent !== null);
  if (!el) return false;
  setTimeout(() => el.click(), 50);
  return true;
}

function pgSavedOk() {
  return /Defensive Playbooks were successfully saved/i.test(document.body.innerText) ? 'saved' : null;
}

// Re-reads every value after the save and compares it with the plan.
async function pgVerifyPlaybook(plan, sets) {
  const wait = (ms) => new Promise((r) => setTimeout(r, ms));
  const P = 'ctl00_ctl00_ctl00_Main_Main_Main_';
  const norm = (x) => (x || '').toLowerCase().replace(/[^a-z]/g, '');
  const ord = { 1: '1st', 2: '2nd', 3: '3rd', 4: '4th' };
  const tabs = { 1: 'firstDownTab', 2: 'secondDownTab', 3: 'thirdDownTab', 4: 'fourthDownTab' };
  const bad = [];
  let checked = 0;
  for (const d of [1, 2, 3, 4]) {
    document.getElementById(tabs[d]).click();
    await wait(600);
    const med = document.getElementById(P + 'MedTextBox').value;
    const lng = document.getElementById(P + 'LongTextBox').value;
    if (String(plan.ranges[d].medium) !== med || String(plan.ranges[d].long) !== lng) bad.push(`${ord[d]} down ranges are ${med}/${lng}`);
    const rows = [...document.querySelectorAll('tr')].filter((r) => r.querySelectorAll('input[type=text],select').length >= 4);
    let form = null;
    for (const r of rows) {
      const first = r.cells[0];
      const n = first.textContent.trim().split('\n')[0].trim();
      if (!first.querySelector('select,input') && n && !/^(Long|Medium|Short)$/.test(n)) form = n;
      const range = [...r.cells].map((c) => c.textContent.trim()).find((t) => /^(Long|Medium|Short)$/.test(t));
      const f = plan.formations.find((f) => f.wis_name && norm(f.wis_name) === norm(form));
      if (!range) continue;
      const c = [...r.querySelectorAll('input[type=text],select')];
      const b = f && f.downs[d].find((x) => x.range === range);
      const cover = b && !b.skip ? b.cover : plan.normal_cover;
      for (const o of [0, 4]) {
        const got = c[o + 3].selectedOptions[0] ? c[o + 3].selectedOptions[0].text.trim() : '';
        if (got !== cover) bad.push(`${ord[d]} ${form} ${range} (${o ? 'Inside Own' : 'Normal'}) cover shows ${got}, not ${cover}`);
      }
      if (!b || b.skip) continue;
      for (const o of [0, 4]) {
        checked++;
        const setText = c[o].selectedOptions[0] ? c[o].selectedOptions[0].text.trim() : '';
        if (setText !== sets[b.kind] || c[o + 1].value !== String(b.rush) || c[o + 2].value !== String(b.blitz)) {
          bad.push(`${ord[d]} ${f.wis_name} ${range} (${o ? 'Inside Own' : 'Normal'}) shows ${setText} ${c[o + 1].value}/${c[o + 2].value}`);
        }
      }
    }
  }
  document.getElementById(tabs[1]).click();
  return { checked, bad };
}

// ─── Steps ──────────────────────────────────────────────────────────────────

async function selectWisTeam(tabId, team, world, say) {
  say(`Opening WhatIfSports and picking ${team} (${world})…`);
  await goto(tabId, `${WIS}/gd/office/default.aspx`);
  const r = await exec(tabId, pgSelectWisTeam, [team, world]);
  if (!r || r.err === 'login') throw new Error('You are not logged in to WhatIfSports. Log in at whatifsports.com in this browser, then run it again.');
  if (r.err === 'notfound') throw new Error(`You don't have a team in ${world} on this WhatIfSports account. Your teams: ${r.options.join('; ')}`);
  if (r.switching) {
    await sleep(1500);
    await waitComplete(tabId);
    const now = await waitFor(tabId, pgSelectedWisTeam, [], 20000, 'the WIS team switch');
    if (now.value !== r.teamId) throw new Error(`WhatIfSports did not switch to ${r.label}.`);
  }
  return r;
}

async function collect(tabId, p, say) {
  const div = p.division;
  await selectWisTeam(tabId, p.team, p.world, say);

  say(`Opening The Next Guess → ${p.world} → ${div}…`);
  await goto(tabId, `${TNG}/`);
  const worldHref = await waitFor(tabId, pgTngWorldHref, [p.world], 20000, `the ${p.world} world on The Next Guess`);
  await goto(tabId, TNG + worldHref);
  const divPath = await waitFor(tabId, pgTngDivisionPath, [div], 20000, `the GDAnalyst ${div} link`);
  const worldKey = divPath.split('/')[2];

  const schools = await exec(tabId, pgTngSchools, [worldKey, div]);
  if (!schools || !schools.length) throw new Error(`The Next Guess returned no schools for ${p.world} ${div}.`);
  const want = p.opponent.toLowerCase().trim();
  let school = schools.find((s) => s.name.toLowerCase() === want);
  if (!school) {
    const close = schools.filter((s) => s.name.toLowerCase().includes(want));
    if (close.length === 1) school = close[0];
    else throw new Error(`No school named "${p.opponent}" in ${p.world} ${div}.` + (close.length ? ` Did you mean: ${close.map((s) => s.name).join(', ')}?` : ''));
  }

  say(`Opening ${school.name} on GDAnalyst → Games…`);
  await goto(tabId, `${TNG}${divPath}/${school.wisid}`);
  await waitFor(tabId, pgTngOpenGames, [], 45000, 'the Games list');
  const wantGames = Math.max(1, Math.min(16, parseInt(p.games, 10) || GAMES_TO_ANALYZE));
  const humanOnly = !!p.humanOnly;
  const sel = await waitFor(tabId, pgTngSelectGames, [wantGames, humanOnly], 30000, 'the games list');
  const kindTxt = humanOnly ? 'regular-season games against human coaches' : 'regular-season games';
  if (!sel.games.length) throw new Error(`${school.name} has not played any ${kindTxt} yet.` + (humanOnly ? ' Turn off "Human-coached games only" to use their Sim AI games.' : ''));
  if (sel.games.length < wantGames) say(`${school.name} has only played ${sel.games.length} ${kindTxt.replace('games', sel.games.length === 1 ? 'game' : 'games')}, so using all of them.`);
  await sleep(400);
  const count = await exec(tabId, pgTngCountSelected, []);
  if (count !== sel.games.length) throw new Error(`Selected ${count} games but expected ${sel.games.length}.`);
  say(`Selected ${sel.games.length} games: ${sel.games.map((g) => `${g.date} ${g.opponent}${humanOnly ? ` (${g.coach})` : ''}`).join(', ')}`);

  const an = await exec(tabId, pgTngAnalyzeUrl, []);
  if (!an || !an.url) throw new Error('"Analyze Selected Games" did not open the analysis.');
  say('Loading the play-by-play analysis (this can take 20-40 seconds)…');
  await goto(tabId, an.url);
  const off = await waitFor(tabId, pgTngCheckOffense, [school.name], 120000, 'the GDAnalyst play-by-play to load');
  if (off.err) throw new Error(`"${school.name}" is not in the Offense list. Options: ${off.options.join(', ')}`);
  say(`Checked "${off.label}" under Offense. Exporting CSV…`);
  let ex = null;
  let lastErr = '';
  for (let attempt = 1; attempt <= 2 && !(ex && ex.csv); attempt++) {
    await focusTab(tabId);
    await sleep(attempt === 1 ? 800 : 2500);
    let vis = '?';
    try { vis = await exec(tabId, pgVisibility, [], 10000); } catch (e) { vis = 'not answering'; }
    if (vis !== 'visible') say(`The Next Guess tab is ${vis === 'hidden' ? 'in the background' : vis}; bringing it to the front…`);
    try {
      ex = await exec(tabId, pgTngExportCsv, [], 30000);
      if (!ex || !ex.csv) lastErr = (ex && ex.err) || 'no file';
    } catch (e) {
      lastErr = e.message === 'PAGE_TIMEOUT' ? 'the page stopped responding' : e.message;
    }
    if (!(ex && ex.csv) && attempt === 1) say(`Export try 1 failed (${lastErr}). Trying again…`);
  }
  if (!ex || !ex.csv) throw new Error(`Export to CSV failed twice (${lastErr}). Keep The Next Guess tab in front while it runs, then try again.`);
  say(`Got the CSV (${Math.round(ex.csv.length / 1024)} KB).`);
  return { csv: ex.csv, offense: off.label, school, games: sel.games };
}

async function apply(tabId, p, say, emit) {
  await selectWisTeam(tabId, p.team, p.world, say);
  say(`Opening your defensive playbook "${p.playbook}"…`);
  await goto(tabId, `${WIS}/gd/Coaching/Playbooks.aspx`);
  const pb = await waitFor(tabId, pgFindDefPlaybook, [p.playbook], 20000, 'the playbooks list');
  if (pb.err) throw new Error(`No defensive playbook named "${p.playbook}". Your custom defensive playbooks: ${pb.options.join(', ')}`);
  await goto(tabId, pb.href);
  await waitFor(tabId, pgEditorReady, [], 20000, 'the playbook editor');

  say('Saving a backup of the playbook first (for Restore previous)…');
  await focusTab(tabId);
  const snap = await exec(tabId, pgSnapshotPlaybook, [], 60000);
  if (!snap || !snap.cellCount) throw new Error('Could not back up the playbook, so nothing was changed.');
  emit({ type: 'snapshot', data: { snapshot: snap, playbook: p.playbook, team: p.team, world: p.world, playbookUrl: pb.href, takenAt: Date.now() } });

  say('Filling in 1st, 2nd, 3rd and 4th down…');
  const fill = await exec(tabId, pgFillPlaybook, [p.plan], 60000);
  if (fill.problems.length) throw new Error('Stopped before saving: ' + fill.problems.join(' | '));

  say('Saving the playbook…');
  if (!(await exec(tabId, pgClickSave, []))) throw new Error('Could not find the Save All button.');
  await sleep(1500);
  await waitComplete(tabId);
  await waitFor(tabId, pgSavedOk, [], 30000, 'WhatIfSports to confirm the save');
  await waitFor(tabId, pgEditorReady, [], 20000, 'the playbook editor to reload');

  say('Saved. Re-reading every value to double-check…');
  await focusTab(tabId);
  const ver = await exec(tabId, pgVerifyPlaybook, [p.plan, fill.sets], 60000);
  return { log: fill.log, verified: ver.checked, mismatches: ver.bad, playbookUrl: pb.href };
}

async function restore(tabId, p, say) {
  await selectWisTeam(tabId, p.team, p.world, say);
  say(`Opening your defensive playbook "${p.playbook}"…`);
  await goto(tabId, `${WIS}/gd/Coaching/Playbooks.aspx`);
  const pb = await waitFor(tabId, pgFindDefPlaybook, [p.playbook], 20000, 'the playbooks list');
  if (pb.err) throw new Error(`No defensive playbook named "${p.playbook}" any more.`);
  await goto(tabId, pb.href);
  await waitFor(tabId, pgEditorReady, [], 20000, 'the playbook editor');
  await focusTab(tabId);
  say('Putting the backed-up values back…');
  const put = await exec(tabId, pgApplySnapshot, [p.snapshot, false], 60000);
  if (put.missing) say(`${put.missing} backed-up values have no matching box on the page now; skipped those.`);
  if (!put.differ) return { changed: 0, mismatches: 0, note: 'The playbook already matches the backup; nothing to restore.' };
  say('Saving…');
  if (!(await exec(tabId, pgClickSave, []))) throw new Error('Could not find the Save All button.');
  await sleep(1500);
  await waitComplete(tabId);
  await waitFor(tabId, pgSavedOk, [], 30000, 'WhatIfSports to confirm the save');
  await waitFor(tabId, pgEditorReady, [], 20000, 'the playbook editor to reload');
  say('Saved. Double-checking against the backup…');
  await focusTab(tabId);
  const chk = await exec(tabId, pgApplySnapshot, [p.snapshot, true], 60000);
  return { changed: put.differ, mismatches: chk.differ };
}

// ─── Messaging ──────────────────────────────────────────────────────────────

let workTabId = null;

async function getWorkTab(senderTab) {
  if (workTabId !== null) {
    try { await chrome.tabs.get(workTabId); return workTabId; } catch (e) { workTabId = null; }
  }
  const t = await chrome.tabs.create({ url: 'about:blank', active: true, windowId: senderTab ? senderTab.windowId : undefined, index: senderTab ? senderTab.index + 1 : undefined });
  workTabId = t.id;
  return workTabId;
}

chrome.runtime.onConnect.addListener((port) => {
  if (port.name !== 'autopilot') return;
  const senderTab = port.sender && port.sender.tab;
  let alive = true;
  port.onDisconnect.addListener(() => { alive = false; });
  const send = (m) => { if (alive) try { port.postMessage(m); } catch (e) { alive = false; } };

  port.onMessage.addListener(async (msg) => {
    if (!msg || !msg.id || !['collect', 'apply', 'restore'].includes(msg.type)) return;
    const say = (text) => send({ type: 'progress', id: msg.id, text });
    // Keep the worker awake for the whole run (Chrome may stop an idle one).
    const keepAlive = setInterval(() => { chrome.runtime.getPlatformInfo(() => {}); send({ type: 'heartbeat', id: msg.id }); }, 15000);
    try {
      const tabId = await getWorkTab(senderTab);
      const emit = (m) => send(Object.assign({ id: msg.id }, m));
      const data = msg.type === 'collect' ? await collect(tabId, msg.payload, say)
        : msg.type === 'apply' ? await apply(tabId, msg.payload, say, emit)
        : await restore(tabId, msg.payload, say);
      send({ type: 'result', id: msg.id, ok: true, data });
    } catch (e) {
      let m = e && e.message ? e.message : String(e);
      if (m === 'PAGE_TIMEOUT') m = 'A page stopped responding (Chrome may have paused the tab). Keep the tab Autopilot opens in front while it runs, then try again.';
      send({ type: 'result', id: msg.id, ok: false, error: m });
    } finally {
      clearInterval(keepAlive);
      if (senderTab && msg.type !== 'collect') chrome.tabs.update(senderTab.id, { active: true }).catch(() => {});
    }
  });
});
