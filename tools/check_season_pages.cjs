#!/usr/bin/env node
/* check_season_pages.cjs - Duchess, 15 Dec 2026
   ------------------------------------------------------------------
   Renders every season's Scoreboard and Upcoming Rewards page with the
   LIVE page scripts from theduchessflame.com (df-bnb-seasons.js and
   df-bnb-upcoming-rewards.js) over THIS checkout's dist/calculators data,
   the same way a visitor's browser does, then:

     1. Missing pictures - every <img> the pages would load is looked up in
        data/server_listing.tsv (tools/list_server_images.py). Anything not in
        the listing is asked for on the live site (the listing can be a day
        old). Emotes count as found if the .avif is there, because the pages
        fall back to it.
     2. Search highlight - types a word from a reward name into Search Guide
        and fails if any reward name's text changes (the 15 Dec bug put the
        word in front: "SawgillPlayer Icon: Timber Sawgill").

   Writes dist/reports/season_pages_check.json and exits 1 if a picture went
   missing since the last report (--baseline), a page didn't render, or the
   highlight is broken - so the workflow goes red and GitHub emails Kat.
   Pictures already missing last time stay listed as warnings without failing.

   Why: Dario's 16 Jul report (missing player icons) and the highlight bug
   were only found by hand. Workflow: .github/workflows/check-season-pages.yml

   Usage:  npm i jsdom@24 && node tools/check_season_pages.cjs [--js-dir <folder>] [--seasons 1-8] [--out file] [--baseline old-report.json]
     --js-dir  use local copies of the two page scripts instead of the live
               ones (to test a change before uploading it)
   ------------------------------------------------------------------ */
"use strict";
const fs = require("fs");
const path = require("path");
const { JSDOM, VirtualConsole } = require("jsdom");

const REPO = path.resolve(__dirname, "..");
const SITE = "https://theduchessflame.com";
const ASSETS = SITE + "/wp-content/themes/dfbnb-child/assets/";
const CDN = "https://raw.githubusercontent.com/DuchessFlame/dfbnb-data/main/dist/calculators/";
const DIST = path.join(REPO, "dist", "calculators");
const UPLOADS = "/wp-content/uploads/";
const argJs = process.argv.indexOf("--js-dir");
const JS_DIR = argJs > 0 ? process.argv[argJs + 1] : null;
const argS = process.argv.indexOf("--seasons");           // e.g. --seasons 1-8 (all by default)
const RANGE = argS > 0 ? process.argv[argS + 1].split("-").map(Number) : null;
const argB = process.argv.indexOf("--baseline");          // last committed report: only NEW missing pictures fail
const BASELINE = argB > 0 ? process.argv[argB + 1] : null;
const argO = process.argv.indexOf("--out");               // report path (default dist/reports/...)
const OUT = argO > 0 ? path.resolve(process.argv[argO + 1]) : path.join(REPO, "dist", "reports", "season_pages_check.json");
const withTimeout = (opts) => Object.assign({}, opts || {}, { signal: AbortSignal.timeout(30000) });

const PAGES = [
  { kind: "scoreboard", file: "df-bnb-seasons.js", api: "__DFBNB_SEASONS_API" },
  { kind: "upcoming-rewards", file: "df-bnb-upcoming-rewards.js", api: "__DFBNB_UPCOMING_API" },
];

async function getScript(file) {
  if (JS_DIR) return fs.readFileSync(path.join(JS_DIR, file), "utf8");
  let r;
  for (let attempt = 0; attempt < 5; attempt++) {
    if (attempt) await sleep(5000 * attempt);
    r = await fetch(ASSETS + file + "?check=" + Date.now(), withTimeout());
    if (r.status !== 429) break;
  }
  if (!r.ok) throw new Error(file + ": HTTP " + r.status);
  return r.text();
}

/* Data requests go to this checkout's dist/ (so a fresh build is checked
   before anyone sees it); anything else goes to the network. */
async function pageFetch(url, opts) {
  const u = String(url);
  if (u.startsWith(CDN)) {
    const f = path.join(DIST, u.slice(CDN.length).split("?")[0]);
    if (fs.existsSync(f)) {
      const txt = fs.readFileSync(f, "utf8");
      return new Response(txt, { status: 200, headers: { "content-type": "application/json" } });
    }
  }
  return fetch(u.startsWith("/") ? SITE + u : u, withTimeout(opts));
}

function serverListing() {
  const p = path.join(REPO, "data", "server_listing.tsv");
  const set = new Set();
  if (!fs.existsSync(p)) return set;
  for (const line of fs.readFileSync(p, "utf8").split(/\r?\n/)) {
    if (!line || line.startsWith("#")) continue;
    set.add(line.split("\t")[0].toLowerCase());
  }
  return set;
}

const sleep = ms => new Promise(r => setTimeout(r, ms));

async function render(script, page, season) {
  const url = `${SITE}/df/scoreboards/season-${season}/${page.kind}/`;
  const dom = new JSDOM(`<!DOCTYPE html><main><div id="dfbnbGuideBody"></div></main>`, {
    url, runScripts: "outside-only", pretendToBeVisual: true, virtualConsole: new VirtualConsole(),
  });
  const w = dom.window;
  // Count this page's downloads, so it isn't closed while one is still coming
  // (the gallery list loads late and crashed the whole check, Dec 2026).
  w.__busy = { open: 0, last: Date.now() };
  const done = () => { w.__busy.open--; w.__busy.last = Date.now(); };
  w.fetch = (url, opts) => {
    w.__busy.open++;
    const p = pageFetch(url, opts);
    p.then(done, done);
    return p;
  };
  w.eval(script);
  await w[page.api].mount(new URL(url).pathname);
  await sleep(300);
  return w;
}

/* Wait until the page has had nothing downloading for half a second. Each
   download gives up after 30 s by itself, so this can't hang for long. */
async function settle(w) {
  const stop = Date.now() + 90000;
  while (Date.now() < stop && (w.__busy.open > 0 || Date.now() - w.__busy.last < 500)) await sleep(100);
}

function imagesOf(w) {
  const out = [];
  w.document.querySelectorAll("main img").forEach(img => {
    const src = img.getAttribute("src") || "";
    // gallery thumbs and the cover quietly remove themselves when missing - by design
    if (!src || /sbGallery|sbCover|sbLightbox/.test(img.className)) return;
    const row = img.closest(".sbExpand");
    const name = img.alt || (row && row.querySelector(".sbExpand__name") ? row.querySelector(".sbExpand__name").textContent.trim() : "");
    out.push({ src, name });
  });
  return out;
}

/* Returns "" when fine, else a description of what broke. */
async function highlightCheck(w) {
  const d = w.document;
  const input = d.querySelector("main input.sbSearch, main input[type=search]");
  const names = [...d.querySelectorAll(".sbExpand__name")];
  if (!input || !names.length) return "";
  const before = names.map(n => n.textContent);
  // a word from the middle of a name, so a "word stuck on the front" bug shows
  const sample = before.find(t => t.trim().split(/\s+/).length >= 3) || before[0];
  const word = sample.trim().split(/\s+/).pop().replace(/[^A-Za-z0-9]/g, "") || "a";
  input.value = word;
  input.dispatchEvent(new w.Event("input", { bubbles: true }));
  await sleep(400);
  const marks = d.querySelectorAll("main mark").length;
  const changed = names.map((n, i) => [before[i], n.textContent]).filter(([a, b]) => a !== b);
  input.value = "";
  input.dispatchEvent(new w.Event("input", { bubbles: true }));
  if (!marks) return `searching "${word}" highlighted nothing`;
  if (changed.length) return `searching "${word}" changed reward names, e.g. "${changed[0][0]}" became "${changed[0][1]}"`;
  return "";
}

async function exists(uploadsPath, listing, cache) {
  const key = decodeURIComponent(uploadsPath).toLowerCase();
  if (listing.has(key)) return true;
  if (cache.has(key)) return cache.get(key);
  // The site answers 429 (too many requests) when asked too fast: wait and
  // retry, and if it still won't answer, report "unknown" - never "missing".
  let ok = null;
  for (let attempt = 0; attempt < 5 && ok === null; attempt++) {
    if (attempt) await sleep(3000 * attempt);
    try {
      const r = await fetch(SITE + UPLOADS + uploadsPath, withTimeout({ method: "HEAD", redirect: "follow" }));
      if (r.status === 429 || r.status >= 500) continue;
      ok = r.ok && !/text\/html/i.test(r.headers.get("content-type") || "");
    } catch (e) { /* network hiccup - retry */ }
  }
  if (ok === null) ok = "unknown";
  cache.set(key, ok);
  await sleep(250);
  return ok;
}

/* Which missing pictures are new, compared with the last report. A picture that was missing last
   time but couldn't be checked this time (site busy, or its page didn't render) is carried over in
   "notRechecked". Without that it fell off the list, and the next run called it new and went red
   for nothing (28 Dec 2026). */
function compare(report, last, rendered) {
  const known = [...(last.missing || []), ...(last.notRechecked || [])];
  const knownFiles = new Set(known.map(m => m.file));
  const missingNow = new Set(report.missing.map(m => m.file));
  const unknownNow = new Set(report.unknown.map(m => m.file));
  const carried = new Map();
  for (const m of known) {
    if (!missingNow.has(m.file) && (unknownNow.has(m.file) || !rendered.has(m.page))) carried.set(m.file, m);
  }
  report.notRechecked = [...carried.values()];
  report.newMissing = report.missing.filter(m => !knownFiles.has(m.file));
  report.fixedSinceLast = [...knownFiles].filter(f => !missingNow.has(f) && !carried.has(f));
}

(async () => {
  const seasons = fs.readdirSync(DIST)
    .map(f => (f.match(/^season_tickets_s(\d+)\.json$/) || [])[1]).filter(Boolean)
    .map(Number).filter(n => !RANGE || (n >= RANGE[0] && n <= (RANGE[1] || RANGE[0])))
    .sort((a, b) => a - b);
  const listing = serverListing();
  const cache = new Map();
  const report = { generated: new Date().toISOString(), scripts: JS_DIR ? "local " + JS_DIR : "live", listingFiles: listing.size,
                   pagesChecked: 0, imagesChecked: 0, missing: [], unknown: [], highlight: [], errors: [] };

  // A page script that breaks late is reported like any other page error, so the
  // rest of the seasons still get checked and the report is still written.
  let current = "";
  const rendered = new Set();
  process.on("unhandledRejection", e => report.errors.push(`${current}: ${(e && e.message) || e}`));

  for (const page of PAGES) {
    let script;
    try { script = await getScript(page.file); }
    catch (e) { report.errors.push(String(e.message || e)); continue; }
    let highlightDone = false;
    for (const season of seasons) {
      const where = `season-${season}/${page.kind}`;
      current = where;
      let w;
      try { w = await render(script, page, season); }
      catch (e) { report.errors.push(`${where}: ${e.message || e}`); continue; }
      report.pagesChecked++;
      rendered.add(where);
      process.stdout.write(`  ${where}\n`);
      const seen = new Set();
      for (const { src, name } of imagesOf(w)) {
        const abs = new URL(src, SITE);
        if (abs.origin !== SITE || !abs.pathname.startsWith(UPLOADS) || seen.has(abs.pathname)) continue;
        seen.add(abs.pathname);
        report.imagesChecked++;
        const rel = abs.pathname.slice(UPLOADS.length);
        let ok = await exists(rel, listing, cache);
        if (ok !== true && script.includes("emoteAvifRetry") && /^guide-images\/atom-shop\/emotes\/.+\.webp$/i.test(decodeURIComponent(rel)))
          ok = await exists(rel.replace(/\.webp$/i, ".avif"), listing, cache);
        if (ok === "unknown") report.unknown.push({ page: where, reward: name, file: decodeURIComponent(abs.pathname) });
        else if (!ok) report.missing.push({ page: where, reward: name, file: decodeURIComponent(abs.pathname) });
      }
      if (!highlightDone && w.document.querySelectorAll(".sbExpand__name").length) {
        const bad = await highlightCheck(w);
        if (bad) report.highlight.push(`${page.file} (${where}): ${bad}`);
        highlightDone = true;
      }
      await settle(w);
      w.close();
    }
  }

  // Pictures already missing last time are still listed (warnings), but only
  // NEW ones fail the run - a check that is red every day gets ignored.
  let last = {};
  if (BASELINE && fs.existsSync(BASELINE)) {
    try { last = JSON.parse(fs.readFileSync(BASELINE, "utf8")); }
    catch (e) { /* unreadable baseline: treat everything as new */ }
  }
  compare(report, last, rendered);

  const out = OUT;
  fs.mkdirSync(path.dirname(out), { recursive: true });
  fs.writeFileSync(out, JSON.stringify(report, null, 1) + "\n");

  console.log(`Checked ${report.pagesChecked} pages, ${report.imagesChecked} pictures (scripts: ${report.scripts}).`);
  for (const m of report.missing) console.log(`::warning title=Missing picture::${m.page} - ${m.reward}: ${m.file}`);
  for (const u of report.unknown) console.log(`::notice title=Could not check picture (site busy)::${u.page} - ${u.reward}: ${u.file}`);
  for (const h of report.highlight) console.log(`::error title=Search highlight broken::${h}`);
  for (const e of report.errors) console.log(`::error title=Page did not render::${e}`);
  for (const f of report.fixedSinceLast) console.log(`Fixed since last run: ${f}`);
  console.log(`${report.missing.length} missing (${report.newMissing.length} new), ${report.unknown.length} not checked, ` +
              `${report.highlight.length} highlight, ${report.errors.length} errors`);
  const bad = report.newMissing.length + report.highlight.length + report.errors.length;
  process.exit(bad ? 1 : 0);
})();
