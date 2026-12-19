"""
check_season_board.py - is a new season's scoreboard really finished?

Run this at the end of Brewmaster's new-season Bot Job (and any time a season
page looks wrong). It checks the repo against Brewmaster's board transcripts and
says PASS or FAIL for each thing the Season 27 job got stuck on (2 Dec 2026):

  1. tsv/season_rewards.tsv has a row for every card on every board page, with
     the same ticket costs and the same number of Fallout 1st badges per page.
  2. tsv/season_page_ranks.tsv has the "Reach Rank N" unlock for every page.
  3. tsv/fallout76_seasons.tsv has the bonus page unlock (rank + reward count).
  4. Every picture the season uses is on the server (data/server_listing.tsv).
  5. The legacy season that runs alongside has its re-run board priced
     (tsv/season_legacy_rerun_costs.tsv) with the same cards per page.
  6. dist/calculators/season_tickets_s{N}.json was rebuilt from the TSV
     (layout "pages", every card on a page, page unlock ranks present).
  7. Calculators: the regular pages cost exactly 2,475 tickets (Rank 100's worth),
     and all_seasons.json has the season's name and dates (both calculators and the
     S.C.O.R.E. page read it).
  8. Upcoming Rewards (this season and the legacy one): no reward listed twice, and
     every Fallout 1st badge agrees with the Scoreboard page.

It changes nothing. Exit code 0 = all PASS, 1 = something FAILed.

USAGE
    python tools/check_season_board.py --season 27
    python tools/check_season_board.py --season 27 --season-root "C:\\Users\\khickson\\OneDrive\\Guides and Stuff\\.Season Images"

The season folder is found under --season-root (default: %USERPROFILE%\\OneDrive\\
Guides and Stuff\\.Season Images) as "Season {N} - *". Transcripts:
    Season {N} - */s{N}_board_transcript.psv            page|name|cost|first
    Season {L} - */Season {L} - Legacy Ticket Prices (Season {N})/legacy_s{L}_board_transcript.psv
"""
from __future__ import annotations

import argparse
import csv
import json
import os
import sys
from collections import Counter, defaultdict
from pathlib import Path

REPO = Path(__file__).resolve().parents[1]
TSV = REPO / "tsv"


def read_tsv(p: Path) -> list[dict]:
    with open(p, encoding="utf-8-sig", newline="") as f:
        return list(csv.DictReader(f, delimiter="\t"))


def read_psv(p: Path) -> list[dict]:
    with open(p, encoding="utf-8-sig", newline="") as f:
        return [r for r in csv.DictReader(f, delimiter="|") if (r.get("page") or "").strip()]


def pkey(p: str) -> str:
    return str(p or "").strip().upper()


def by_page(rows, page_f, cost_f, first_f, first_true):
    out = defaultdict(lambda: {"costs": Counter(), "first": 0, "n": 0})
    for r in rows:
        g = out[pkey(r.get(page_f))]
        g["n"] += 1
        try:
            g["costs"][int(str(r.get(cost_f) or "0").strip() or 0)] += 1
        except ValueError:
            g["costs"]["?"] += 1
        if str(r.get(first_f) or "").strip().upper() in first_true:
            g["first"] += 1
    return out


def compare(label, board, data, results):
    ok = True
    for pg in sorted(set(board) | set(data), key=lambda k: (k.startswith("B"), int(k.lstrip("B") or 0))):
        b, d = board.get(pg), data.get(pg)
        if not b or not d:
            results.append(("FAIL", f"{label} page {pg}: on the {'board' if b else 'data'} only"))
            ok = False
            continue
        if b["n"] != d["n"] or b["costs"] != d["costs"]:
            results.append(("FAIL", f"{label} page {pg}: board {b['n']} cards {dict(b['costs'])} "
                                    f"vs data {d['n']} {dict(d['costs'])}"))
            ok = False
        if b["first"] != d["first"]:
            results.append(("FAIL", f"{label} page {pg}: board has {b['first']} Fallout 1st badges, "
                                    f"data has {d['first']} - look at the screenshots, then fix whichever is wrong"))
            ok = False
    if ok:
        results.append(("PASS", f"{label}: every page has the same cards, costs and 1st badges as the board"))


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--season", type=int, required=True)
    ap.add_argument("--season-root", default=os.path.join(
        os.environ.get("USERPROFILE", str(Path.home())), "OneDrive", "Guides and Stuff", ".Season Images"))
    a = ap.parse_args()
    n, root = a.season, Path(a.season_root)
    res: list[tuple[str, str]] = []

    rewards = [r for r in read_tsv(TSV / "season_rewards.tsv") if (r.get("seasonNumber") or "").strip() == str(n)]
    paged = [r for r in rewards if (r.get("page") or "").strip()]

    # 1. board transcript vs season_rewards.tsv
    folders = sorted(root.glob(f"Season {n} - *")) if root.exists() else []
    psv = folders[0] / f"s{n}_board_transcript.psv" if folders else None
    if not psv or not psv.exists():
        res.append(("FAIL", f"No board transcript s{n}_board_transcript.psv under {root}\\Season {n} - *"))
    else:
        compare(f"S{n} board", by_page(read_psv(psv), "page", "cost", "first", {"FIRST", "TRUE", "1ST"}),
                by_page(paged, "page", "cost", "isFirst", {"TRUE"}), res)

    # 2. page unlock ranks
    ranks = {pkey(r["page"]) for r in read_tsv(TSV / "season_page_ranks.tsv")
             if (r.get("seasonNumber") or "").strip() == str(n) and (r.get("unlockRank") or "").strip()}
    missing = sorted({pkey(r["page"]) for r in paged} - ranks)
    res.append(("FAIL", f"season_page_ranks.tsv: no unlock rank for S{n} page(s) {', '.join(missing)} "
                        "(the 'Reach Rank N To unlock this page' line on each screenshot)")
               if missing or not paged else
               ("PASS", f"season_page_ranks.tsv: all {len(ranks)} S{n} pages have their unlock rank"))

    # 3. bonus page unlock in fallout76_seasons.tsv
    srow = next((r for r in read_tsv(TSV / "fallout76_seasons.tsv")
                 if (r.get("SeasonNumber") or "").strip() == str(n)), None)
    if not srow:
        res.append(("FAIL", f"fallout76_seasons.tsv: no row for Season {n}"))
    elif not all((srow.get(k) or "").strip() for k in ("UnlockRequiredCount", "UnlockRankRequired", "UnlockLineText")):
        res.append(("FAIL", f"fallout76_seasons.tsv: S{n} is missing UnlockRequiredCount / UnlockRankRequired / "
                            "UnlockLineText (Bonus Page 2: 'Reach Rank 150 AND claim N more Season Reward(s)...')"))
    else:
        res.append(("PASS", f"fallout76_seasons.tsv: S{n} bonus unlock = rank {srow['UnlockRankRequired']} "
                            f"+ {srow['UnlockRequiredCount']} rewards"))

    # 4. pictures on the server
    listing = REPO / "data" / "server_listing.tsv"
    if listing.exists():
        have = {ln.split("\t", 1)[0].strip() for ln in listing.read_text(encoding="utf-8").splitlines()
                if ln and not ln.startswith("#")}
        # Resolve each URL the way the page does (src/asset_paths.py is the twin of
        # dfbnbAssetUrl in df-bnb-seasons.js: .webp -> .avif, shared folders, season-{N}/).
        sys.path.insert(0, str(REPO / "src"))
        try:
            from asset_paths import asset_url
        except Exception:
            asset_url = lambda u: u
        def on_server(u: str) -> bool:
            return asset_url(u).split("/wp-content/uploads/")[-1] in have
        noimg = [r["name"] for r in paged if not (r.get("imageUrl") or "").strip()]
        gone = [f"{r['name']} -> {asset_url(r['imageUrl'])}" for r in paged if (r.get("imageUrl") or "").strip()
                and not on_server(r["imageUrl"])]
        if gone:
            res.append(("FAIL", f"{len(gone)} picture(s) not on the server: " + "; ".join(gone)))
        if noimg:
            res.append(("WARN", f"{len(noimg)} card(s) with no picture at all: {', '.join(noimg)}"))
        if not gone and not noimg:
            res.append(("PASS", "every card's picture is on the server"))
        # df-bnb-seasons.js reads season-{N}/AVIF/gallery.json, then falls back to season-{N}/gallery.json
        gal = [f"season_images/season-{n}/AVIF/gallery.json", f"season_images/season-{n}/gallery.json"]
        res.append(("PASS", "gallery is on the server") if any(g in have for g in gal) else
                   ("FAIL", f"gallery not on the server ({gal[0]}) - run sync_season_gallery_to_site.ps1 -Season {n}, "
                            "then tools/list_server_images.py"))
    else:
        res.append(("WARN", "data/server_listing.tsv missing - run tools/list_server_images.py"))

    # 5. legacy season running alongside
    starts = {}
    srows = read_tsv(TSV / "fallout76_seasons.tsv")
    start = (srow or {}).get("StartDate", "").strip()
    for lg in read_tsv(TSV / "legacy_seasons.tsv"):
        vals = list(lg.values())
        if any(str(v).strip() == start for v in vals) or f"Season {n}" in " ".join(str(v) for v in vals):
            num = next((str(v).strip() for v in vals if str(v).strip().isdigit()), None)
            if num:
                starts[num] = lg
    for L in starts:
        lt = list(root.glob(f"Season {L} - */Season {L} - Legacy Ticket Prices (Season {n})/legacy_s{L}_board_transcript.psv")) \
            + list(root.glob(f"Season {n} - */Season {n} - Legacy Season {L}*/legacy_s{L}_board_transcript.psv"))
        costs = [r for r in read_tsv(TSV / "season_legacy_rerun_costs.tsv") if (r.get("seasonNumber") or "").strip() == L]
        if not costs:
            res.append(("FAIL", f"Legacy Season {L}: no rows in season_legacy_rerun_costs.tsv - price its re-run board, "
                                "then run src/apply_legacy_rerun_board.py"))
        elif not lt:
            res.append(("WARN", f"Legacy Season {L}: priced, but its board transcript wasn't found to compare"))
        else:
            compare(f"Legacy S{L} board", by_page(read_psv(lt[0]), "page", "cost", "first", {"FIRST", "TRUE", "1ST"}),
                    by_page(costs, "page", "cost", "isFirst", {"TRUE"}), res)

    # 6. built JSON
    jp = REPO / "dist" / "calculators" / f"season_tickets_s{n}.json"
    if not jp.exists():
        res.append(("FAIL", f"{jp.name} missing - run python src/build_season_rewards.py"))
    else:
        j = json.loads(jp.read_text(encoding="utf-8"))
        items = j.get("items") or []
        bad = [i.get("name") for i in items if not str(i.get("page") or "").strip()]
        if j.get("layout") != "pages" or bad or len(items) != len(paged) or not j.get("pages"):
            res.append(("FAIL", f"{jp.name} is stale or not built from the TSV (layout {j.get('layout')!r}, "
                                f"{len(items)} items vs {len(paged)} rows, {len(bad)} without a page). "
                                "Run python src/build_season_rewards.py, or push and check the "
                                "'Build Season Rewards Data' workflow went green"))
        else:
            res.append(("PASS", f"{jp.name}: {len(items)} cards on {len(j['pages'])} pages"))

    # 7. calculators (20 Dec 2026)
    def cost(r):
        try:
            return int((r.get("cost") or "0").strip() or 0)
        except ValueError:
            return 0
    regular = sum(cost(r) for r in paged if not pkey(r["page"]).startswith("B"))
    bonus1 = sum(cost(r) for r in paged if pkey(r["page"]) == "B1")
    res.append(("PASS" if regular == 2475 else "FAIL",
                f"ticket costs: regular pages total {regular:,} (should be 2,475), Bonus Page 1 {bonus1:,}"))
    ap_ = REPO / "dist" / "calculators" / "all_seasons.json"
    seasons = json.loads(ap_.read_text(encoding="utf-8")).get("seasons", []) if ap_.exists() else []
    me = next((s for s in seasons if s.get("number") == n), None)
    ok = bool(me and me.get("name") and me.get("startDate") and me.get("endDate"))
    res.append(("PASS" if ok else "FAIL",
                f"all_seasons.json: S{n} " + (f"{me['name']}, {me['startDate']} to {me['endDate']}"
                + (" (estimated)" if me.get("endDateEstimated") else "") if ok else
                "is missing or has no name/dates - the calculators will show the wrong season")))

    # 8. Upcoming Rewards: doubles and 1st badges (20 Dec 2026: S4 and S10 listed every
    #    returning reward twice, and 38 badges disagreed with the boards)
    for num in [str(n)] + sorted(starts):
        up = REPO / "dist" / "calculators" / f"upcoming_rewards_s{num}.json"
        if not up.exists():
            continue
        items = json.loads(up.read_text(encoding="utf-8")).get("items") or []
        names = Counter((i.get("name") or "").strip().lower() for i in items)
        doubles = [k for k, v in names.items() if v > 1]
        res.append(("FAIL" if doubles else "PASS",
                    f"Upcoming Rewards S{num}: " + (f"{len(doubles)} reward(s) listed twice: {', '.join(doubles[:8])}"
                    if doubles else f"{len(items)} rewards, none listed twice")))
        badge = defaultdict(set)
        for r in read_tsv(TSV / "season_rewards.tsv"):
            if (r.get("seasonNumber") or "").strip() == num and (r.get("page") or "").strip():
                badge[(r.get("name") or "").strip().lower()].add((r.get("isFirst") or "").strip().upper() == "TRUE")
        wrong = [i["name"] for i in items
                 if len(badge.get(i["name"].strip().lower(), ())) == 1
                 and bool(i.get("falloutFirst")) not in badge[i["name"].strip().lower()]]
        res.append(("FAIL" if wrong else "PASS", f"Upcoming Rewards S{num}: " +
                    (f"Fallout 1st badge differs from the Scoreboard on {', '.join(wrong[:8])}" if wrong else
                     "Fallout 1st badges agree with the Scoreboard")))

    for status, msg in res:
        print(f"{status:4}  {msg}")
    fails = sum(1 for s, _ in res if s == "FAIL")
    print(f"\n{'ALL PASS' if not fails else f'{fails} FAIL'} - Season {n}")
    return 1 if fails else 0


if __name__ == "__main__":
    sys.exit(main())
