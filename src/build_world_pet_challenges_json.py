#!/usr/bin/env python3
"""
build_world_pet_challenges_json.py

Builds dist/world_pet_challenges.json — the data feed for the World Pets ->
World Pet Challenges page (/df/pets/world-pets/world-pet-challenges/).

Per the challenge-style-guide decision (June 2026), the 20 lifetime World Pet
challenges were moved OFF the hand-authored ch()/CHALLENGES_LIST array in
df-bnb-world-pets.js and onto a generated contract, so new tiers appear from a
TSV re-run. Everything factual (FormID, name, required count, conditions) comes
from the CHAL/CNDF exports; only the editorial how-to `desc` and `reward`
summary live in the OVERLAY below (ported verbatim from the old hand-authored
list). Conditions are leaf-expanded through CNDF condition-forms exactly like
build_challenges_json_v3.py (e.g. species check -> HasKeyword CampPets_Cat).

Architecture (matches every other world-pet page):
  xEdit TSV exports -> this script -> dist/world_pet_challenges.json -> df-bnb-world-pets.js

Usage:
  python build_world_pet_challenges_json.py [--tsv-dir tsv] [--out-dir dist]
"""

import csv, glob, os, re, json, argparse, datetime
from pathlib import Path
import tsv_source          # one resolver for every export selection

parser = argparse.ArgumentParser()
parser.add_argument("--tsv-dir", default="tsv",  help="Folder containing TSV exports")
parser.add_argument("--out-dir", default="dist", help="Output folder for JSON files")
args = parser.parse_args()
TSV_DIR = Path(args.tsv_dir)
OUT_DIR = Path(args.out_dir)
OUT_DIR.mkdir(parents=True, exist_ok=True)

# ---------------------------------------------------------------------------
# TSV helpers
# ---------------------------------------------------------------------------
_MONTH_ORDER = {
    "jan": 1, "january": 1, "feb": 2, "february": 2, "mar": 3, "march": 3,
    "apr": 4, "april": 4, "may": 5, "jun": 6, "june": 6, "jul": 7, "july": 7,
    "aug": 8, "august": 8, "sep": 9, "sept": 9, "september": 9, "oct": 10,
    "october": 10, "nov": 11, "november": 11, "dec": 12, "december": 12,
}

def _filename_date_key(path):
    """Chronological sort key for an export filename.

    Delegates to tsv_source so all 22 copies of this helper agree, and so PTS
    filenames (ACTI_Export_PTS_2026-08-22_0925.tsv) stop scoring as "undated".
    """
    return tsv_source.export_key(path)

_SIDECAR_RE = re.compile(r'_\d{4}_.+\.tsv$', re.IGNORECASE)

def _drop_sidecars(pattern, files):
    """Exclude sidecar tables unless the pattern actually asked for one.

    KYWD_Export_June_2026.tsv (FormID / EDID / FULL_Name) and
    KYWD_Export_June_2026_Refs.tsv (KeywordFormID / RefIndex / …) sort equal on
    year+month, so the mtime tiebreaker picked the Refs file — which has no
    FormID column, so kywd_by_fid came out EMPTY and every species check
    shipped as HasKeyword(0079AF1C [FORM:0079AF1C]) instead of HasKeyword(Dog).
    This build has no inline-name fallback: its species checks are raw
    little-endian byte refs resolved through FUNC_INDEX, so the table is the
    only source of the name.

    A pattern naming its own suffix (…_*_Entries.tsv) is left alone."""
    if re.search(r'_\*_[A-Za-z]', pattern) or not pattern.endswith("*.tsv"):
        return files
    main = [f for f in files if not _SIDECAR_RE.search(os.path.basename(f))]
    return main or files

def newest(pattern):
    """Pick the most recent file matching *pattern*.
    Primary sort: parsed year+month from filename (reliable on GitHub Actions
    where git checkout mtimes vary by checkout order, not commit date).
    Tiebreaker: file mtime (useful on local machines)."""
    fs = _drop_sidecars(pattern, glob.glob(str(TSV_DIR / pattern)))
    if not fs:
        return None
    fs.sort(key=lambda x: (_filename_date_key(x), os.path.basename(x)))
    return fs[-1]

def read_tsv(path):
    if not path or not os.path.exists(path): return []
    with open(path, encoding="utf-8", errors="replace") as f:
        return list(csv.DictReader(f, delimiter="\t"))

def pick(row, *keys, default=""):
    for k in keys:
        if k in row and row[k] not in (None, ""): return row[k]
    return default

def safe_int(v, d=None):
    try: return int(str(v).strip())
    except Exception: return d

CHAL = read_tsv(newest("CHAL_Export_*.tsv"))
CNDF = read_tsv(newest("CNDF_Export_*.tsv"))
KYWD = read_tsv(newest("KYWD_Export_*.tsv"))
ENTM = read_tsv(newest("ENTM_Export_*.tsv"))
MISC = read_tsv(newest("MISC_Export_*.tsv"))

# ---------------------------------------------------------------------------
# Current reward amounts — GMRW (reward record) -> NAM8 caps GLOB.
# The CHAL MNAM "Reward Display" text is authored separately and went stale in
# the Sept 2026 PTS (MNAM still says "Caps (10)" / "Caps (100)" while the GLOBs
# the GMRW actually pays out were raised to 50 / 300). The GMRW + GLOB pair is
# what the game awards, so it wins over MNAM when present.
# ---------------------------------------------------------------------------
def _read_filtered(path, keep):
    if not path or not os.path.exists(path):
        return []
    with open(path, encoding="utf-8", errors="replace") as f:
        return [r for r in csv.DictReader(f, delimiter="\t") if keep(r)]

GMRW = _read_filtered(newest("GMRW_Export_*.tsv"),
                      lambda r: "WorldPets_ChallengeReward" in (r.get("EDID") or ""))
GLOB_WP = _read_filtered(newest("GLOB_Export_*.tsv"),
                         lambda r: "WorldPets" in (r.get("EDID") or ""))
glob_val_by_fid = {}
for r in GLOB_WP:
    try:
        glob_val_by_fid[(r.get("FormID") or "").upper()] = float(r.get("FLTV") or "")
    except ValueError:
        pass

def _fmt_amount(v):
    return f"{int(v):,}" if float(v).is_integer() else f"{v:g}"

gmrw_reward_by_chal = {}          # CHAL FormID -> "300 Caps"
for g in GMRW:
    caps_ref = (g.get("NAM8_CapsGlobal") or "").split(":")[0].upper()
    cur = g.get("QRCO_CurrencyObject") or ""
    if not caps_ref or caps_ref not in glob_val_by_fid:
        continue
    unit = "Caps" if ("Caps" in cur or not cur) else cur.split(":")[1] if ":" in cur else cur
    label = f"{_fmt_amount(glob_val_by_fid[caps_ref])} {unit}"
    for k, v in g.items():
        if k and k.startswith("Ref") and v and v.endswith(":CHAL"):
            gmrw_reward_by_chal[v.split(":")[0].upper()] = label

# ---------------------------------------------------------------------------
# Atoms rewards (Kat, 9 Dec 2026: the "no reward" tiers pay Atoms in game).
# Atoms are granted by the server, not by a GMRW, so these CHALs have a blank
# MNAM and no reward record. Their amounts are still in the ESM as retired
# GLOBs: zzz_WorldPets_ChallengeReward_Lifetime_<line><tier>_Atoms (20 / 40).
# Matched by name: "AnyPet_" is dropped and "Kills" == "Kill" so
# PetKills01 lines up with AnyPet_PetKill01.
# ---------------------------------------------------------------------------
def _atoms_key(tok):
    t = re.sub(r"anypet_", "", tok.lower())
    return re.sub(r"kills(\d+)$", r"kill\1", t)

atoms_by_key = {}                 # normalised "<line><tier>" -> "20 Atoms"
for r in GLOB_WP:
    m = re.match(r"^(?:zzz_)?WorldPets_ChallengeReward_Lifetime_(.+)_Atoms$", r.get("EDID") or "", re.I)
    if not m:
        continue
    try:
        atoms_by_key[_atoms_key(m.group(1))] = f"{_fmt_amount(float(r.get('FLTV') or ''))} Atoms"
    except ValueError:
        pass

ATOMS_NOTE = ("Atoms are paid by Bethesda's server, so the amount comes from the "
              "challenge's reward value in the game files.")

# ---------------------------------------------------------------------------
# Title rewards — the tier-3 challenges pay a Player Title or a C.A.M.P. Title
# (CHAL MNAM "Player Title: Veterinarian" / "C.A.M.P. Title: Cattery"). Look the
# title up in the PLYT / CMPT exports (WorldPets records only) so the reward
# carries its real prefix / suffix and EDID. The page's title-art script reads
# reward_items[].name + .edid and puts the right name-tag picture on it.
# ---------------------------------------------------------------------------
def _title_index():
    idx = {}
    for kind, pat, ed_keys, name_keys, pre_keys in (
        ("player", "PLYT_Export_*.tsv", ("EDID - Editor ID", "EDID"), ("ANAM - Male Title", "ANAM"), ("PTPR - Is Prefix", "PTPR")),
        ("camp",   "CMPT_Export_*.tsv", ("EDID",), ("ANAM",), ("PTPR",)),
    ):
        for r in read_tsv(newest(pat)):
            ed = pick(r, *ed_keys)
            if "WorldPets" not in ed or ed.lower().startswith("zzz"):
                continue
            nm = pick(r, *name_keys).strip()
            if nm:
                idx[(kind, nm.lower())] = {
                    "edid": ed,
                    "affix": "prefix" if pick(r, *pre_keys).strip().lower() == "true" else "suffix",
                }
    return idx

TITLE_IDX = _title_index()
TITLE_RE = re.compile(r"^\s*(player|c\.?a\.?m\.?p\.?)\s+title\s*:\s*(.+?)\s*$", re.I)

def reward_items_for(reward):
    """[{name, edid, kind}] for the Reward card. Titles get their affix in the
    name ("Player Title Prefix: Veterinarian") so the title-art script picks the
    right blank / real art."""
    m = TITLE_RE.match(reward or "")
    if not m:
        return [{"name": reward, "kind": "currency"}] if reward else []
    kind = "player" if m.group(1).lower().startswith("p") else "camp"
    title = m.group(2).strip().strip('"')
    hit = TITLE_IDX.get((kind, title.lower()), {})
    label = ("Player Title" if kind == "player" else "C.A.M.P. Title") + \
        (" " + hit["affix"].capitalize() if hit.get("affix") else "")
    return [{"name": f"{label}: {title}", "edid": hit.get("edid", ""), "kind": f"{kind}-title"}]

kywd_by_fid = {pick(r, "FormID").upper(): r for r in KYWD if pick(r, "FormID")}
cndf_by_fid = {pick(r, "FormID").upper(): r for r in CNDF if pick(r, "FormID")}
entm_by_fid = {pick(r, "FormID"): r for r in ENTM if pick(r, "FormID")}
misc_by_fid = {pick(r, "FormID"): r for r in MISC if pick(r, "FormID")}

KNOWN_FID_NAMES = {"0000000F": "Caps"}

def resolve_name_from_fid(fid):
    if not fid: return ""
    fid = fid.strip().upper()
    if fid in KNOWN_FID_NAMES: return KNOWN_FID_NAMES[fid]
    if fid in kywd_by_fid: return pick(kywd_by_fid[fid], "FULL_Name", "EDID") or fid
    if fid in misc_by_fid: return pick(misc_by_fid[fid], "FULL", "EDID") or fid
    if fid in entm_by_fid: return pick(entm_by_fid[fid], "FULL", "NNAM") or fid
    return fid

# ---------------------------------------------------------------------------
# xEdit-format condition decode with CNDF leaf-expansion
# (kept identical to build_challenges_json_v3.conditions_display)
# ---------------------------------------------------------------------------
# Condition functions xEdit has no name for (it stops at 938, HasActiveChallenge).
# Named from the game's own function list in Fallout76.exe (PTS, 14 Nov 2026):
# ... HasActiveChallenge, LocationHasEventQuest, PlayerHasQuestInList,
# HasActivePet ("Does the subject player currently have an active pet?"),
# GetPetLevel ("Gets the level of the defined pet"). 940 takes an optional pet
# keyword (none = any pet); 941 takes the pet keyword.
FUNC_INDEX = {"940": "HasActivePet", "941": "GetPetLevel"}

def _fid_from_bytes(b):
    parts = str(b or "").strip().split()
    if len(parts) == 4 and all(re.fullmatch(r"[0-9A-Fa-f]{2}", p) for p in parts):
        return "".join(reversed([p.upper() for p in parts]))
    return None

def _fmt_cond_value(v):
    try:
        f = float(v); return str(int(f)) if f == int(f) else f"{f:.6f}"
    except Exception:
        return str(v or "").strip()

def _cond_param_label(param):
    p = str(param or "").strip()
    ref_m = re.search(r'\[(\w+):([0-9A-Fa-f]+)\]', p)
    if ref_m:
        rec, fid = ref_m.group(1), ref_m.group(2).upper()
        qm = re.search(r'"([^"]+)"', p)
        em = re.match(r'([A-Za-z0-9_]+)\s*[\["]', p)
        hint = qm.group(1) if qm else (em.group(1) if em else "")
        resolved = resolve_name_from_fid(fid)
        disp = resolved if (resolved and resolved != fid) else hint
        return (disp or hint or fid), f"[{rec}:{fid}]"
    fid = _fid_from_bytes(p)
    if fid:
        resolved = resolve_name_from_fid(fid)
        sig = "KYWD" if fid in kywd_by_fid else "FORM"
        return (resolved if resolved and resolved != fid else fid), f"[{sig}:{fid}]"
    return p, ""

def _cndf_conditions(row):
    out = []
    count = safe_int(pick(row, "CondCount"), 76) or 76
    for i in range(1, min(count + 1, 77)):
        c = pick(row, f"Cond{i}")
        if c: out.append(c)
    return out

def _is_null_leaf(line):
    return bool(re.search(r'\[(?:FORM|KYWD):0+\]', line) or re.search(r'\(0+\s', line))

# Comparison = the first 3 characters of the xEdit type field. Matched against the
# raw CTDA bytes in the PTS SeventySix.esm (24 Nov 2026): 100 =, 000 !=, 010 >,
# 110 >=, 001 <, 101 <=. (Kill a Festive Scorched is "HasKeyword(...) > 0", not "= 0".)
_CMP_OP = {"100": "=", "000": "!=", "010": ">", "110": ">=", "001": "<", "101": "<="}

def decode_condition(cond_str, _seen=None):
    if _seen is None: _seen = set()
    s = str(cond_str or "").strip()
    if not s: return []
    if "|" not in s:
        return [re.sub(r'^(Top|More|And|Or):', '', s).strip()]
    parts = s.split("|")
    value = _fmt_cond_value(parts[1] if len(parts) > 1 else "")
    op = _CMP_OP.get((parts[0] or "").strip()[:3], "=")
    func = FUNC_INDEX.get((parts[2] if len(parts) > 2 else "").strip(),
                          (parts[2] if len(parts) > 2 else "").strip())
    param = parts[5] if len(parts) > 5 else ""
    runon = (parts[9].strip() if len(parts) > 9 else "") or "Subject"
    prefix = "." if runon == "Subject" else f"{runon}."
    if func == "IsTrueForConditionForm":
        ref_m = re.search(r'\[CNDF:([0-9A-Fa-f]+)\]', param)
        if ref_m:
            cfid = ref_m.group(1).upper()
            if cfid not in _seen and cfid in cndf_by_fid:
                _seen.add(cfid)
                leaves = []
                for ic in _cndf_conditions(cndf_by_fid[cfid]):
                    leaves.extend(decode_condition(ic, _seen))
                meaningful = [l for l in leaves if not _is_null_leaf(l)]
                if meaningful:
                    return meaningful
    disp, ref = _cond_param_label(param)
    if ref:  return [f"{prefix}{func}({disp} {ref}) {op} {value}"]
    if disp: return [f"{prefix}{func}({disp}) {op} {value}"]
    return [f"{prefix}{func}() {op} {value}"]

def conditions_display(conditions):
    out, seen = [], set()
    for c in (conditions or []):
        cs = str(c or "")
        if "IsFalloutWorlds" in cs or "GetIsForm" in cs:
            continue
        for line in decode_condition(cs):
            if line and line not in seen:
                seen.add(line); out.append(line)
    return out

def extract_conditions(row):
    conds = []
    count = safe_int(pick(row, "CondCount"), 52) or 52
    for i in range(1, min(count + 1, 53)):
        c = pick(row, f"Cond{i}")
        if c: conds.append(c)
    return conds

# ---------------------------------------------------------------------------
# Editorial overlay
# ---------------------------------------------------------------------------
OVERLAY = {
    "AnyPet_ActivatePet01":   ("Activate a World Pet from your Pip-Boy. Only one pet can be active at a time.", "50 Caps"),
    "AnyPet_GivePetCommand01":("Issue a command to your active pet from the Pet Command Wheel (Follow, Stay, Attack or Protect).", "50 Caps"),
    "AnyPet_HealPet01":       ("Heal your active pet with a Stimpak when it is hurt or wounded.", ""),
    "AnyPet_HealPet02":       ("Heal your active pet with a Stimpak when it is hurt or wounded.", ""),
    "AnyPet_HealPet03":       ("Heal your active pet with a Stimpak when it is hurt or wounded.", ""),
    "AnyPet_PetKill01":       ("Your active World Pet's own attack (its bite or claws) has to land the killing blow. Your own kills don't count, even with your pet beside you. Any creature, critter or enemy NPC counts.", ""),
    "AnyPet_PetKill02":       ("Your active World Pet's own attack (its bite or claws) has to land the killing blow. Your own kills don't count, even with your pet beside you. Any creature, critter or enemy NPC counts.", ""),
    "AnyPet_PetKill03":       ("Your active World Pet's own attack (its bite or claws) has to land the killing blow. Your own kills don't count, even with your pet beside you. Any creature, critter or enemy NPC counts.", ""),
    "Cat_CatchFish01":        ("Catch fish while a Pet Cat is your active World Pet.", "300 Caps"),
    "Cat_CatchFish02":        ("Catch fish while a Pet Cat is your active World Pet.", ""),
    "Cat_CatchFish03":        ("Catch fish while a Pet Cat is your active World Pet.", ""),
    "Dog_BountyHunt01":       ("Complete Grunt Hunts or Head Hunts while a Pet Dog is active.", "300 Caps"),
    "Dog_BountyHunt02":       ("Complete Grunt Hunts or Head Hunts while a Pet Dog is active.", ""),
    "Dog_BountyHunt03":       ("Complete Grunt Hunts or Head Hunts while a Pet Dog is active.", ""),
    "Radhog_CollectFlux01":   ("Collect Flux while a Pet Radhog is active.", "300 Caps"),
    "Radhog_CollectFlux02":   ("Collect Flux while a Pet Radhog is active.", ""),
    "Radhog_CollectFlux03":   ("Collect Flux while a Pet Radhog is active.", ""),
    "Deathclaw_InfestationKills01": ("Kill Infestation enemies while a Pet Deathclaw is active.", "300 Caps"),
    "Deathclaw_InfestationKills02": ("Kill Infestation enemies while a Pet Deathclaw is active.", ""),
    "Deathclaw_InfestationKills03": ("Kill Infestation enemies while a Pet Deathclaw is active.", ""),
}

SPECIES = {
    "AnyPet":    ("Any Pet",   "Any World Pet"),
    "Cat":       ("Cat",       "Pet Cat"),
    "Dog":       ("Dog",       "Pet Dog"),
    "Radhog":    ("Radhog",    "Pet Radhog"),
    "Deathclaw": ("Deathclaw", "Pet Deathclaw"),
}
GROUP_ORDER = ["Any Pet", "Cat", "Dog", "Radhog", "Deathclaw"]
ROMAN = {1: "I", 2: "II", 3: "III"}
PREFIX = "WorldPets_Challenge_Lifetime_"

def species_key(edid):
    tail = edid[len(PREFIX):]
    return tail.split("_", 1)[0]

def line_base(edid):
    return re.sub(r"\d+$", "", edid)

def tier_num(edid):
    m = re.search(r"(\d+)$", edid)
    return safe_int(m.group(1)) if m else None

# ---------------------------------------------------------------------------
# Build the 20 items
# ---------------------------------------------------------------------------
wp_rows = [r for r in CHAL if pick(r, "EDID").startswith(PREFIX)]

line_counts = {}
for r in wp_rows:
    line_counts[line_base(pick(r, "EDID"))] = line_counts.get(line_base(pick(r, "EDID")), 0) + 1

groups_map = {label: [] for label in GROUP_ORDER}
total = 0
for r in wp_rows:
    edid = pick(r, "EDID")
    tail = edid[len(PREFIX):]
    sp = species_key(edid)
    group_label, active_pet = SPECIES.get(sp, (sp, sp))
    multi = line_counts[line_base(edid)] > 1
    tnum = tier_num(edid)
    tier = tnum if (multi and tnum in (1, 2, 3)) else 0
    type_label = f"Tier {ROMAN[tier]}" if tier else "Lifetime"
    desc, reward = OVERLAY.get(tail, ("", ""))
    # MNAM (Reward Display) was added to the CHAL export in July 2026, after this
    # build was written, so the page was showing "No rewards listed" on 14 of 20
    # rows while the record itself named a real reward — every tier-3 challenge
    # pays a title (Player Title: Veterinarian, C.A.M.P. Title: Cattery, …).
    # Per the challenge-style-guide, MNAM is the record's own reward text and
    # wins; the editorial OVERLAY is the fallback. Guard the corrupt-MNAM case
    # the same way the main build does — reject a string with no letter or digit
    # rather than printing mojibake.
    mnam = pick(r, "MNAM")
    if mnam and re.search(r"[A-Za-z0-9]", mnam):
        reward = mnam
    # The GMRW actually paid out wins over MNAM (see gmrw_reward_by_chal).
    paid = gmrw_reward_by_chal.get(pick(r, "FormID").upper())
    if paid:
        reward = paid
    atoms_note = ""
    # CUT-CONTENT GUARD: a zzz_ record is cut content everywhere else on the site
    # (plan_sources.is_cut_content). It is used here ONLY as an amount, and only
    # when ALL of these hold — so no cut record is ever listed or rewarded:
    #   * the CHAL itself is live (not zzz_ / CUT_) and is on this page,
    #   * it has no MNAM and no GMRW (nothing live says what it pays),
    #   * the retired GLOB names this exact challenge line + tier and ends _Atoms.
    # Bethesda moved Atoms payouts to the server and retired the GLOBs, so the
    # zzz_ value is the only number in the files (Kat confirmed Atoms in game).
    if not reward and not re.match(r"^(zzz|cut)_", edid, re.I):
        _atoms = atoms_by_key.get(_atoms_key(tail))
        if _atoms:
            reward, atoms_note = _atoms, ATOMS_NOTE
    required = pick(r, "TNAM")
    item = {
        "form_id":   pick(r, "FormID"),
        "edid":      edid,
        "record":    "CHAL",
        "name":      pick(r, "FULL"),
        "group":     group_label,
        "active_pet": active_pet,
        "tier":      tier,
        "type_label": type_label,
        "required":  safe_int(required, required) if required not in ("", "0") else required,
        "counter":   pick(r, "SNAM").lstrip(),
        "desc":      desc,
        "reward":    reward,
        "reward_items": reward_items_for(reward),
        "reward_source": "atoms_retired_glob" if atoms_note else "",
        # Tiers with no MNAM / GMRW pay Atoms (server-granted, amount from the
        # zzz_ GLOB above). Only a tier with none of these says "No reward".
        "reward_note": (atoms_note if reward else
                        "No reward for this tier."),
        "scope":     "Lifetime",
        "classification": pick(r, "CNAM").strip() or "Lifetime",
        "conditions_display": conditions_display(extract_conditions(r)),
    }
    groups_map.setdefault(group_label, []).append(item)
    total += 1

# ---------------------------------------------------------------------------
# Daily / Weekly S.C.O.R.E. pet challenges (Kat, 24 Nov 2026): one group each,
# listed for reference only. They reset, so the page greys their tick boxes out
# and leaves them out of the progress count ("rotation": true).
# Picked by EDID: SCORE_Challenge_<Daily|Weekly>_..._(World)Pet...
# ---------------------------------------------------------------------------
ROT_RE = re.compile(r"^SCORE_Challenge_(Daily|Weekly)_.*(WorldPet|AnyPet)", re.I)
PET_KILL = ("Your active World Pet's own attack (its bite or claws) has to land the killing blow. "
            "Your own kills don't count, even with your pet beside you.")
ROT_DESC = [   # first match wins; checked against each record's conditions
    (r"_Kill_Cultists_", PET_KILL + " Only Cultists killed during The Mothman Equinox event count."),
    (r"_Kill_SuperMutant_", PET_KILL + " Only Super Mutants killed during Fasnacht Day count."),
    (r"_Kill_WorldPet_Scorched_Festive", PET_KILL + " Only Festive Scorched count."),
    (r"_Kill_", PET_KILL + " Any creature, critter or enemy NPC counts."),
    (r"_DealDamage_", "Damage from your active World Pet's own attacks (its bite or claws) counts. Damage you deal yourself doesn't."),
    (r"_TravelDistance_", "Travel on foot while you have a World Pet out."),
    (r"_XP_", "Earn XP while you have a World Pet out."),
    (r"_Heal_", "Heal your active pet with a Stimpak when it is hurt or wounded."),
    (r"_GivePetCommand", "Give your active pet a command from the Pet Command Wheel (Follow, Stay, Attack or Protect)."),
    (r"_Emote_", "Use any emote while you have a World Pet out."),
    (r"_Event_Activity_", "Complete a public event or activity while you have a World Pet out."),
    (r"_QuestComplete_WorldPet_Fasnacht", "Complete the Fasnacht Day event while you have a World Pet out."),
    (r"_QuestComplete_WorldPet_MothmanEquinox", "Complete The Mothman Equinox event while you have a World Pet out."),
]
rot_groups = {"Daily": [], "Weekly": []}
for r in CHAL:
    edid = pick(r, "EDID")
    m = ROT_RE.match(edid)
    if not m or edid.lower().startswith("zzz"):
        continue
    scope = m.group(1).capitalize()
    desc = next((d for rx, d in ROT_DESC if re.search(rx, edid, re.I)), "")
    epic = "_Epic" in edid
    required = pick(r, "TNAM")
    rot_groups[scope].append({
        "form_id":   pick(r, "FormID"),
        "edid":      edid,
        "record":    "CHAL",
        "name":      pick(r, "FULL"),
        "group":     scope,
        "active_pet": "Any World Pet",
        "tier":      0,
        "type_label": ("Epic " if epic else "") + scope,
        "required":  safe_int(required, required) if required not in ("", "0") else required,
        "counter":   pick(r, "SNAM").lstrip(),
        "desc":      desc,
        "reward":    "S.C.O.R.E.",
        "reward_items": [{"name": "S.C.O.R.E.", "kind": "score"}],
        "reward_note": "",
        "scope":     scope,
        "classification": pick(r, "ENAM").strip() or scope,
        "rotation":  True,
        "conditions_display": conditions_display(extract_conditions(r)),
    })

groups = []
# Site rule: Daily -> Weekly first, then the lifetime groups.
for label in ("Daily", "Weekly"):
    # Normal challenges A-Z first, then every Epic one A-Z at the bottom (Kat, 25 Nov).
    items = sorted(rot_groups[label], key=lambda x: ("_Epic" in x["edid"], x["name"].replace("Epic - ", "").lower(), x["edid"]))
    if items:
        groups.append({"name": label, "rotation": True, "challenges": items})
for label in GROUP_ORDER:
    items = sorted(groups_map.get(label, []), key=lambda x: x["edid"])
    if items:
        groups.append({"name": label, "challenges": items})

output = {
    "generated": datetime.datetime.utcnow().isoformat() + "Z",
    "source": "CHAL/CNDF TSV exports (build_world_pet_challenges_json.py)",
    "total": total,
    "groups": groups,
}

out_path = OUT_DIR / "world_pet_challenges.json"
with open(out_path, "w", encoding="utf-8") as f:
    json.dump(output, f, indent=2, ensure_ascii=False)

print(f"[world-pet-challenges] wrote {out_path}  ({total} lifetime challenges, {len(groups)} groups)")
for g in groups:
    print(f"    {g['name']}: {len(g['challenges'])}")
