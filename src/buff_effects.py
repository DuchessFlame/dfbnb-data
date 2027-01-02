"""buff_effects.py - Output & Effects for CAMP buff stations, read from the game files.

Every number on the Player Buffs / Instruments / Services Output & Effects
comes from here (Duchess, 17 Dec 2026: "it needs numbers and figures"):

  item (FURN / ACTI)  --VMAD script properties-->  buff SPEL + cooldown SPEL
                      --Buff Spell tech row------>  buff SPEL (keyword / perk path)
  SPEL effects  ->  MGEF (archetype, actor value, description)
                ->  magnitude: MAGG global (GLOB) or EFIT magnitude
                ->  duration:  DURG global (GLOB) or EFIT duration
                ->  conditions (GetIsPlayerGhoul, WornHasKeyword ...)
  AVIF FULL     ->  the stat's in-game name ("Action Point Regen")

The cooldown row is the duration of the item's CooldownSpell (VMAD), so a new
or changed cooldown shows up on its own. No figure is typed in here.
"""
from __future__ import annotations

import re

_SPECIAL = {"Strength", "Perception", "Endurance", "Charisma", "Intelligence", "Agility", "Luck"}
_FID = re.compile(r"\b([0-9A-F]{8})\b")


def _num(x):
    try:
        return float(str(x).strip() or 0)
    except ValueError:
        return 0.0


def _n(v):
    v = round(v, 2)
    return str(int(v)) if v == int(v) else str(v)


def player_cooldown_note(spell_name, seconds):
    """Note for a machine whose script puts its cooldown SPEL on the player and
    checks the player for the CooldownKeyword (Duchess, 2 Jan 2027). Every
    machine that casts the same spell shares the timer, so the group is named
    from the spell: "Sunset Sarsaparilla Vending Machine Cooldown"."""
    group = re.sub(r"\s*Cooldown$", "", (spell_name or "").strip())
    group = re.sub(r"\bVending Machine$", "machine", group)
    if not group or not seconds or seconds <= 0:
        return ""
    for size, unit in ((3600, "hour"), (60, "minute"), (1, "second")):
        if seconds % size == 0:
            length = f"{int(seconds // size)}-{unit}"
            break
    else:
        return ""
    return ("The cooldown is on the player, not the machine. "
            f"Each player has one {length} timer that covers every {group}.")


class Effects:
    def __init__(self, tsv_rows, furn_path, acti_path, fmt_duration, read_rows, links=None):
        self.fmt_duration = fmt_duration
        # item FormID -> spell EDID, only where the files hold no link at all
        # (the cast happens on Bethesda's servers). Figures still come from the SPEL.
        self.links = dict(links or {})
        self.glob = {}
        for r in tsv_rows("GLOB_Export_*.tsv"):
            self.glob[(r.get("FormID") or "").strip()] = _num(r.get("FLTV"))
        self.spel = {}      # SPEL fid -> [effect rows]
        self.spel_full = {}
        self.spel_edid = {}
        for r in tsv_rows("SPEL_Export_*_EFFECTS.tsv"):
            fid = (r.get("SPEL_FormID") or "").strip()
            self.spel.setdefault(fid, []).append(r)
            self.spel_full[fid] = (r.get("SPEL_FULL") or "").strip()
            self.spel_edid[fid] = (r.get("SPEL_EDID") or "").strip()
        self.spel_hdr = {(r.get("SPEL_FormID") or "").strip(): r
                         for r in tsv_rows("SPEL_Export_*_HEADER.tsv")}
        self.mgef = {(r.get("MGEF_FormID") or "").strip(): r
                     for r in tsv_rows("MGEF_Export_*.tsv", exclude=("_Explosions",))}
        self.avif = {(r.get("EDID") or "").strip(): (r.get("FULL") or "").strip()
                     for r in tsv_rows("AVIF_Export_*.tsv", exclude=("_Refs",))}
        self.kywd_item = {}  # keyword EDID -> readable item name (CustomItemName_ToneDeath -> Tone Death)
        self.vmad = {}
        self.base_name = {}
        for path, sig in ((furn_path, "FURN"), (acti_path, "ACTI")):
            for r in read_rows(path):
                fid = (r.get(sig + "_FormID") or "").strip()
                self.vmad[fid] = r.get("VMAD_Scripts") or ""
                self.base_name[fid] = (r.get(sig + "_FULL") or "").strip()

    # ---------------------------------------------------------- spells
    def script_spells(self, fid):
        """(buff spell fids, cooldown spell fids) from the item's script properties."""
        buff, cool = [], []
        for prop, sfid in re.findall(r"::(\w+)=([0-9A-F]{8}):[^:#]*:SPEL", self.vmad.get(fid, "")):
            (cool if "cooldown" in prop.lower() else buff).append(sfid)
        return buff, cool

    def add_cooldown_note(self, it):
        """Adds player_cooldown_note when the item's script has both a
        CooldownSpell and a CooldownKeyword (the cooldown sits on the player)."""
        scripts = self.vmad.get(it["formId"], "")
        m = re.search(r"::CooldownSpell=([0-9A-F]{8}):", scripts)
        if not m or not re.search(r"::CooldownKeyword=[0-9A-F]{8}:", scripts):
            return
        secs = max([self._dur(e) for e in self.spel.get(m.group(1), [])] or [0])
        note = player_cooldown_note(self.spel_full.get(m.group(1), ""), secs)
        if note and note not in (it.get("outputNotes") or []):
            it["outputNotes"] = (it.get("outputNotes") or []) + [note]

    def name_spells(self, name):
        """Spell whose in-game name starts with the item's name (Sympto-matic ->
        "Sympto-Matic Disease Cure"): used only when nothing links them in the
        files (the item's script does the cast on Bethesda's servers)."""
        key = re.sub(r"[^a-z0-9]", "", name.lower())
        if len(key) < 5:
            return []
        return [f for f, full in self.spel_full.items()
                if re.sub(r"[^a-z0-9]", "", full.lower()).startswith(key)]

    def resolve(self, it):
        fid = it["formId"]
        buff, cool = self.script_spells(fid)
        tech = [l for l in str(it.get("technicalNotes") or "").split("\n") if l.startswith("Buff Spell:")]
        for f in _FID.findall(tech[0] if tech else ""):
            if f in self.spel and f not in buff:
                buff.append(f)
        if not buff and fid in self.links:
            buff = [f for f, ed in self.spel_edid.items() if ed == self.links[fid]]
        if not buff:
            buff = self.name_spells(it.get("displayName") or self.base_name.get(fid, ""))
        return buff, cool, bool(self.vmad.get(fid))

    # ---------------------------------------------------------- one effect
    def _mag(self, e):
        g = _FID.findall(e.get("MAGG_Global") or "")
        return self.glob.get(g[0], 0.0) if g else _num(e.get("EFIT_Magnitude"))

    def _dur(self, e):
        g = _FID.findall(e.get("DURG_Global") or "")
        return int(round(self.glob.get(g[0], 0.0) if g else _num(e.get("EFIT_Duration"))))

    def _who(self, e):
        c = e.get("Conditions") or ""
        m = re.search(r"GetIsPlayerGhoul\([^)]*\)\s*=\s*([01])", c)
        if m:
            return "ghoul" if m.group(1) == "1" else "human"
        m = re.search(r"WornHasKeyword\(([A-Za-z0-9_]+)", c)
        if m:
            kw = m.group(1)
            item = re.sub(r"^CustomItemName_", "", kw)
            item = re.sub(r"(?<=[a-z])(?=[A-Z])", " ", item)
            return "worn:" + item
        return ""

    def text(self, e):
        """One effect as a plain line with its figures, e.g. 'Removes 300 rads'."""
        mg = self.mgef.get((e.get("EFID_MGEF_FormID") or "").strip(), {})
        arch = (mg.get("Archetype") or "").strip()
        av = (mg.get("ActorValue") or "").strip()
        desc = (mg.get("DNAM_MagicItemDescription") or "").strip()
        full = (mg.get("FULL") or e.get("EFID_MGEF_FULL") or "").strip()
        mag, dur = self._mag(e), self._dur(e)
        label = self.avif.get(av) or av
        edid = (mg.get("EDID") or e.get("EFID_MGEF_EDID") or "")
        if arch == "Value Modifier" and av == "Health":
            if dur >= 1:
                return f"Restores {_n(mag)} health per second"
            return f"Restores {_n(mag)} health"
        if arch == "Value Modifier" and av == "Rads":
            removes = "remove" in (full + edid + desc).lower() or "restore" in (full + edid).lower()
            return f"{'Removes' if removes else 'Gives'} {_n(mag)} rads"
        if arch in ("Peak Value Modifier", "Value Modifier") and av:
            if av in _SPECIAL:
                return f"{'+' if mag >= 0 else ''}{_n(mag)} {label}"
            pct = mag * 100 if abs(mag) < 1 else mag
            name = {"Action Point Regen": "AP regen",
                    "Chance to Hit a Target in V.A.T.S.": "V.A.T.S. accuracy",
                    "XP Bonus": "XP"}.get(label, label.lower())
            return f"{'+' if pct >= 0 else ''}{_n(pct)}% {name}"
        if "DiseaseCureAll" in edid:
            return "Cures all diseases, except incurable ones"
        if desc:
            d = desc.replace("<mag>", _n(mag)).replace("<Mag>", _n(mag))
            d = re.sub(r"<[^>]+>", "", d).strip()
            return d.rstrip(".")
        return full

    # ---------------------------------------------------------- per item
    def apply(self, it, fixed_rows, keep_info=False):
        buff, cool, scripted = self.resolve(it)
        if not buff:
            return False
        main, cond, durs, delivery, timed_spells = [], [], [], set(), []
        for s in buff:
            hdr = self.spel_hdr.get(s, {})
            delivery.add((hdr.get("SPIT_Delivery") or "").strip())
            for e in sorted(self.spel[s], key=lambda x: int(_num(x.get("EffectIndex")))):
                line = self.text(e)
                if not line:
                    continue
                d = self._dur(e)
                who = self._who(e)
                if who == "ghoul":
                    cond.append(("Ghoul characters", line))
                elif who == "human":
                    main.append(line)
                    durs.append(d)
                elif who.startswith("worn:"):
                    # "equipped", not "wearing" (Duchess, 21 Dec 2026): WornHasKeyword
                    # also matches a weapon in hand (Tone Death is a Death Tambo).
                    cond.append(("While " + who[5:] + " is equipped", f"{line} for {self.fmt_duration(d)}" if d > 1 else line))
                else:
                    main.append(line)
                    durs.append(d)
                if d > 1:
                    timed_spells.append(s)

        if not keep_info:
            buff_name = ""
            if len(buff) == 1 and timed_spells:
                full = self.spel_full.get(buff[0], "")
                special = all(m.split(" ", 1)[-1] in _SPECIAL for m in main)
                if full and not special and not any(full.lower() == m.lower() for m in main):
                    buff_name = full
            info = " and ".join(dict.fromkeys(main))
            it["outputInfo"] = f"{buff_name}: {info}" if buff_name and info else info

        dmax = max(durs) if durs else 0
        if dmax > 1:
            duration = self.fmt_duration(dmax)
        elif dmax == 1:
            duration = "1 second"
        else:
            duration = "Instant"
        cd = []
        for c in cool:
            cd += [self._dur(e) for e in self.spel.get(c, [])]
        cooldown = (self.fmt_duration(max(cd)) + " between uses") if cd else "None"

        vals = {}
        for line in it.get("outputRows") or []:
            if ": " in line:
                k, v = line.split(": ", 1)
                vals[k] = v
        if not (keep_info and vals.get("Duration") not in (None, "", "—")):
            vals["Duration"] = duration
        vals["Cooldown"] = cooldown
        if delivery and delivery <= {"Self", "Contact"}:
            vals["Applies To"] = "You only (solo buff)"
        if dmax > 1:
            if vals.get("Stacks With Other Buffs") in (None, "", "—"):
                vals["Stacks With Other Buffs"] = "Yes"
            vals["Stacks On Itself"] = "No, using it again restarts the timer"
        else:
            vals["Stacks With Other Buffs"] = "Not a timed buff"
            vals["Stacks On Itself"] = "Not a timed buff"
        it["outputRows"] = [f"{k}: {vals.get(k) or '—'}" for k in fixed_rows]

        typed = ("Ghoul characters:", "Cooldown of", "Healing:")
        notes = [n for n in (it.get("outputNotes") or []) if not n.startswith(typed)]
        new = []
        for who, line in cond:
            new.append(f"{who}: {line[:1].lower() + line[1:]} instead." if who == "Ghoul characters"
                       else f"{who}: also {line[:1].lower() + line[1:]}.")
        # ghoul lines read as one sentence: "Ghoul characters: gives 140 rads and restores 160 health instead."
        g = [l for w, l in cond if w == "Ghoul characters"]
        if len(g) > 1:
            new = [n for n in new if not n.startswith("Ghoul characters:")]
            new.insert(0, "Ghoul characters: " + " and ".join(x[:1].lower() + x[1:] for x in g) + " instead.")
        it["outputNotes"] = new + [n for n in notes if n not in new]

        t = str(it.get("technicalNotes") or "").split("\n")
        def _fill(label, value):
            for i, l in enumerate(t):
                if l == f"{label}: —" and value:
                    t[i] = f"{label}: {value}"
        _fill("Buff Spell", ", ".join(f"{b} {self.spel_edid.get(b, '')}" for b in buff))
        effs = [e for b in buff for e in self.spel[b]]
        _fill("Buff Effect", ", ".join(dict.fromkeys(
            f"{(e.get('EFID_MGEF_FormID') or '').strip()} {(e.get('EFID_MGEF_EDID') or '').strip()}" for e in effs)))
        _fill("Duration Global", ", ".join(dict.fromkeys(
            f"{(e.get('DURG_Global') or '').strip()} = {self._dur(e)}s" for e in effs if (e.get('DURG_Global') or '').strip())))
        _fill("Magnitude Global", ", ".join(dict.fromkeys(
            f"{(e.get('MAGG_Global') or '').strip()} = {_n(self._mag(e))}" for e in effs if (e.get('MAGG_Global') or '').strip())))
        if cool and not any(l.startswith("Cooldown Spell:") for l in t):
            t.append("Cooldown Spell: " + ", ".join(f"{c} {self.spel_edid.get(c, '')}" for c in cool))
        it["technicalNotes"] = "\n".join(t)
        return True
