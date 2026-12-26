# Patch-day manual checks

Things on the site that do NOT update themselves when the game changes. The `patch-manual-checks`
skill goes through this list after every live patch and every PTS update.

How to add one: copy the block below to the end of its page's section, take the next number, and fill in every line.
Numbers are never reused. If a check becomes automatic, move it to "Retired" with the date.

    ### N. Short name
    - Page:       which page shows it
    - When:       after exports | after push (GitHub builds finished)
    - Channel:    live | PTS | both
    - Now:        what the game / page says today, with the date (this is what you compare against)
    - Check:      exactly how to look it up
    - If changed: what to edit, and where
    - Last checked: date, channel, result

---

## Whole site

### 1. Both big GitHub builds are green
- Page:       every page (a failed build means pages keep old numbers and nothing says so)
- When:       after push
- Channel:    both
- Now:        both failed from about 23 to 26 Dec 2026: first at the export lint, then because GitHub had no Pillow (map scripts imported by the guide builds), plus two builds that could pick a side file (_Explosions, _Effects) over the main export. All fixed on the PC 26 Dec, waiting on a push.
- Check:      before the push `python3 src/tsv_source.py --lint` must exit 0. After it, the newest finished run of `dfbnb-patch-build.yml` and `dfbnb-pts-build.yml` in the GitHub API must be `success`.
- If changed: name the failed step from the run's /jobs and fix it. Say how long it has been failing.
- Last checked: 26 Dec 2026, both, FAILED (fixes made, not pushed)

### 2. PTS curve numbers that differ from live
- Page:       every PTS page with a value that scales (Health, level, pieces worn)
- When:       after exports
- Channel:    PTS
- Now:        GitHub makes the PTS curve points from data/curvetables/json, which mirrors LIVE. On 26 Dec 2026, 15 curve files differed: 12 creatures/other/hide_renorm*, perks/barbarianbonus, uniquemods/bonus_tarnishedclaw, uniquemods/bonus_trencher. No legendary mod curves.
- Check:      read curvetables/json out of "SeventySix - Startup.ba2" in both game folders (tools/extract_curvetables.py: read_ba2_index, read_member), compare the parsed JSON by path without case, list the ones that differ.
- If changed: name every page that uses a differing curve. Its PTS version shows the live number until that curve reaches live.
- Last checked: 26 Dec 2026, PTS, 15 differ

## Legendary Mod Index (/bnb/legendary-mods/legendary-mod-index/)

### 3. New kind of seasonal Infestation boss
- Page:       How to Obtain > Enemies, "The Festive, Spooky and Pint-Sized Phantom bosses only appear during their seasonal events."
- When:       after exports
- Channel:    both
- Now:        13 bosses drop from HTO_crLLD_Boss [LVLI:00863220]: Assaultron Intimidator, Blood Eagle Destroyer, Communist Commissar, Cultist Prophet, Fanatic Conqueror, Festive Scorched Exterminator, Lost Champion, Mole Miner Juggernaut, Pint-Sized Phantom Trespasser, Rust Raider Champion, Scorched Exterminator, Spooky Scorched Exterminator, Super Mutant Primus (26 Dec 2026, live and PTS).
- Check:      in the newest NPC_Export, list FULL + EDID of every record whose INAM_FormID is 00863220. Any name not in "Now" is new. It is seasonal if its EDID has a tag other than the plain HTO_Lvl<Faction>_Boss_T<n> shape (_Festive, _Spooky, SDOW_...).
- If changed: add the tag and the players' name for it to SEASONAL in src/build_legendary_star_pages_json.py. A new boss that is not seasonal needs nothing. Update "Now".
- Last checked: 26 Dec 2026, both, no change

### 4. Only 4 star enemies drop a mod box
- Page:       How to Obtain > Enemies, "Any 4★ legendary enemy" (the extra 1 to 3 stars line was removed 26 Dec 2026: it read as if legendary enemies drop nothing)
- When:       after exports
- Channel:    both
- Now:        in LegendaryItems_LL_Creatures_AllItems [LVLI:007A1982] the mod box entry (007A1985 LegendaryItems_LL_LegendaryShards_All) has the condition HasKeyword EpicCreature_Rank4Keyword [KYWD:007A197F] (live and PTS, 26 Dec 2026).
- Check:      find that entry in the newest LVLI_Export_*_LVLI_Entries.tsv and read its condition. Also look for 007A1985 in any other list.
- If changed: edit the wording in src/build_legendary_star_pages_json.py (holder_label, plus the note in box_drop_routes).
- Last checked: 26 Dec 2026, both, no change

### 5. Pint-Sized Phantom Pack is only around during The Slasher
- Page:       How to Obtain > Containers on Severing
- When:       after exports
- Channel:    both
- Now:        the pack [ALCH:0092B343] is only in SDOW_LLD_Creature_SlasherFan [LVLI:008E070A] (26 Dec 2026).
- Check:      find 0092B343 in the newest LVLI entries. A list or enemy without the SDOW_ prefix means it can drop at other times.
- If changed: the note drops off by itself when a non-SDOW_ enemy has the pack. Check the page reads right, and fix annotate_drops if it doesn't.
- Last checked: 26 Dec 2026, both, no change

### 6. Murmrgh's stock and her "depends on the item" pill
- Page:       How to Obtain > Legendary Scrip
- When:       after exports
- Channel:    both
- Now:        she sells random 1 to 3 star legendary items, not mod boxes. Some of her items can be traded and some can't (Duchess, 26 Dec 2026). Place typed in the page: The Rusty Pick.
- Check:      in the newest LGDI_Export, list the items referenced by LGV01_LL_Vendor_LegendaryItems* with their ScripCost. Look for new item types, 4 star items, or a mod box in her vendor lists.
- If changed: prices and rates update themselves. New item types need adding to purveyor_routes in src/build_legendary_star_pages_json.py. The pill and place are typed in assets/df-bnb-legendary-mod-index.js (buildObtain).
- Last checked: 26 Dec 2026, live, as described

### 7. Mods with no "What it does" wording
- Page:       What it does, on both channels, and Murmrgh's Legendary Mod List
- When:       after push
- Channel:    both
- Now:        0 mods on the game's own text (live 151 written, PTS 149 written, 26 Dec 2026).
- Check:      count mods with descSource "game" in dist/legendary_mod_index.json and dist/pts/legendary_mod_index.json.
- If changed: first make sure the numbers are really different in the game files (stale curve files caused two false ones in Dec 2026). Then add wording to data/legendary_mod_index/wording.json. If live and PTS differ, use a list of versions like "3|Nimble".
- Last checked: 26 Dec 2026, both, 0

### 8. Trade codes for new mods
- Page:       the code pills
- When:       after push
- Channel:    live
- Now:        93 mods have codes. 4 star mods have none yet (26 Dec 2026).
- Check:      list mods whose first History month is this patch and that have no codes.
- If changed: ask Duchess for the codes and add them under "codes" in wording.json. Never make one up.
- Last checked: 26 Dec 2026, live, 93

---

## Retired
(none yet)
