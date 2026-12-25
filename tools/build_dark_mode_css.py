"""
build_dark_mode_css.py - dark mode for the DF guide modules, generated.

WHY (2 Dec 2026): with the theme set to Dark, a DF page is painted with the BnB
colours (data-skin="bnb" on #df-bnb-shell, inc/theme-mode.php). The shell and
anything built on the shell's colour variables (--panel, --text, --accent...)
follow. But most DF modules (scoreboards, checklists, calculators, rewards,
expands...) were written for the light DF look and type their colours in
directly: white see-through panels and buttons, cream boxes, dark brown text,
teal headings. On a dark page those stay pale, so "dark mode turns the whole
page lighter". BnB pages were already fine.

WHAT: reads every guide-page stylesheet in the theme, finds each colour typed
in directly, and writes df-bnb-dark.css with an override for that rule that
only applies to a DF page shown in dark mode:

    #df-bnb-shell[data-skin="bnb"][data-active="df"] <the module's selector>

  light neutral background (white / cream)   -> faint white over the dark panel
  dark neutral background shade (brown/black) -> faint white
  dark neutral text, fill, stroke            -> light cream text
  dark neutral border / outline              -> faint cream line
  DF teal (#205d58 family)                   -> BnB orange (#d6863f), same alpha

Coloured things (gold, red, green pills, images) are left alone. The light
DF look is untouched: every override needs data-skin="bnb" on a DF page.

Re-run it whenever a module's CSS changes, then upload df-bnb-dark.css:

    python tools/build_dark_mode_css.py --theme "C:\\...\\1 site-data\\json\\dfbnb-child"

It changes nothing but df-bnb-dark.css (written into the theme folder).
"""
from __future__ import annotations

import argparse
import re
import sys
from pathlib import Path

PREFIX = '#df-bnb-shell[data-skin="bnb"][data-active="df"]'

# Sheets whose look is also used on BnB pages (e.g. the thistle route pages): their
# overrides apply to every dark page, not only DF ones, or the boxes stay light grey.
SHARED_PREFIX = '#df-bnb-shell[data-skin="bnb"]'
SHARED = {"df-bnb-abraxodyne-locations.css"}

# Stylesheets that never sit inside a guide page, or already handle the skin.
SKIP = {
    "df-bnb-shell.css", "df-bnb-home.css", "df-bnb-searchresults.css", "style.css",
    "df-bnb-dark.css", "df-bnb-admin-portal.css", "df-bnb-staff-portal.css",
    "df-bnb-member-portal.css", "df-bnb-training-portal.css", "df-bnb-mod-portal.css",
}

BG_PROPS = {"background", "background-color", "background-image"}
TEXT_PROPS = {"color", "fill", "stroke", "caret-color", "-webkit-text-fill-color", "text-decoration-color"}
LINE_PROPS = {"border", "border-color", "border-top", "border-right", "border-bottom", "border-left",
              "border-top-color", "border-right-color", "border-bottom-color", "border-left-color",
              "outline", "outline-color", "column-rule", "column-rule-color"}

NAMED = {"white": (255, 255, 255), "black": (0, 0, 0), "ivory": (255, 255, 240), "beige": (245, 245, 220),
         "whitesmoke": (245, 245, 245), "snow": (255, 250, 250)}
COLOR_RE = re.compile(
    r"#[0-9a-fA-F]{8}\b|#[0-9a-fA-F]{6}\b|#[0-9a-fA-F]{4}\b|#[0-9a-fA-F]{3}\b"
    r"|rgba?\(\s*[\d.]+%?\s*[, ]\s*[\d.]+%?\s*[, ]\s*[\d.]+%?\s*(?:[,/]\s*[\d.]+%?\s*)?\)"
    r"|(?<![-\w(])(?:white|black|ivory|beige|whitesmoke|snow)\b", re.I)

TEAL = [(32, 93, 88), (31, 95, 82), (23, 70, 66), (26, 77, 72), (36, 107, 101), (32, 94, 88)]
ORANGE = (214, 134, 63)


def parse_color(tok: str):
    t = tok.strip().lower()
    if t in NAMED:
        return (*NAMED[t], 1.0)
    if t.startswith("#"):
        h = t[1:]
        if len(h) in (3, 4):
            h = "".join(c * 2 for c in h)
        r, g, b = int(h[0:2], 16), int(h[2:4], 16), int(h[4:6], 16)
        a = int(h[6:8], 16) / 255 if len(h) == 8 else 1.0
        return (r, g, b, a)
    nums = re.findall(r"[\d.]+%?", t)
    def ch(v):
        return float(v[:-1]) * 2.55 if v.endswith("%") else float(v)
    r, g, b = (ch(v) for v in nums[:3])
    a = 1.0
    if len(nums) > 3:
        a = float(nums[3][:-1]) / 100 if nums[3].endswith("%") else float(nums[3])
    return (r, g, b, a)


def fmt(r, g, b, a):
    a = round(max(0.0, min(1.0, a)), 3)
    return f"rgba({int(round(r))}, {int(round(g))}, {int(round(b))}, {a:g})"


def kind(c):
    r, g, b, _ = c
    lum = (0.2126 * r + 0.7152 * g + 0.0722 * b) / 255
    chroma = (max(r, g, b) - min(r, g, b)) / 255
    if any(abs(r - t[0]) + abs(g - t[1]) + abs(b - t[2]) <= 18 for t in TEAL):
        return "teal"
    if chroma <= 0.24 and lum >= 0.62:
        return "light"
    if chroma <= 0.24 and lum <= 0.3:
        return "dark"
    return None


def map_color(tok: str, role: str):
    """New colour for a token, or None to keep it."""
    try:
        c = parse_color(tok)
    except Exception:
        return None
    k = kind(c)
    a = c[3]
    if k == "teal":
        return fmt(*ORANGE, a)
    if role == "bg":
        if k == "light":
            # cream / white panel -> a faint lift over the dark panel
            return fmt(255, 255, 255, 0.035 + 0.075 * a)
        if k == "dark" and a < 0.6:
            # a brown/black shade used to darken a light panel -> faint lift
            return fmt(255, 255, 255, min(0.10, a * 0.6 + 0.02))
        return None
    if role == "text":
        if k == "dark":
            return fmt(242, 234, 220, max(a, 0.55) if a < 1 else 1)
        return None
    if role == "line":
        if k == "dark":
            return fmt(230, 217, 180, min(0.28, a * 0.9 + 0.04))
        if k == "light" and a > 0.3:
            return fmt(230, 217, 180, 0.22)
        return None
    return None


def role_of(prop: str):
    p = prop.lower()
    if p.startswith("--"):
        # a module's own colour variable: guess what it paints from its name
        if re.search(r"(text|ink|fg|font|label|title|heading|muted|color$)", p):
            return "text"
        if re.search(r"(border|line|stroke|rule|outline|divider|sep)", p):
            return "line"
        return "bg"
    if p in BG_PROPS:
        return "bg"
    if p in TEXT_PROPS:
        return "text"
    if p in LINE_PROPS:
        return "line"
    return None


def rewrite_value(value: str, role: str):
    if "var(" in value and not COLOR_RE.search(value):
        return None
    if "url(" in value.lower() and role == "bg":
        # keep pictures; only touch colour stops / fallback colours
        pass
    changed = False

    def sub(m):
        nonlocal changed
        new = map_color(m.group(0), role)
        if new is None:
            return m.group(0)
        changed = True
        return new
    out = COLOR_RE.sub(sub, value)
    return out if changed else None


def strip_comments(css: str) -> str:
    return re.sub(r"/\*.*?\*/", "", css, flags=re.S)


def blocks(css: str):
    """Yield (prelude, body) for top-level blocks; nested @media handled by caller."""
    i, n = 0, len(css)
    while i < n:
        j = css.find("{", i)
        if j < 0:
            return
        k = css.find(";", i)
        if 0 <= k < j and css[i:k].strip().startswith("@"):
            i = k + 1          # @import / @charset
            continue
        prelude = css[i:j].strip()
        depth, p = 1, j + 1
        while p < n and depth:
            if css[p] == "{":
                depth += 1
            elif css[p] == "}":
                depth -= 1
            p += 1
        yield prelude, css[j + 1:p - 1]
        i = p


def prefix_selector(sel: str):
    sel = sel.strip()
    if not sel or "data-skin" in sel or "data-active" in sel:
        return None
    low = sel.lower()
    if low.startswith((":root", "html", "body", "@", "from", "to")) or re.match(r"^\d+%$", low):
        return None
    if "#df-bnb-shell" in sel:
        return sel.replace("#df-bnb-shell", PREFIX, 1)
    return f"{PREFIX} {sel}"


def split_selectors(prelude: str):
    out, depth, cur = [], 0, ""
    for ch in prelude:
        if ch in "([":
            depth += 1
        elif ch in ")]":
            depth -= 1
        if ch == "," and depth == 0:
            out.append(cur)
            cur = ""
        else:
            cur += ch
    out.append(cur)
    return out


def decls(body: str):
    for part in re.split(r";(?![^(]*\))", body):
        if ":" not in part:
            continue
        prop, val = part.split(":", 1)
        prop = prop.strip()
        if not prop:
            continue
        yield prop, val.strip()


def convert(css: str, out: list, where: str, wrap: str | None = None):
    n = 0
    for prelude, body in blocks(css):
        if prelude.startswith("@"):
            at = prelude.split()[0].lower()
            if at in ("@media", "@supports", "@layer", "@container"):
                inner: list = []
                n += convert(body, inner, where)
                if inner:
                    out.append(prelude + " {\n" + "\n".join(inner) + "\n}")
            continue
        new = []
        for prop, val in decls(body):
            role = role_of(prop)
            if not role:
                continue
            imp = ""
            v = val
            if v.lower().endswith("!important"):
                v = v[: -len("!important")].strip()
            nv = rewrite_value(v, role)
            if nv:
                # every override is !important: it must beat the module's own
                # rule whatever order the module CSS is loaded in
                new.append(f"  {prop}: {nv} !important;")
        if not new:
            continue
        sels = [s for s in (prefix_selector(x) for x in split_selectors(prelude)) if s]
        if not sels:
            continue
        out.append(",\n".join(sels) + " {\n" + "\n".join(new) + "\n}")
        n += 1
    return n


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--theme", required=True, help="the dfbnb-child theme folder")
    ap.add_argument("--out", default=None, help="default: <theme>/df-bnb-dark.css")
    a = ap.parse_args()
    theme = Path(a.theme)
    files = sorted(p for p in list(theme.glob("*.css")) + list((theme / "assets").glob("*.css"))
                   if p.name not in SKIP and "backup" not in p.name.lower())
    parts = [
        "/* df-bnb-dark.css - GENERATED by dfbnb-data/tools/build_dark_mode_css.py. Do not edit by hand.",
        "   Dark mode for DF guide pages: overrides the colours DF modules type in directly,",
        f"   only when the page is a DF page shown in dark mode ({PREFIX}).",
        "   Re-run the script after changing any module CSS, then upload this file. */",
        "",
        # the Coming Soon card and other inline-styled boxes from the shell
        f"{PREFIX} .dfbnb-guideBody [style*=\"background: rgb(230, 217, 180)\"],",
        f"{PREFIX} .dfbnb-guideBody [style*=\"background:#e6d9b4\"] {{",
        "  background: rgba(255, 255, 255, 0.06) !important;",
        "  border-color: rgba(230, 217, 180, 0.18) !important;",
        "}",
        # the shell's --white is only ever used for module backgrounds; on a dark
        # page it must be a faint lift, not white
        f"{PREFIX} {{ --white: rgba(255, 255, 255, 0.11); }}",
    ]
    total = 0
    for f in files:
        chunk: list = []
        n = convert(strip_comments(f.read_text(encoding="utf-8", errors="replace")), chunk, f.name)
        if f.name in SHARED:
            chunk = [c.replace(PREFIX, SHARED_PREFIX) for c in chunk]
        if chunk:
            parts.append(f"\n/* ---- {f.name} ({n} rules) ---- */")
            parts.extend(chunk)
            total += n
    out = Path(a.out) if a.out else theme / "df-bnb-dark.css"
    out.write_text("\n".join(parts) + "\n", encoding="utf-8", newline="\n")
    print(f"[build_dark_mode_css] {len(files)} stylesheets read, {total} rules overridden -> {out}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
