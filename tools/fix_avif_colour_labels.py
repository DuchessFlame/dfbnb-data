"""Find and fix AVIF images whose colour label says "linear" instead of sRGB.

Why (6 Dec 2026): some AVIFs came out with their colour label (the nclx box)
set to transfer 8 = linear light. The pixels inside are normal sRGB colours,
but browsers believe the label and brighten the picture, so it looks washed
out (the Caps "C" showed pink instead of red). Dario spotted it on the
Season 25 scoreboard. 38 season images had it.

The fix only rewrites the label: colour primaries -> 1 (BT.709 / sRGB) and
transfer -> 13 (sRGB). The picture data is not touched, so there is no
quality loss and nothing is re-encoded.

Usage:
  python tools/fix_avif_colour_labels.py                 # check + fix the usual image folders
  python tools/fix_avif_colour_labels.py <folder> [...]  # check + fix these folders (recursive)
  python tools/fix_avif_colour_labels.py --check <folder> # report only, change nothing

The season converters (convert_season_images_to_avif.py and
build_season_reward_images.py) call fix_folder() on their output, so new
images are always checked.
"""
import os
import struct
import sys

LINEAR = 8
SRGB_PRIMARIES = 1
SRGB_TRANSFER = 13

# The usual places site images live on Duchess's PC (relative to OneDrive).
_ONEDRIVE = os.path.join(os.path.expanduser("~"), "OneDrive")
DEFAULT_FOLDERS = [
    os.path.join(_ONEDRIVE, "Guides and Stuff", ".Season Images"),
    os.path.join(_ONEDRIVE, "Guides and Stuff", ".Atom Shop"),
    os.path.join(_ONEDRIVE, "Guides and Stuff", ".CAMP Items"),
]


def _label(head: bytes):
    """Return (offset, primaries, transfer, matrix) of the nclx label, or None."""
    i = head.find(b"colrnclx")
    if i < 0:
        return None
    cp, tc, mc = struct.unpack(">HHH", head[i + 8:i + 14])
    return i, cp, tc, mc


def fix_file(path: str, check_only: bool = False) -> bool:
    """True if the file had the linear label (and was fixed unless check_only)."""
    with open(path, "rb") as f:
        data = bytearray(f.read())
    lab = _label(bytes(data[:4096]))
    if not lab or lab[2] != LINEAR:
        return False
    if not check_only:
        i = lab[0]
        data[i + 8:i + 12] = struct.pack(">HH", SRGB_PRIMARIES, SRGB_TRANSFER)
        with open(path, "wb") as f:
            f.write(data)
    return True


def fix_folder(folder: str, check_only: bool = False, quiet: bool = False) -> list:
    """Check every .avif under folder. Returns the paths that had the linear label."""
    hits = []
    for root, dirs, files in os.walk(folder):
        # Never touch folders with "!!" in the name (Duchess's rule).
        dirs[:] = [d for d in dirs if "!!" not in d]
        for name in files:
            if name.lower().endswith(".avif"):
                p = os.path.join(root, name)
                try:
                    if fix_file(p, check_only):
                        hits.append(p)
                except OSError as e:
                    if not quiet:
                        print(f"  could not read {p}: {e}")
    if not quiet:
        verb = "need fixing" if check_only else "fixed"
        print(f"{folder}: {len(hits)} AVIF colour label(s) {verb}")
        for p in hits:
            print("  " + p)
    return hits


def main(argv):
    check_only = "--check" in argv
    folders = [a for a in argv if not a.startswith("--")] or DEFAULT_FOLDERS
    total = 0
    for folder in folders:
        if os.path.isdir(folder):
            total += len(fix_folder(folder, check_only))
        else:
            print(f"{folder}: not found, skipped")
    if total and not check_only:
        print("Upload the fixed files again (same names, same server folders).")
    return 1 if (check_only and total) else 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
