#!/usr/bin/env python3
"""ELYSIUM_CHAIN_BOTS_NOV30: add Elysium (PYR) chain emojis to the SPLIT bots.

The main-bot patch (ELYSIUM_CHAIN_NOV30) only updated /opt/bot. The split bots
keep their OWN copies of the emoji dicts, so they need the same entries:
  dropbot  (/opt/dropbot/dropbot.py): posts dropped calls. Needs the 6
           DROPPED_CHAIN_EMOJIS themes + DROP_DETAILS_CHAIN_EMOJIS (green)
           + EMOJI_PACKS default/blue (present in its file, for completeness).
  xalertbot (/opt/xalertbot/xalertbot.py): posts X alerts. Needs EMOJI_PACKS
           default (red) / blue + X76_PACK. Its custom packs come from the
           SHARED /opt/bot/data/bot_config.json, already patched by
           ELYSIUM_CHAIN_NOV30, so no config edit here.
monbot/dipbot post nothing, so they need no emoji entries.

IDs (owner-made, colour-matched):
  red 5796375416142832264, blue 5796195555797377118,
  orange 5796633178605102827, green 5796689300942758863 (same as HYPE
  green; used as given, confirm if copy-paste or intentional),
  76-499x (green+purple) 5796291578381214635, golden 5796443710417805414.
Dropped themes reuse the colour emojis (owner's words); Details = green.
Champion rank-up post is EXCLUDED (owner: its emojis are not ready yet).
Dip emoji is NOT in this patch (owner has not sent the Elysium dip ID yet).

Method: same dict-insertion by NAME as ELYSIUM_CHAIN_NOV30 (robust to
emoji-ID value changes in the live file). All edits computed in memory
first; if ANY expected dict is missing, NOTHING is written. Backups per
file. Idempotent.
GitHub code: dropbot -> droppedcall repo, xalertbot -> xalert repo.
Usage: python3 apply_monad_chain_bots_nov30.py <dropbot|xalertbot> <file>
"""
import re
import sys

MARKER = "ELYSIUM_CHAIN_BOTS_NOV30"
CHAIN = "ELYSIUM"

RED = 5796375416142832264
BLUE = 5796195555797377118
ORANGE = 5796633178605102827
GREEN = 5796689300942758863
MID = 5796291578381214635
GOLDEN = 5796443710417805414

PROFILES = {
    "dropbot": [
        ("pack", "default", RED),
        ("pack", "blue", BLUE),
        ("dict", "DROPPED_CHAIN_EMOJIS", GREEN),
        ("dict", "DROPPED_CHAIN_EMOJIS_GREEN_PURPLE", MID),
        ("dict", "DROPPED_CHAIN_EMOJIS_ORANGE", ORANGE),
        ("dict", "DROPPED_CHAIN_EMOJIS_RED", RED),
        ("dict", "DROPPED_CHAIN_EMOJIS_GOLDEN", GOLDEN),
        ("dict", "DROPPED_CHAIN_EMOJIS_BLUE", BLUE),
        ("dict", "DROP_DETAILS_CHAIN_EMOJIS", GREEN),
    ],
    "xalertbot": [
        ("pack", "default", RED),
        ("pack", "blue", BLUE),
        ("dict", "X76_PACK", MID),
    ],
}


def _find_dict_span(lines, name):
    pat = re.compile(r"^\s*" + re.escape(name) + r"\s*=\s*\{")
    for i, l in enumerate(lines):
        if pat.search(l):
            depth = 0
            for j in range(i, len(lines)):
                depth += lines[j].count("{") - lines[j].count("}")
                if depth == 0 and j > i:
                    return i, j
            return None
    return None


def _insert_into_dict(lines, name, key, value):
    span = _find_dict_span(lines, name)
    if span is None:
        return None
    oi, ci = span
    body = "".join(lines[oi:ci + 1])
    if '"%s"' % key in body:
        return lines
    ref = lines[ci - 1] if ci > oi else lines[oi]
    indent = ref[:len(ref) - len(ref.lstrip())] or "    "
    entry = '%s"%s": %s,\n' % (indent, key, value)
    return lines[:ci] + [entry] + lines[ci:]


def _insert_into_pack_chain(lines, pack_name, key, value):
    for i, l in enumerate(lines):
        if '"name": "%s"' % pack_name in l:
            for j in range(i, min(i + 40, len(lines))):
                if '"chain"' in lines[j] and "{" in lines[j]:
                    depth = 0
                    for k in range(j, len(lines)):
                        depth += lines[k].count("{") - lines[k].count("}")
                        if depth == 0 and k > j:
                            body = "".join(lines[j:k + 1])
                            if '"%s"' % key in body:
                                return lines
                            ref = lines[k - 1] if k > j else lines[j]
                            indent = ref[:len(ref) - len(ref.lstrip())] or "    "
                            entry = '%s"%s": %s,\n' % (indent, key, value)
                            return lines[:k] + [entry] + lines[k:]
                    return None
            return None
    return None


def main():
    if len(sys.argv) != 3 or sys.argv[1] not in PROFILES:
        print("Usage: python3 %s <dropbot|xalertbot> <file>" % sys.argv[0])
        return 2
    profile, path = sys.argv[1], sys.argv[2]
    edits = PROFILES[profile]

    with open(path, encoding="utf-8") as f:
        text = f.read()
    if MARKER in text:
        print("ALREADY APPLIED (%s present), nothing to do" % MARKER)
        return 0
    lines = text.splitlines(keepends=True)
    done = []
    for kind, name, value in edits:
        if kind == "dict":
            new = _insert_into_dict(lines, name, CHAIN, value)
        else:
            new = _insert_into_pack_chain(lines, name, CHAIN, value)
        if new is None:
            print("E-%s FAILED: %s NOT FOUND (nothing written)" % (profile.upper(), name))
            return 1
        if new is not lines:
            lines = new
        done.append(name)

    with open(path + ".bak_" + MARKER, "w", encoding="utf-8") as f:
        f.write(text)
    print("Backup: %s.bak_%s" % (path, MARKER))
    new_text = "".join(lines) + "\n# %s applied\n" % MARKER
    with open(path, "w", encoding="utf-8") as f:
        f.write(new_text)
    print("E1 OK %s: %d edit(s) %s" % (profile, len(done), done))
    print("DONE %s" % MARKER)
    return 0


if __name__ == "__main__":
    sys.exit(main())
