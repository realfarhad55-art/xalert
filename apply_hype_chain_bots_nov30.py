#!/usr/bin/env python3
"""HYPE_CHAIN_BOTS_NOV30: add Hyperliquid (HYPE) chain emojis to the SPLIT bots.

The main-bot patch (HYPE_CHAIN_NOV30) only updated /opt/bot. The split bots
keep their OWN copies of the emoji dicts, so they need the same entries:
  dropbot  (/opt/dropbot/dropbot.py): posts dropped calls. Needs the 6
           DROPPED_CHAIN_EMOJIS themes + DROP_DETAILS_CHAIN_EMOJIS (green)
           + EMOJI_PACKS default/blue (present in its file, for completeness).
  xalertbot (/opt/xalertbot/xalertbot.py): posts X alerts. Needs EMOJI_PACKS
           default (red) / blue + X76_PACK. Its custom packs come from the
           SHARED /opt/bot/data/bot_config.json, already patched by
           HYPE_CHAIN_NOV30, so no config edit here.
monbot/dipbot post nothing, so they need no emoji entries.

IDs (owner-made, colour-matched):
  red 5794141595062248002, blue 5796387682569430149,
  orange 5793969895154656314, green 5794211396870741689,
  76-499x (green+purple) 5793924836652753534, golden 5796515109954134188.
Dropped themes reuse the colour emojis (owner's words); Details = green.
Champion rank-up post is EXCLUDED (owner: its emojis are not ready yet).

Method: same dict-insertion by NAME as HYPE_CHAIN_NOV30 (robust to emoji-ID
value changes in the live file). All edits computed in memory first; if ANY
expected dict is missing, NOTHING is written. Backups per file. Idempotent.
GitHub code: dropbot -> droppedcall repo, xalertbot -> xalert repo.
Usage: python3 apply_hype_chain_bots_nov30.py <dropbot|xalertbot> <file>
"""
import re
import sys

MARKER = "HYPE_CHAIN_BOTS_NOV30"
CHAIN = "HYPERLIQUID"

RED = 5794141595062248002
BLUE = 5796387682569430149
ORANGE = 5793969895154656314
GREEN = 5794211396870741689
MID = 5793924836652753534
GOLDEN = 5796515109954134188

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
