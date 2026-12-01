#!/usr/bin/env python3
"""WARRIOR_EMOJI_XALERT_DEC01: fix WARRIOR badge emojis in xalertbot.

PROBLEM (user, Dec 1, screenshot): after WARRIOR_BADGE_XALERT_DEC01 the
badge TEXT is "WARRIOR" (good) but the badge EMOJIS are wrong. The old
"LEAD KOL" badge had a crystal ball first + a rank-number emoji second
(correct). The new "WARRIOR" badge has a paper-plane/arrow first + a
wrong number (broken).

ROOT CAUSE (proven from xalertbot.py): the premium-emoji mapper keys the
badge emojis on the badge TEXT. Two checks look for "LEAD KOL":
  1. Badge auto-detection (~line 3949):
     if 'LEAD KOL - Rank #' in plain_text: _badge_type = 'leaderboard'
     With "WARRIOR" neither branch matches, _badge_type stays None,
     badge_count = 0, so NO emojis are reserved for the badge - both
     badge 🔮 placeholders fall through to generic/default emojis.
  2. Leading badge emoji (~line 4063):
     rest.lstrip(' ').startswith('LEAD KOL') -> eid = badge_ids[0]
     Never matches "WARRIOR", so the leading crystal is never assigned.
The text rename broke the emoji lookup because the lookup keys on text.

FIX (this patch, 2 edits in xalertbot.py):
- E1: badge auto-detection accepts "WARRIOR - Rank #" as leaderboard
  (in addition to "LEAD KOL", so old text still works).
- E2: leading badge emoji accepts a rest starting with "WARRIOR" too.

The rank-number emoji (badge_ids[-1], "Rank # " rule) is text-free and
already works once _badge_type is set. CHAMP KOL is untouched.

Idempotent: marker WARRIOR_EMOJI_XALERT_DEC01. GitHub code, repo xalert.
"""
import sys

MARKER = "WARRIOR_EMOJI_XALERT_DEC01"


def main():
    path = sys.argv[1] if len(sys.argv) > 1 else "xalertbot.py"
    with open(path, encoding="utf-8") as f:
        orig = f.read()
    s = orig
    if MARKER in s:
        print(f"{MARKER} already applied - nothing to do.")
        return 0
    # E1: badge auto-detection - accept WARRIOR as leaderboard.
    old1 = "if 'LEAD KOL - Rank #' in plain_text:"
    if s.count(old1) != 1:
        print(f"E1 FAILED: detection line count {s.count(old1)} (want 1)")
        return 1
    s = s.replace(old1,
                  "if 'LEAD KOL - Rank #' in plain_text or 'WARRIOR - Rank #' in plain_text:  # " + MARKER)
    print("E1 OK (badge detection accepts WARRIOR)")
    # E2: leading badge emoji - accept WARRIOR rest.
    old2 = "and rest.lstrip(' ').startswith('LEAD KOL')):"
    if s.count(old2) != 1:
        print(f"E2 FAILED: leading-emoji line count {s.count(old2)} (want 1)")
        return 1
    s = s.replace(old2,
                  "and rest.lstrip(' ').startswith(('LEAD KOL', 'WARRIOR'))):  # " + MARKER)
    print("E2 OK (leading badge emoji accepts WARRIOR)")
    assert 'WARRIOR - Rank #' in s
    assert "startswith(('LEAD KOL', 'WARRIOR'))" in s
    with open(path + ".bak_" + MARKER, "w", encoding="utf-8") as f:
        f.write(orig)
    print(f"Backup: {path}.bak_{MARKER}")
    with open(path, "w", encoding="utf-8") as f:
        f.write(s)
    print(f"DONE {MARKER}: 2 edit(s)")
    return 0


if __name__ == "__main__":
    sys.exit(main())
