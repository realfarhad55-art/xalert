#!/usr/bin/env python3
"""WARRIOR_BADGE_XALERT_DEC01 - Rename the X-alert badge LEAD KOL -> WARRIOR
in XALERTBOT (it posts the X alerts now).

PROBLEM (user, Dec 1): post 136 / X alerts STILL show "LEAD KOL" even
though WARRIOR_BADGE_NOV30 deployed Nov 30. That patch only changed the
MAIN BOT's x_alert.py (/opt/bot). X alerts moved to xalertbot on Nov 30,
so xalertbot.py still has the old "LEAD KOL" badge strings and posts
them. The badge was never renamed in the bot that actually posts.

FIX (this patch, 3 edits in xalertbot.py - same as WARRIOR_BADGE_NOV30):
  1. _lead_badge_line (x_style): >LEAD KOL</a> -> >WARRIOR</a>
  2. badge_html (non-x_style): >LEAD KOL</a> -> >WARRIOR</a>
  3. Dedup check: "LEAD KOL" not in text -> "WARRIOR" not in text
     (must match the new text, otherwise the badge appends twice).

Champion badge "CHAMP KOL" is NOT touched. The core.py "LEAD KOL"
detection lines are NOT touched (same scope as the Nov 30 patch).

Usage: python3 apply_xalertbot_warrior_badge_dec01.py xalertbot.py
Then: systemctl restart xalertbot.service
Idempotent (marker WARRIOR_BADGE_XALERT_DEC01). Backup: xalertbot.py.bak_WARRIOR_BADGE_XALERT_DEC01
"""
import sys

MARKER = "WARRIOR_BADGE_XALERT_DEC01"


def main():
    path = sys.argv[1] if len(sys.argv) > 1 else "xalertbot.py"
    with open(path, encoding="utf-8") as f:
        orig = f.read()
    s = orig
    if MARKER in s:
        print(f"{MARKER} already applied - nothing to do.")
        return 0
    old_badge = '>LEAD KOL</a></b> - Rank #'
    n = s.count(old_badge)
    if n != 2:
        print(f"E1 FAILED: expected 2x badge string, found {n}x - nothing written")
        return 1
    s = s.replace(old_badge, '>WARRIOR</a></b> - Rank #')
    old_check = '"LEAD KOL" not in text'
    n = s.count(old_check)
    if n != 1:
        print(f"E1 FAILED: expected 1x dedup check, found {n}x - nothing written")
        return 1
    s = s.replace(old_check, '"WARRIOR" not in text')
    assert '>LEAD KOL</a>' not in s, "badge string still present"
    assert '"LEAD KOL" not in text' not in s, "dedup check still present"
    assert 'CHAMP KOL' in s, "champion badge missing - abort"
    # insert the idempotency marker as a comment above _lead_badge_line
    bl = [i for i, l in enumerate(s.splitlines(keepends=True))
          if "_lead_badge_line = f'" in l]
    if len(bl) != 1:
        print(f"E1 FAILED: _lead_badge_line count {len(bl)} (want 1)")
        return 1
    ls = s.splitlines(keepends=True)
    base = ls[bl[0]][:len(ls[bl[0]]) - len(ls[bl[0]].lstrip())]
    ls.insert(bl[0], base + "# " + MARKER + ": LEAD KOL badge -> WARRIOR\n")
    s = "".join(ls)
    with open(path + ".bak_" + MARKER, "w", encoding="utf-8") as f:
        f.write(orig)
    print(f"Backup: {path}.bak_{MARKER}")
    with open(path, "w", encoding="utf-8") as f:
        f.write(s)
    print("E1 OK")
    print(f"DONE {MARKER}: 3 edit(s) - LEAD KOL badge -> WARRIOR (xalertbot)")
    return 0


if __name__ == "__main__":
    sys.exit(main())
