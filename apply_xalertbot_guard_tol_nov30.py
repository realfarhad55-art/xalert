#!/usr/bin/env python3
"""Apply XALERTBOT_GUARD_TOL_NOV30 to /opt/xalertbot/xalertbot.py.

Problem (2026-11-30, user report "aik b x alert nai i"):
  xalertbot IS running and processing monbot queue entries, but the GUARD
  discards every milestone where live price < level, with ZERO tolerance.
  Log proof (2026-11-30 13:28-13:49 PKT):
    NPC 2X discarded, live 1.69x  <- REAL 2X missed (dipped only 15%)
    BIB 2X discarded, live 0.31x  <- correct (rugged)
    Mas 2X-13X discarded, live 0.92x <- correct (below entry)
  Result: zero X alerts posted in ~2.5h after the xalertbot deploy.

Fix: relax the GUARD with a 20% tolerance. Post if live >= level * 0.8.
  NPC 2X (1.69x) now posts (1.69 >= 1.60). BIB (0.31x) and Mas (0.92x)
  still discard. Stale/rugged tokens stay blocked; fresh milestones that
  dipped slightly still post.

Usage: python3 apply_xalertbot_guard_tol_nov30.py /opt/xalertbot
Idempotent: exits OK if marker already present.
"""
import sys, os, shutil

MARKER = "XALERTBOT_GUARD_TOL_NOV30"

OLD = '''            if entry_mc > 0 and live_mc > 0 and (live_mc / entry_mc) < x_val:
                logger.info(f"xalert: GUARD discard {x_val}X "
                            f"{call.get('symbol', '?')} live {live_mc / entry_mc:.2f}x")'''

NEW = '''            # XALERTBOT_GUARD_TOL_NOV30: 20% tolerance. A token that hit 2X then
            # dipped to 1.69x is a REAL 2X - post it. Only discard when live
            # is far below the level (rugged / stale / bad entry).
            if entry_mc > 0 and live_mc > 0 and (live_mc / entry_mc) < x_val * 0.8:
                logger.info(f"xalert: GUARD discard {x_val}X "
                            f"{call.get('symbol', '?')} live {live_mc / entry_mc:.2f}x")'''

def main():
    base = sys.argv[1] if len(sys.argv) > 1 else "/opt/xalertbot"
    path = os.path.join(base, "xalertbot.py")
    with open(path, "r", encoding="utf-8") as f:
        src = f.read()
    if MARKER in src:
        print(f"{MARKER} already applied - nothing to do.")
        return 0
    if src.count(OLD) != 1:
        print(f"ERROR: anchor count is {src.count(OLD)}, expected 1. Aborting.")
        return 1
    bak = path + ".bak_" + MARKER
    shutil.copy2(path, bak)
    print(f"Backup: {bak}")
    src = src.replace(OLD, NEW)
    with open(path, "w", encoding="utf-8") as f:
        f.write(src)
    print(f"DONE {MARKER}: 1 edit(s)")
    return 0

if __name__ == "__main__":
    sys.exit(main())
