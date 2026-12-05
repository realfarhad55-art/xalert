#!/usr/bin/env python3
"""Xalertbot guards: block wrong X alerts (dead token + absurd X). v3.

GUARD_DEAD_DEC01 (dead-token): no live data -> HOLD, never post unverified.
  Fixes post 121427 (dead token posted anyway). Recovery pass retries; a
  truly dead token never posts.

GUARD_XCAP_DEC01 (absurd X): live X > 1000x -> DISCARD. Fixes post 120986 /
  UM token (millions of X from a dust entry).

v3 changes (v1/v2 both failed live on the X-cap anchor):
  - v1 anchored on a fake trailing comment "# GUARD_TOL_NOV30" that the real
    tolerance patch never wrote.
  - v2 anchored on the except block, which SHOULD be present but was not
    found live (invisible whitespace difference — never diagnosed).
  - v3 anchors the X-cap on the tolerance comment block + guard if line,
    which the user CONFIRMED live via screenshot (Dec 1 ~01:26 PKT), and
    falls back to the except block if the tolerance comment is absent.

Applies to the LIVE xalertbot.py (= local copy + GUARD_TOL + CURMC +
AUDIT). Idempotent, .bak backup, aborts without writing if no anchor
matches (and prints the guard lines it DID find, for diagnosis).

Deploy: run in /opt/xalertbot, then restart xalertbot.service.
"""
import shutil
import sys

MARKER = "GUARD_XALERT_DEC01"
FILE = "xalertbot.py"

ANCHOR_DEAD = """        try:
            live = await guard_task
        except Exception:
            live = None
        if live:"""
REPL_DEAD = """        try:
            live = await guard_task
        except Exception:
            live = None
        if not live:
            # GUARD_DEAD_DEC01: no live data at all — never post unverified.
            # A dead/delisted token has no live price, so the old code fell
            # through and posted anyway (post 121427). Hold now; the recovery
            # pass retries, and a truly dead token never posts.
            logger.warning(f"xalert: GUARD no-live-data {x_val}X "
                           f"{call.get('symbol', '?')} - hold, retry next pass")
            return False
        if live:"""

# Primary X-cap anchor: the tolerance comment block + guard if line
# (confirmed live by user screenshot Dec 1 ~01:26 PKT).
ANCHOR_XCAP_TOL = """            # XALERTBOT_GUARD_TOL_NOV30: 20% tolerance. A token that hit 2X then
            # dipped to 1.69x is a REAL 2X - post it. Only discard when live
            # is far below the level (rugged / stale / bad entry).
            if entry_mc > 0 and live_mc > 0 and (live_mc / entry_mc) < x_val * 0.8:"""
REPL_XCAP_TOL = """            # GUARD_XCAP_DEC01: absurd live X (>1000x) is a dust-entry
            # artifact (post 120986, UM token). Never post it.
            if entry_mc > 0 and live_mc > 0 and (live_mc / entry_mc) > 1000:
                logger.info(f"xalert: GUARD XCAP discard {x_val}X "
                            f"{call.get('symbol', '?')} live {live_mc / entry_mc:.0f}x > 1000x")
                _xalert_claim_set(queue_key, "discarded")
                return False
            # XALERTBOT_GUARD_TOL_NOV30: 20% tolerance. A token that hit 2X then
            # dipped to 1.69x is a REAL 2X - post it. Only discard when live
            # is far below the level (rugged / stale / bad entry).
            if entry_mc > 0 and live_mc > 0 and (live_mc / entry_mc) < x_val * 0.8:"""

# Fallback X-cap anchor: the except block (pre-tolerance file).
ANCHOR_XCAP_EXCEPT = """            except (TypeError, ValueError):
                live_mc, entry_mc = 0.0, 0.0"""
REPL_XCAP_EXCEPT = """            except (TypeError, ValueError):
                live_mc, entry_mc = 0.0, 0.0
            # GUARD_XCAP_DEC01: absurd live X (>1000x) is a dust-entry
            # artifact (post 120986, UM token). Never post it.
            if entry_mc > 0 and live_mc > 0 and (live_mc / entry_mc) > 1000:
                logger.info(f"xalert: GUARD XCAP discard {x_val}X "
                            f"{call.get('symbol', '?')} live {live_mc / entry_mc:.0f}x > 1000x")
                _xalert_claim_set(queue_key, "discarded")
                return False"""

def main():
    src = open(FILE, encoding="utf-8").read()
    if "GUARD_DEAD_DEC01" in src or "GUARD_XCAP_DEC01" in src:
        print("ALREADY APPLIED — nothing to do.")
        return 0
    if ANCHOR_DEAD not in src:
        print("dead-token anchor NOT FOUND — aborting, file untouched.")
        return 1
    # Pick the X-cap anchor that is actually present.
    if ANCHOR_XCAP_TOL in src:
        anchor, repl, tag = ANCHOR_XCAP_TOL, REPL_XCAP_TOL, "tolerance"
    elif ANCHOR_XCAP_EXCEPT in src:
        anchor, repl, tag = ANCHOR_XCAP_EXCEPT, REPL_XCAP_EXCEPT, "except"
    else:
        print("X-cap anchor NOT FOUND (neither tolerance nor except) — aborting, file untouched.")
        print("Guard lines found in this file:")
        for i, line in enumerate(src.splitlines(), 1):
            if "GUARD" in line or "live_mc, entry_mc" in line or "if live:" in line:
                print(f"  {i}: {line}")
        return 1
    shutil.copy(FILE, FILE + ".bak_" + MARKER)
    new = src.replace(ANCHOR_DEAD, REPL_DEAD, 1).replace(anchor, repl, 1)
    if new == src:
        print("REPLACE FAILED — aborting, file untouched.")
        return 1
    open(FILE, "w", encoding="utf-8").write(new)
    print(f"APPLIED {MARKER} (X-cap via {tag} anchor). Backup: {FILE}.bak_{MARKER}")
    print("  - GUARD_DEAD_DEC01: no live data -> hold (never post unverified)")
    print("  - GUARD_XCAP_DEC01: live X > 1000x -> discard (dust-entry artifact)")
    print("Restart xalertbot.service.")
    return 0

if __name__ == "__main__":
    sys.exit(main())
