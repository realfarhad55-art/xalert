#!/usr/bin/env python3
"""XALERTBOT_CURMC_NOV30: X alerts post "N/A" for the current MC.

Root cause (2026-11-30): _xalert_process_entry takes cur_fmt from the
monbot queue entry's ms_mc_fmt, and the recovery pass takes it from the
call record's peak_mc. When either is missing/0 the post shows "N/A"
(e.g. posts 128200/128204/128207 show "116.5K ... N/A"). The bot
ALREADY fetches the live MC for the GUARD - use that live value for the
post instead of trusting the queued/peak value.

E1: _xalert_process_entry - after the guard fetch, if live MC > 0,
    override cur_fmt with fmt_mc(live_mc) before posting.
E2: _xalert_recovery_pass - fall back to entry_mc * x_val when peak_mc
    is 0, so cur_fmt is never "N/A" while entry_mc is known.
Idempotent: marker XALERTBOT_CURMC_NOV30. GitHub code, repo xalert.
"""
import sys

MARKER = "XALERTBOT_CURMC_NOV30"
OLD1 = """        ok = await _xalert_send_posted(bot, call_key, call, x_val, cur_fmt, record_only)
        if ok:
            _xalert_claim_set(queue_key, "posted", {"x_val": x_val})
            logger.info(f"xalert: posted {x_val}X {call.get('symbol', '?')} "
                        f"@{call.get('channel', '?')}")
            return True"""
NEW1 = """        # XALERTBOT_CURMC_NOV30: use the live MC from the guard fetch
        # for the post - the queued ms_mc_fmt can be stale/missing ("N/A").
        try:
            _live_mc = float((live or {}).get("mcap", 0) or 0)
        except Exception:
            _live_mc = 0.0
        if _live_mc > 0:
            cur_fmt = fmt_mc(_live_mc)
        ok = await _xalert_send_posted(bot, call_key, call, x_val, cur_fmt, record_only)
        if ok:
            _xalert_claim_set(queue_key, "posted", {"x_val": x_val})
            logger.info(f"xalert: posted {x_val}X {call.get('symbol', '?')} "
                        f"@{call.get('channel', '?')}")
            return True"""

OLD2 = """            ok = await _xalert_send_posted(
                bot, call_key, call, x_val,
                fmt_mc(float(call.get("peak_mc", 0) or 0)) if float(call.get("peak_mc", 0) or 0) > 0 else "N/A",
                False)"""
NEW2 = """            # XALERTBOT_CURMC_NOV30: peak_mc can be 0 here - fall back
            # to the expected MC at this level (entry * X) so the post
            # never shows "N/A" while entry_mc is known.
            _rec_cur = "N/A"
            try:
                _pk = float(call.get("peak_mc", 0) or 0)
                _em = float(call.get("entry_mc", 0) or 0)
                if _pk > 0:
                    _rec_cur = fmt_mc(_pk)
                elif _em > 0:
                    _rec_cur = fmt_mc(_em * x_val)
            except Exception:
                pass
            ok = await _xalert_send_posted(
                bot, call_key, call, x_val, _rec_cur, False)"""

EDITS = [(OLD1, NEW1, "E1"), (OLD2, NEW2, "E2")]

def main():
    path = sys.argv[1] if len(sys.argv) > 1 else "xalertbot.py"
    with open(path, encoding="utf-8") as f:
        src = f.read()
    if MARKER in src:
        print(f"{MARKER} already applied - nothing to do.")
        return 0
    with open(path + ".bak_" + MARKER, "w", encoding="utf-8") as f:
        f.write(src)
    print(f"Backup: {path}.bak_{MARKER}")
    n = 0
    for old, new, tag in EDITS:
        if src.count(old) != 1:
            print(f"{tag} FAILED: anchor count {src.count(old)} (want 1)")
            return 1
        src = src.replace(old, new)
        print(f"{tag} OK")
        n += 1
    src = src.replace(
        '"""One monbot queue entry: GUARD + seal (via main bot) + post."""',
        '"""One monbot queue entry: GUARD + seal (via main bot) + post."""\n    # ' + MARKER,
        1)
    with open(path, "w", encoding="utf-8") as f:
        f.write(src)
    print(f"DONE {MARKER}: {n} edit(s)")
    return 0

if __name__ == "__main__":
    sys.exit(main())
