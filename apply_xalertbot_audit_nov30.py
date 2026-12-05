#!/usr/bin/env python3
"""XALERTBOT_AUDIT_NOV30: full X-alert audit fixes (user order 2026-11-30).

Applies ON TOP of XALERTBOT_CURMC_NOV30 (live). Supersedes its live-MC
choice: the user wants EXACT milestone MC (entry -> entry*X, e.g. 2K -> 4K),
never the live MC (4.3K).

E1: _xalert_process_entry - exact MC. Replaces the CURMC live-MC override:
    cur_fmt = fmt_mc(entry_mc * x_val) when entry_mc > 0; live MC only
    when entry_mc is unknown.
E2: _xalert_recovery_pass - exact MC FIRST (entry*X), peak_mc only when
    entry is unknown. (CURMC had peak first.)
E3: _xalert_process_intake (/forcex etc.) - exact MC instead of the
    request's peak_mc ("N/A" when 0).
E4: _xalert_process_intake - set the "sealing" claim BEFORE the seal-ack
    wait, so a seal-ack timeout no longer loses the request: the recovery
    pass retries it. (Before: no claim was set, the line was skipped and
    the /forcex was lost - JAZZ 5X, 2026-11-30.)

Verified guards (no code change, checked in the live file):
- No non-premium posts: HOLD is active (XALERT_REQUIRE_MEDIA_AND_EMOJI
  defaults True; XALERT_NO_USERBOT is False because the session IS set;
  send_alert is called with force=False so the Bot API instant path never
  runs; _xalert_pending_loop retries held alerts every 15s). If the
  userbot send fails, the alert is PARKED, never posted via Bot API.
- X alerts stopping: the stuck xalert_outbox_job (Nov 30) was cleared by
  the main-bot restart; E4 stops the seal-timeout request loss. The deeper
  cause (dropbot import blocking the event loop) still needs the
  dropbot-import patch, which the user has NOT approved - do not build it
  unprompted.

Idempotent: marker XALERTBOT_AUDIT_NOV30. GitHub code, repo xalert.
"""
import sys

MARKER = "XALERTBOT_AUDIT_NOV30"

OLD1 = """        # XALERTBOT_CURMC_NOV30: use the live MC from the guard fetch
        # for the post - the queued ms_mc_fmt can be stale/missing ("N/A").
        try:
            _live_mc = float((live or {}).get("mcap", 0) or 0)
        except Exception:
            _live_mc = 0.0
        if _live_mc > 0:
            cur_fmt = fmt_mc(_live_mc)
        ok = await _xalert_send_posted(bot, call_key, call, x_val, cur_fmt, record_only)"""
NEW1 = """        # XALERTBOT_AUDIT_NOV30: EXACT milestone MC - the post must show
        # entry -> entry*X (2K -> 4K), never the live MC (4.3K). Live MC is
        # only a fallback when entry_mc is unknown.
        try:
            _em = float(call.get("entry_mc", 0) or 0)
        except Exception:
            _em = 0.0
        if _em > 0:
            cur_fmt = fmt_mc(_em * x_val)
        else:
            try:
                _live_mc = float((live or {}).get("mcap", 0) or 0)
            except Exception:
                _live_mc = 0.0
            if _live_mc > 0:
                cur_fmt = fmt_mc(_live_mc)
        ok = await _xalert_send_posted(bot, call_key, call, x_val, cur_fmt, record_only)"""

OLD2 = """            # XALERTBOT_CURMC_NOV30: peak_mc can be 0 here - fall back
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
                pass"""
NEW2 = """            # XALERTBOT_AUDIT_NOV30: EXACT milestone MC first (entry*X);
            # peak_mc only when entry is unknown.
            _rec_cur = "N/A"
            try:
                _em = float(call.get("entry_mc", 0) or 0)
                _pk = float(call.get("peak_mc", 0) or 0)
                if _em > 0:
                    _rec_cur = fmt_mc(_em * x_val)
                elif _pk > 0:
                    _rec_cur = fmt_mc(_pk)
            except Exception:
                pass"""

OLD3 = """            peak_mc = float(req.get("peak_mc", 0) or 0)
            cur_fmt = fmt_mc(peak_mc) if peak_mc > 0 else "N/A"
            ok = await _xalert_send_posted(bot, call_key, call, x_val, cur_fmt, False)"""
NEW3 = """            # XALERTBOT_AUDIT_NOV30: EXACT milestone MC (entry*X), not
            # the request's peak_mc (0 -> "N/A").
            try:
                _em = float(call.get("entry_mc", 0) or 0)
            except Exception:
                _em = 0.0
            if _em > 0:
                cur_fmt = fmt_mc(_em * x_val)
            else:
                peak_mc = float(req.get("peak_mc", 0) or 0)
                cur_fmt = fmt_mc(peak_mc) if peak_mc > 0 else "N/A"
            ok = await _xalert_send_posted(bot, call_key, call, x_val, cur_fmt, False)"""

OLD4 = """            acked = await _xalert_wait_seal(call_key, x_val, timeout=5.0)
            if not acked:
                logger.warning(f"xalert: forcex seal ack timeout {x_val}X {call_key}")
                continue"""
NEW4 = """            # XALERTBOT_AUDIT_NOV30: claim "sealing" BEFORE the wait, so a
            # seal-ack timeout no longer loses this request - the recovery
            # pass retries it instead of the line being skipped forever.
            _xalert_claim_set(f"{call_key}:{x_val}:x", "sealing", {"x_val": x_val})
            acked = await _xalert_wait_seal(call_key, x_val, timeout=5.0)
            if not acked:
                logger.warning(f"xalert: forcex seal ack timeout {x_val}X {call_key}")
                continue"""

EDITS = [(OLD1, NEW1, "E1"), (OLD2, NEW2, "E2"),
         (OLD3, NEW3, "E3"), (OLD4, NEW4, "E4")]

def main():
    path = sys.argv[1] if len(sys.argv) > 1 else "xalertbot.py"
    with open(path, encoding="utf-8") as f:
        src = f.read()
    if MARKER in src:
        print(f"{MARKER} already applied - nothing to do.")
        return 0
    if "XALERTBOT_CURMC_NOV30" not in src:
        print("FAILED: XALERTBOT_CURMC_NOV30 not found - apply the CURMC patch first.")
        return 1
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
    with open(path, "w", encoding="utf-8") as f:
        f.write(src)
    print(f"DONE {MARKER}: {n} edit(s)")
    return 0

if __name__ == "__main__":
    sys.exit(main())
