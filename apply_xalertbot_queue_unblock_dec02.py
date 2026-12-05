#!/usr/bin/env python3
"""QUEUE_UNBLOCK_DEC02: stop the xalertbot queue loop from re-queueing the same
10 oldest already-sent milestones forever, which blocked all newer X alerts
(SCRAP 2-7x, Warren 11-13x, etc. never posted; 0 X alerts in 5h).

Root cause: _xalert_queue_loop always takes entries[:10] (oldest by
detected_at). _xalert_process_entry returns False early when x_val is already
in sent_milestones WITHOUT setting any claim. So the claim stays NONE, the
queue loop re-adds the same entry every second, and it never advances past
the oldest 10. Newer milestones pile up unposted.

Fix: when x_val is already in sent_milestones, mark the claim 'posted' so
the queue loop skips it next time (via its claim check) and advances to
newer entries. This is safe: sent_milestones means the milestone was sealed
(recorded as sent); the recovery pass handles 'sealing' claims separately.
"""
import sys

PATH = "/opt/xalertbot/xalertbot.py"
MARKER = "QUEUE_UNBLOCK_DEC02"

OLD = '''        if x_val in sent_milestones.get(call_key, set()):
            # Sealed already. If it was never posted, the recovery pass
            # re-posts it (claims file); here we just skip the queue entry.
            return False'''

NEW = '''        if x_val in sent_milestones.get(call_key, set()):
            # Sealed already. Mark posted so the queue loop stops re-queueing
            # this stale entry forever (it was blocking all newer alerts).
            # QUEUE_UNBLOCK_DEC02
            if not (claim and claim.get("state") == "posted"):
                _xalert_claim_set(queue_key, "posted", {"x_val": x_val})
            return False'''

def main():
    with open(PATH, encoding="utf-8") as f:
        src = f.read()
    if MARKER in src:
        print("already applied")
        return 0
    if OLD not in src:
        print("ANCHOR NOT FOUND")
        return 1
    src = src.replace(OLD, NEW, 1)
    # backup
    with open(PATH + ".bak_QUEUE_UNBLOCK_DEC02", "w", encoding="utf-8") as f:
        f.write(open(PATH, encoding="utf-8").read())
    with open(PATH, "w", encoding="utf-8") as f:
        f.write(src)
    print("patched OK")
    return 0

if __name__ == "__main__":
    sys.exit(main())
