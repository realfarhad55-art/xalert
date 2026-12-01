#!/usr/bin/env python3
"""DUP_POSTS_MERGE_DEC01: stop champion X alerts duplicating (final fix).

PROBLEM (user, Dec 1): champion KOL 2x X alerts are DUPLICATING
(posts 128943/128944 and 128813/128812 - same alert posted twice).
More duplicates exist. This is the recovery pass re-posting an alert
it thinks was never sent.

ROOT CAUSE (proven from xalertbot.py):
- send_alert records the post in in-memory milestone_posts and emits an
  OUTBOX record; the MAIN BOT applies it to milestone_posts.json
  (async - the main bot's outbox job has hung before, Nov 30).
- _xalert_reload_main_data() OVERWRITES in-memory milestone_posts with
  the disk file (blind `milestone_posts = d`), with NO merge. The
  sent_milestones reload right above it is careful ("Disk is
  authoritative, EXCEPT our own un-acked seals") - but milestone_posts
  gets a blind overwrite.
- So: xalertbot posts 2x, records it in memory, main bot has NOT applied
  the outbox yet, reload wipes the in-memory post, recovery pass checks
  milestone_posts, finds nothing, concludes "never posted", RE-POSTS.
  The _save_milestone_posts diff then sees no change (memory == disk
  snapshot), so NO outbox record is re-emitted - the post is lost from
  both memory and the outbox, and the duplicate stands.
- milestone_times has the identical blind-overwrite pattern (same
  outbox flow), so it gets the same merge fix.

FIX (this patch, two edits in _xalert_reload_main_data):
- E1 milestone_posts: MERGE disk + memory (union) instead of overwrite.
  A post xalertbot recorded stays recorded even if the main bot has not
  applied the outbox yet. Snapshot is set to the merged state (the
  in-memory posts were already emitted to the outbox when recorded).
- E2 milestone_times: same merge (same outbox flow, same wipe risk).

The seal/claim logic is UNTOUCHED. The recovery pass now sees the
already-posted milestone in milestone_posts and skips it (existing
check), so no duplicate. A genuinely-failed send still retries: it
has no milestone_posts entry (nothing was recorded) and no "posted"
claim, so the recovery pass re-posts it as before.

Idempotent: marker DUP_POSTS_MERGE_DEC01. GitHub code, repo xalert.
"""
import sys

MARKER = "DUP_POSTS_MERGE_DEC01"

POSTS_NEW = """{BASE}# DUP_POSTS_MERGE_DEC01: MERGE disk + memory, never overwrite. Our
{BASE}# in-memory posts were recorded by send_alert and emitted to the
{BASE}# outbox, but the main bot may not have applied them to disk yet.
{BASE}# A blind overwrite wipes them and the recovery pass re-posts
{BASE}# -> DUPLICATE champion alerts. Snapshot = merged (in-memory
{BASE}# posts were already emitted when first recorded).
{BASE}merged = {k: dict(v) for k, v in d.items()}
{BASE}for _k, _v in milestone_posts.items():
{BASE}    merged.setdefault(_k, {}).update(_v)
{BASE}milestone_posts = merged
{BASE}_posts_snapshot = {k: dict(v) for k, v in merged.items()}"""

TIMES_NEW = """{BASE}# DUP_POSTS_MERGE_DEC01: same merge as milestone_posts (same
{BASE}# outbox flow, same blind-overwrite wipe risk).
{BASE}merged = {k: dict(v) for k, v in d.items()}
{BASE}for _k, _v in milestone_times.items():
{BASE}    merged.setdefault(_k, {}).update(_v)
{BASE}milestone_times = merged
{BASE}_times_snapshot = {k: dict(v) for k, v in merged.items()}"""


def _replace_block(lines, fname_marker, old_assign, old_snap, new_template):
    """Replace the two assignment lines after the file-marker line."""
    fm = [i for i, l in enumerate(lines) if fname_marker in l]
    if len(fm) != 1:
        print(f"E FAILED: {fname_marker!r} count {len(fm)} (want 1)")
        return None
    fm = fm[0]
    a = None
    for i in range(fm, min(len(lines), fm + 12)):
        if old_assign in lines[i]:
            a = i
            break
    if a is None:
        print(f"E FAILED: {old_assign!r} not found after {fname_marker!r}")
        return None
    s = None
    for i in range(a, min(len(lines), a + 3)):
        if old_snap in lines[i]:
            s = i
            break
    if s is None:
        print(f"E FAILED: {old_snap!r} not found after {old_assign!r}")
        return None
    base = lines[a][:len(lines[a]) - len(lines[a].lstrip())]
    new_block = new_template.replace("{BASE}", base)
    lines[a:s + 1] = [new_block + "\n"]
    return True


def main():
    path = sys.argv[1] if len(sys.argv) > 1 else "xalertbot.py"
    with open(path, encoding="utf-8") as f:
        text = f.read()
    if MARKER in text:
        print(f"{MARKER} already applied - nothing to do.")
        return 0
    lines = text.splitlines(keepends=True)
    ok = _replace_block(
        lines, 'os.path.join(MAIN_DATA_DIR, "milestone_posts.json")',
        "milestone_posts = d", "_posts_snapshot = ",
        POSTS_NEW)
    if not ok:
        return 1
    print("E1 OK (milestone_posts merge)")
    ok = _replace_block(
        lines, 'os.path.join(MAIN_DATA_DIR, "milestone_times.json")',
        "milestone_times = d", "_times_snapshot = ",
        TIMES_NEW)
    if not ok:
        return 1
    print("E2 OK (milestone_times merge)")
    with open(path + ".bak_" + MARKER, "w", encoding="utf-8") as f:
        f.write(text)
    print(f"Backup: {path}.bak_{MARKER}")
    with open(path, "w", encoding="utf-8") as f:
        f.write("".join(lines))
    print(f"DONE {MARKER}: 2 edit(s)")
    return 0


if __name__ == "__main__":
    sys.exit(main())
