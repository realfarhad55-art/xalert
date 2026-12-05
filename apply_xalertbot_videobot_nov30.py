#!/usr/bin/env python3
"""XALERTBOT_VIDEOBOT_NOV30: wire xalertbot champion videos through videobot.

xalertbot was extracted from the Nov 23 base, before the videobot handoff.
Its _champion_video_try_send renders locally via champion_video /
champion_rocket_neon / champion_cyberhud_orange / champion_green_trio,
which need ffmpeg + Pillow + numpy -- none of which are in the xalertbot
venv -- so every champion video build fails and the alert falls back to
normal media. This patch gives xalertbot the same _vb_* helpers the main
bot got (VIDEOBOT_HANDOFF_NOV26) and routes all four champion branches
through _vb_champ_final (videobot renders, 120s wait, None on failure).

Edits:
  E1  insert _vb_* helpers before _champion_video_try_send
  E2  drop `import champion_video` (module needs Pillow/numpy, not installed)
  E3  replace the 4 local-render branches with one _vb_champ_final call
Idempotent, fail-safe: verifies every anchor before writing; backs up to
xalertbot.py.bak_XALERTBOT_VIDEOBOT_NOV30. Run on the VPS:
  cd /opt/xalertbot && python3 apply_xalertbot_videobot_nov30.py /opt/xalertbot/xalertbot.py
Then: systemctl restart xalertbot.service
"""

import os
import sys

MARKER = "XALERTBOT_VIDEOBOT_NOV30"

VB_HELPERS = '# ---- videobot handoff (XALERTBOT_VIDEOBOT_NOV30) ----\n# All ffmpeg video rendering moved to the separate videobot process\n# (/opt/videobot). The main bot only writes a small JSON request into\n# /opt/videobot/queue/ and polls for /opt/videobot/out/<id>.done.\n# If videobot is down (stale heartbeat) the caller falls back at once:\n# normal X media for champion alerts, text-only for Most Shared.\n# Nothing here ever raises: every helper returns None/False on failure.\nimport time as _vb_time\nimport json as _vb_json\n\n_VB_DIR = os.environ.get("VIDEOBOT_DIR", "/opt/videobot")\n_VB_QUEUE = os.path.join(_VB_DIR, "queue")\n_VB_OUT = os.path.join(_VB_DIR, "out")\n_VB_HEARTBEAT = os.path.join(_VB_DIR, "heartbeat.json")\n_PRERENDER_REQUESTED = {}  # prerender key -> (base_path, request_time)\n\n\ndef _vb_write_request(kind, req_id, payload):\n    """Atomic request write into the videobot queue. Returns the path or\n    None on failure (never raises)."""\n    try:\n        os.makedirs(_VB_QUEUE, exist_ok=True)\n        req = dict(payload or {})\n        req["kind"] = kind\n        req["id"] = req_id\n        req["ts"] = _vb_time.time()\n        path = os.path.join(_VB_QUEUE, req_id + ".json")\n        tmp = path + ".tmp.%d" % os.getpid()\n        with open(tmp, "w", encoding="utf-8") as f:\n            _vb_json.dump(req, f)\n        os.replace(tmp, path)\n        return path\n    except Exception as e:\n        logger.warning("videobot: request write failed %s: %s", req_id, e)\n        return None\n\n\ndef _vb_alive(max_age=60):\n    """True when videobot\'s heartbeat is fresh (written every 10s by a\n    thread, even mid-render). A stale/missing heartbeat means videobot\n    is down: callers must fall back at once, never wait."""\n    try:\n        return bool(os.path.exists(_VB_HEARTBEAT)\n                    and (_vb_time.time() - os.path.getmtime(_VB_HEARTBEAT)) < max_age)\n    except Exception:\n        return False\n\n\nasync def _vb_wait(req_id, timeout):\n    """Poll for /opt/videobot/out/<req_id>.done up to timeout seconds.\n    Returns the finished .mp4 path, or None (timeout / render error /\n    videobot down). Never raises. Consumes the .done file."""\n    done_path = os.path.join(_VB_OUT, req_id + ".done")\n    deadline = _vb_time.time() + float(timeout or 0)\n    while _vb_time.time() < deadline:\n        try:\n            if os.path.exists(done_path):\n                with open(done_path, encoding="utf-8") as f:\n                    st = _vb_json.load(f) or {}\n                try:\n                    os.remove(done_path)\n                except Exception:\n                    pass\n                if st.get("ok") and st.get("path") and os.path.exists(st["path"]):\n                    return st["path"]\n                logger.warning("videobot: render failed %s: %s", req_id, st.get("error"))\n                return None\n        except Exception as e:\n            logger.warning("videobot: wait read failed %s: %s", req_id, e)\n            return None\n        await asyncio.sleep(2)\n    logger.warning("videobot: wait timed out %s after %ss", req_id, timeout)\n    return None\n\n\ndef _vb_base_req_id(key):\n    return "base-" + "-".join(str(p) for p in key)\n\n\ndef _vb_route_for_level(x_val):\n    """Same champion video routing the main bot used (mirror of\n    _champion_video_try_send + champion_prerender_job). Returns\n    (renderer, route-dict) or None when the level has no video."""\n    try:\n        x = int(x_val)\n    except (TypeError, ValueError):\n        return None\n    if x in (2, 5, 10):\n        return ("gauge", {"tier": "red"})\n    if x == 20:\n        return ("rocket", {"tier": "blue"})\n    if x == 30:\n        return ("cyber", {"tier": "orange"})\n    if x == 40:\n        return ("trio", {"design": "matrix", "color": "green"})\n    if x == 50:\n        return ("trio", {"design": "orbit", "color": "green"})\n    if x == 60:\n        return ("trio", {"design": "area", "color": "purple"})\n    if x in (80, 90):\n        return ("trio", {"design": "area", "color": "green"})\n    if x >= 100:\n        return ("trio", {"design": "area", "color": "bw"})\n    return None\n\n\nasync def _vb_champ_final(channel, x_val, chain, entry_fmt, cur_fmt, ca, symbol, stats, avatar):\n    """Ask videobot for the final champion alert video. Returns the .mp4\n    path or None (videobot down / timeout / render error -> caller falls\n    back to normal X media). Never raises."""\n    try:\n        routed = _vb_route_for_level(x_val)\n        if not routed:\n            return None\n        renderer, route = routed\n        if not _vb_alive():\n            logger.warning("videobot: heartbeat stale, champion video skipped @%s %sx", channel, x_val)\n            return None\n        stats = stats or {}\n        req_id = "champ-%s-%sx-%d" % (str(channel).lstrip("@").lower(), int(float(x_val)), int(_vb_time.time() * 1000) % 100000)\n        avatar_file = None\n        try:\n            if avatar and os.path.exists(avatar):\n                avatar_file = os.path.basename(avatar)\n        except Exception:\n            avatar_file = None\n        payload = {"renderer": renderer, "tier": route.get("tier"),\n                   "design": route.get("design"), "color": route.get("color"),\n                   "x_val": int(float(x_val)), "channel": str(channel),\n                   "symbol": str(symbol or "TOKEN"), "chain": str(chain or "SOL"),\n                   "entry_fmt": entry_fmt, "cur_fmt": cur_fmt,\n                   "ca": ca, "stats": {"rank": int(stats.get("rank", 1) or 1),\n                                       "points": int(stats.get("points", 0) or 0),\n                                       "calls": int(stats.get("calls", 0) or 0),\n                                       "win_rate": str(stats.get("win_rate", "0%"))},\n                   "avatar_file": avatar_file}\n        if _vb_write_request("champ_final", req_id, payload) is None:\n            return None\n        return await _vb_wait(req_id, 120)\n    except Exception as e:\n        logger.warning("videobot: champ_final failed @%s %sx: %s", channel, x_val, e)\n        return None\n\n\n# ---- champion base pre-render (CHAMPION_VIDEO_FINAL_NOV10) ----\n'

# Compact render: replaces the whole if/elif/else local-render chain.
RENDER = '        # XALERTBOT_VIDEOBOT_NOV30: final video renders in videobot.\n        # Non-video levels return None from _vb_champ_final -> normal alert.\n        path = await _vb_champ_final(\n            channel, x_val, chain, entry_fmt, current_fmt, ca, symbol, stats, avatar)\n'

EDITS = []


def _fail(msg):
    print("FAIL: " + msg)
    sys.exit(1)


def main():
    path = sys.argv[1] if len(sys.argv) > 1 else "/opt/xalertbot/xalertbot.py"
    src = open(path, encoding="utf-8").read()
    if MARKER in src:
        print("OK: already has " + MARKER + ", skipping.")
        return

    # E1: insert _vb_* helpers before _champion_video_try_send.
    anchor1 = "# --- extracted: _champion_video_try_send ---"
    if src.count(anchor1) != 1:
        _fail("E1 anchor not unique: " + anchor1)
    src = src.replace(anchor1, VB_HELPERS + "\n" + anchor1, 1)
    EDITS.append("E1 OK (xalertbot.py)")

    # E2: drop `import champion_video` (needs Pillow/numpy, not in venv).
    anchor2 = "        import champion_video\n"
    if src.count(anchor2) != 1:
        _fail("E2 anchor not unique: import champion_video")
    src = src.replace(anchor2, "", 1)
    EDITS.append("E2 OK (xalertbot.py)")

    # E3: replace the 4 local-render branches with one _vb_champ_final call.
    start = "        if x_val in (2, 5, 10):"
    end = "        else:\n            return False, None, False\n    except Exception as e:"
    si = src.find(start)
    ei = src.find(end)
    if si < 0:
        _fail("E3 start anchor missing: " + start)
    if ei < 0 or ei <= si:
        _fail("E3 end anchor missing")
    # end of the else/return line (keep the following except line)
    end_line = "            return False, None, False\n"
    ej = src.find(end_line, ei)
    if ej < 0:
        _fail("E3 end line missing")
    ej += len(end_line)
    src = src[:si] + RENDER + src[ej:]
    EDITS.append("E3 OK (xalertbot.py)")

    # Verify: marker present + compiles.
    if MARKER not in src:
        _fail("marker missing after edits")
    if "_vb_champ_final(" not in src:
        _fail("_vb_champ_final call missing after edits")
    if "champion_video.champion_alert_video" in src or "build_rocket_video" in src:
        _fail("local render call still present")
    import py_compile
    tmp = path + ".tmp_vb30"
    open(tmp, "w", encoding="utf-8").write(src)
    try:
        py_compile.compile(tmp, doraise=True)
    except Exception as e:
        os.remove(tmp)
        _fail("py_compile: " + str(e))
    os.remove(tmp)

    bak = path + ".bak_XALERTBOT_VIDEOBOT_NOV30"
    with open(bak, "w", encoding="utf-8") as f:
        f.write(open(path, encoding="utf-8").read())
    with open(path, "w", encoding="utf-8") as f:
        f.write(src)
    for e in EDITS:
        print(e)
    print("DONE. Backup: " + bak)
    print("Next: systemctl restart xalertbot.service")


if __name__ == "__main__":
    main()
