#!/usr/bin/env python3
"""Fix dynamic_credentials sys.path in canonical gear/awrawr-mcp/bin files.

/opt/hatch/skills/skill-creator/bin vanished in the 2026-10-14 platform
re-render, crash-looping the yote-connector. Prefer the vendored copy at
gear/awrawr-mcp/bin/vendor/ so the bridge survives platform re-renders;
keep the old platform paths as fallbacks.
"""
import os
import py_compile
import subprocess
import sys

BASE = "/home/toxic/estate/gear/awrawr-mcp/bin"

EXEC_OLD = 'sys.path.insert(0, "/opt/hatch/skills/skill-creator/bin")\nfrom dynamic_credentials import ('
EXEC_NEW = '''# dynamic_credentials lived in /opt/hatch/skills/skill-creator/bin until the
# platform re-rendered /opt/hatch on 2026-10-14 and removed skill-creator.
# Prefer the vendored copy (gear/awrawr-mcp/bin/vendor/) so the bridge
# survives platform re-renders; keep the platform path as a fallback.
for _dc_path in (
    os.path.join(os.path.dirname(os.path.abspath(__file__)), "vendor"),
    "/opt/hatch/skills/skill-creator/bin",
):
    if os.path.isdir(_dc_path) and _dc_path not in sys.path:
        sys.path.insert(0, _dc_path)
from dynamic_credentials import ('''

WSD_OLD = '''SKILL_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(SKILL_DIR, "..", "skill-creator", "bin"))
sys.path.insert(0, "/opt/hatch/skills/skill-creator/bin")
from dynamic_credentials import dynamic_credential_entry  # noqa: E402'''
WSD_NEW = '''SKILL_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
# Prefer the vendored copy (gear/awrawr-mcp/bin/vendor/) — the
# /opt/hatch/skills/skill-creator path was removed by the 2026-10-14
# platform re-render. Old platform paths stay as fallbacks.
for _dc_path in (
    os.path.join(os.path.dirname(os.path.abspath(__file__)), "vendor"),
    os.path.join(SKILL_DIR, "..", "skill-creator", "bin"),
    "/opt/hatch/skills/skill-creator/bin",
):
    if os.path.isdir(_dc_path) and _dc_path not in sys.path:
        sys.path.insert(0, _dc_path)
from dynamic_credentials import dynamic_credential_entry  # noqa: E402'''


def patch(path, old, new):
    with open(path) as f:
        src = f.read()
    count = src.count(old)
    if count != 1:
        print(f"SKIP {path}: anchor found {count}x (want 1)")
        return False
    with open(path, "w") as f:
        f.write(src.replace(old, new))
    py_compile.compile(path, doraise=True)
    print(f"PATCHED {path}")
    return True


def main():
    vendor = os.path.join(BASE, "vendor", "dynamic_credentials.py")
    if not os.path.isfile(vendor):
        print(f"FATAL: vendor copy missing: {vendor}")
        return 1
    ok = True
    ok &= patch(os.path.join(BASE, "exec.py"), EXEC_OLD, EXEC_NEW)
    ok &= patch(os.path.join(BASE, "ws_daemon.py"), WSD_OLD, WSD_NEW)
    if not ok:
        return 1
    # import smoke test of the vendor module
    sys.path.insert(0, os.path.join(BASE, "vendor"))
    import dynamic_credentials as dc
    assert hasattr(dc, "add_surrogate_to_request")
    assert hasattr(dc, "ensure_allowed_url")
    assert hasattr(dc, "dynamic_credential_entry")
    print("vendor import smoke test OK:", dc.__file__)
    r = subprocess.run(
        ["git", "-C", "/home/toxic/estate", "status", "--short"],
        capture_output=True, text=True,
    )
    print("git status:\n" + r.stdout)
    return 0


if __name__ == "__main__":
    sys.exit(main())
