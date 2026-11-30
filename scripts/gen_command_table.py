#!/usr/bin/env python3
"""Generate src/command/command_table.json from Valkey's command definitions.

Valkey describes every command in src/commands/*.json (BSD-3-Clause; see
THIRD_PARTY_NOTICES.md). rCache uses this metadata for COMMAND INFO / DOCS /
GETKEYS and ACL categories. Usage:

    python3 scripts/gen_command_table.py <valkey-source-dir>   # currently 9.2.1
"""
import json
import sys
from pathlib import Path

KEEP = ("summary", "since", "group", "complexity", "arity", "container", "command_flags",
        "acl_categories", "command_tips", "key_specs", "doc_flags", "deprecated_since",
        "replaced_by", "history", "arguments")


def main() -> None:
    src = Path(sys.argv[1]) / "src" / "commands"
    out = {}
    for path in sorted(src.glob("*.json")):
        for name, spec in json.loads(path.read_text()).items():
            entry = {k: spec[k] for k in KEEP if k in spec}
            full = f"{spec['container']}|{name}" if "container" in spec else name
            out[full.upper()] = entry
    dest = Path(__file__).resolve().parent.parent / "src" / "command" / "command_table.json"
    dest.write_text(json.dumps(out, separators=(",", ":"), sort_keys=True))
    print(f"wrote {len(out)} command definitions to {dest}")


if __name__ == "__main__":
    main()
