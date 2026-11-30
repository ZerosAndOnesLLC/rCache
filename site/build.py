#!/usr/bin/env python3
"""Build the rCache website (GitHub Pages) from site/ and the repository sources.

Facts that can drift (version, command list, compatibility notes) are read from
the source tree at build time instead of being copied into the pages:

  * version          <- Cargo.toml
  * command list     <- src/command/registry.rs
  * compatibility    <- FEATURES.md (embedded in llms-full.txt)

Usage: python3 site/build.py --out _site
Standard library only.
"""

from __future__ import annotations

import argparse
import datetime as dt
import html
import json
import re
import shutil
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
SITE = ROOT / "site"
BASE_URL = "https://zerosandonesllc.github.io/rCache/"
REPO_URL = "https://github.com/ZerosAndOnesLLC/rCache"
DISCORD_URL = "https://discord.gg/VXCQvUSk4Q"

# Handler module -> group shown in the reference.
MODULE_GROUPS = {
    "strings": "Strings",
    "keys": "Keys",
    "scan": "Keys",
    "sort": "Keys",
    "list": "Lists",
    "set": "Sets",
    "hash": "Hashes",
    "sorted_set": "Sorted sets",
    "stream": "Streams",
    "bitmap": "Bitmaps",
    "hyperloglog": "HyperLogLog",
    "geo": "Geospatial",
    "server_cmds": "Server and connection",
    "persistence_cmds": "Persistence",
    "acl": "Security",
    "scripting": "Scripting",
    "replication": "Replication",
    "cluster": "Cluster",
    "json": "JSON",
    "probabilistic": "Probabilistic",
    "ratelimit": "Rate limiting",
}

# Commands registered in shared modules (connection-level handlers, stubs).
NAME_GROUPS = {
    "AUTH": "Server and connection",
    "QUIT": "Server and connection",
    "MONITOR": "Server and connection",
    "COMMANDLOG": "Server and connection",
    "NAMESPACE": "Server and connection",
    "MODULE": "Server and connection",
    "LATENCY": "Server and connection",
    "MULTI": "Transactions",
    "EXEC": "Transactions",
    "DISCARD": "Transactions",
    "WATCH": "Transactions",
    "UNWATCH": "Transactions",
    "SUBSCRIBE": "Pub/Sub",
    "UNSUBSCRIBE": "Pub/Sub",
    "PSUBSCRIBE": "Pub/Sub",
    "PUNSUBSCRIBE": "Pub/Sub",
    "PUBLISH": "Pub/Sub",
    "PUBSUB": "Pub/Sub",
    "SPUBLISH": "Pub/Sub",
    "SSUBSCRIBE": "Pub/Sub",
    "SUNSUBSCRIBE": "Pub/Sub",
    "GEORADIUS": "Geospatial",
    "GEORADIUSBYMEMBER": "Geospatial",
    "GEORADIUS_RO": "Geospatial",
    "GEORADIUSBYMEMBER_RO": "Geospatial",
    "WAITAOF": "Persistence",
    "PFDEBUG": "HyperLogLog",
    "PFSELFTEST": "HyperLogLog",
    "FAILOVER": "Replication",
    "SYNC": "Replication",
    "MIGRATE": "Keys",
    "LCS": "Strings",
}
for _n in ("HEXPIRE", "HPEXPIRE", "HEXPIREAT", "HPEXPIREAT", "HPERSIST", "HTTL", "HPTTL",
           "HEXPIRETIME", "HPEXPIRETIME"):
    NAME_GROUPS[_n] = "Hashes"

# Commands that are recognised but limited. Everything else is "Supported".
# Keep in sync with FEATURES.md.
LIMITED = {
    "REPLICAOF": ("Accepted", "Replication is not implemented yet"),
    "SLAVEOF": ("Accepted", "Replication is not implemented yet"),
    "REPLCONF": ("Accepted", "Replication is not implemented yet"),
    "PSYNC": ("Accepted", "Replication is not implemented yet"),
    "SYNC": ("Accepted", "Replication is not implemented yet"),
    "FAILOVER": ("Accepted", "Replication is not implemented yet"),
    "WAIT": ("Accepted", "Always 0: no replicas"),
    "ROLE": ("Partial", "Always reports a primary with no replicas"),
    "WAITAOF": ("Partial", "Local fsync acknowledgements; replica count always 0"),
    "CLUSTER": ("Partial", "Single-node answers; no cluster mode"),
    "READONLY": ("Accepted", "No cluster mode"),
    "READWRITE": ("Accepted", "No cluster mode"),
    "ASKING": ("Accepted", "No cluster mode"),
    "SPUBLISH": ("Accepted", "Sharded pub/sub is not implemented yet"),
    "SSUBSCRIBE": ("Accepted", "Sharded pub/sub is not implemented yet"),
    "SUNSUBSCRIBE": ("Accepted", "Sharded pub/sub is not implemented yet"),
    "COMMANDLOG": ("Accepted", "Returns an empty log"),
    "LATENCY": ("Accepted", "Returns no samples"),
    "MODULE": ("Accepted", "Modules are not supported"),
    "PFDEBUG": ("Accepted", ""),
    "PFSELFTEST": ("Accepted", ""),
    "NAMESPACE": ("Partial", "Does not isolate keys yet"),
    "CLIENT": ("Partial", "TRACKING supports ON/OFF only; PAUSE not implemented"),
    "SCRIPT": ("Partial", "SCRIPT KILL has no effect"),
    "FUNCTION": ("Partial", "FUNCTION DUMP/RESTORE not implemented"),
    "DUMP": ("Partial", "Payload portable between rCache instances only"),
    "RESTORE": ("Partial", "Payload portable between rCache instances only"),
    "RESTORE-ASKING": ("Partial", "Payload portable between rCache instances only"),
    "MIGRATE": ("Partial", "Between rCache instances only"),
    "BGSAVE": ("Partial", "Runs synchronously"),
    "BGREWRITEAOF": ("Partial", "Runs synchronously"),
    "JSON.GET": ("Partial", "Simple paths only"),
}
for _n in ("HEXPIRE", "HPEXPIRE", "HEXPIREAT", "HPEXPIREAT", "HPERSIST", "HTTL", "HPTTL",
           "HEXPIRETIME", "HPEXPIRETIME"):
    LIMITED[_n] = ("Accepted", "Per-field expiration is not implemented yet")

GROUP_ORDER = [
    "Strings", "Keys", "Lists", "Sets", "Hashes", "Sorted sets", "Streams", "Bitmaps",
    "HyperLogLog", "Geospatial", "Transactions", "Pub/Sub", "Scripting", "Persistence",
    "Security", "Server and connection", "Replication", "Cluster", "JSON", "Probabilistic",
    "Rate limiting",
]


def read_version() -> str:
    m = re.search(r'^version\s*=\s*"([^"]+)"', (ROOT / "Cargo.toml").read_text(), re.M)
    if not m:
        sys.exit("build.py: version not found in Cargo.toml")
    return m.group(1)


def read_commands() -> list[dict]:
    src = (ROOT / "src/command/registry.rs").read_text()
    pattern = re.compile(r'self\.register\(\s*"([^"]+)",\s*super::(\w+)::\w+', re.S)
    seen: dict[str, dict] = {}
    for name, module in pattern.findall(src):
        group = NAME_GROUPS.get(name) or MODULE_GROUPS.get(module)
        if group is None:
            sys.exit(f"build.py: no group for command {name} (module {module}); "
                     "add it to MODULE_GROUPS or NAME_GROUPS")
        status, note = LIMITED.get(name, ("Supported", ""))
        seen[name] = {"name": name, "group": group, "status": status, "note": note}
    if len(seen) < 200:
        sys.exit(f"build.py: only {len(seen)} commands parsed; registry format changed?")
    order = {g: i for i, g in enumerate(GROUP_ORDER)}
    return sorted(seen.values(), key=lambda c: (order.get(c["group"], 99), c["name"]))


def render(template: str, values: dict[str, str]) -> str:
    def repl(m: re.Match) -> str:
        key = m.group(1)
        if key not in values:
            sys.exit(f"build.py: unknown placeholder {{{{{key}}}}}")
        return values[key]

    out = re.sub(r"\{\{([A-Z_]+)\}\}", repl, template)
    return out


def command_rows(commands: list[dict]) -> str:
    rows = []
    current = None
    for c in commands:
        if c["group"] != current:
            current = c["group"]
            rows.append(
                f'<tr class="group" data-group><th colspan="3" scope="colgroup" '
                f'id="{slug(current)}">{html.escape(current)}</th></tr>'
            )
        status_class = c["status"].lower()
        note = f'<span class="note">{html.escape(c["note"])}</span>' if c["note"] else ""
        rows.append(
            f'<tr data-name="{html.escape(c["name"].lower())}" '
            f'data-group-name="{html.escape(current.lower())}">'
            f'<td><code>{html.escape(c["name"])}</code></td>'
            f'<td>{html.escape(c["group"])}</td>'
            f'<td><span class="status {status_class}">{c["status"]}</span>{note}</td></tr>'
        )
    return "\n".join(rows)


def slug(text: str) -> str:
    return re.sub(r"[^a-z0-9]+", "-", text.lower()).strip("-")


def llms_full(version: str, commands: list[dict]) -> str:
    readme = (ROOT / "README.md").read_text()
    features = (ROOT / "FEATURES.md").read_text()
    by_group: dict[str, list[str]] = {}
    for c in commands:
        label = c["name"] if c["status"] == "Supported" else f'{c["name"]} ({c["status"].lower()})'
        by_group.setdefault(c["group"], []).append(label)
    cmd_lines = "\n".join(f"- **{g}**: {', '.join(names)}" for g, names in by_group.items())
    return f"""# rCache {version} — full documentation

Source: {REPO_URL} · Website: {BASE_URL}

{readme}

---

{features}

---

# Recognised commands ({len(commands)})

Commands marked "accepted" are recognised for client compatibility but have no effect yet;
"partial" commands work with the limitation listed in the compatibility matrix.

{cmd_lines}
"""


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", default="_site", type=Path)
    args = ap.parse_args()
    out: Path = args.out
    if out.exists():
        shutil.rmtree(out)
    out.mkdir(parents=True)

    version = read_version()
    commands = read_commands()
    today = dt.date.today().isoformat()
    supported = sum(1 for c in commands if c["status"] == "Supported")
    values = {
        "VERSION": version,
        "COMMAND_COUNT": str(len(commands)),
        "SUPPORTED_COUNT": str(supported),
        "BUILD_DATE": today,
        "BASE_URL": BASE_URL,
        "REPO_URL": REPO_URL,
        "DISCORD_URL": DISCORD_URL,
    }

    for name in ("index.html", "404.html", "llms.txt"):
        (out / name).write_text(render((SITE / name).read_text(), values))

    values["COMMAND_ROWS"] = command_rows(commands)
    (out / "commands.html").write_text(render((SITE / "commands.html").read_text(), values))

    for static in ("style.css", "favicon.svg", "og.png", "site.js"):
        shutil.copy2(SITE / static, out / static)

    (out / "commands.json").write_text(json.dumps(
        {"version": version, "generated": today, "commands": commands}, indent=1))
    (out / "llms-full.txt").write_text(llms_full(version, commands))
    (out / "sitemap.xml").write_text(f"""<?xml version="1.0" encoding="UTF-8"?>
<urlset xmlns="http://www.sitemaps.org/schemas/sitemap/0.9">
  <url><loc>{BASE_URL}</loc><lastmod>{today}</lastmod></url>
  <url><loc>{BASE_URL}commands.html</loc><lastmod>{today}</lastmod></url>
  <url><loc>{BASE_URL}llms.txt</loc><lastmod>{today}</lastmod></url>
  <url><loc>{BASE_URL}llms-full.txt</loc><lastmod>{today}</lastmod></url>
</urlset>
""")
    # Serve files as-is (no Jekyll processing).
    (out / ".nojekyll").write_text("")
    print(f"Built rCache {version} site: {len(commands)} commands "
          f"({supported} supported) -> {out}")


if __name__ == "__main__":
    main()
