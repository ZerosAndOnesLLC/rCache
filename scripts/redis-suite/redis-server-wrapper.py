#!/usr/bin/env python3
"""Stand-in for src/redis-server so Redis's Tcl test suite can start rCache.

Usage (as the harness calls it): redis-server [config-file] [--directive value ...]

Translates the redis.conf-style file the harness generates (plus any extra
--directive arguments) into rCache command-line flags, changes into `dir`,
prints the log lines the harness waits for, and execs rCache (same PID).
The rCache binary is taken from $RCACHE_BIN.
"""
import os
import shlex
import sys

BIN = os.environ.get("RCACHE_BIN", "rcache")

# redis.conf directive -> rCache flag (value passed through).
DIRECT = {
    "port": "--port",
    "bind": "--bind",
    "databases": "--databases",
    "maxclients": "--maxclients",
    "requirepass": "--requirepass",
    "maxmemory": "--maxmemory",
    "maxmemory-policy": "--maxmemory-policy",
    "maxmemory-samples": "--maxmemory-samples",
    "dbfilename": "--dbfilename",
    "appendonly": "--appendonly",
    "appendfilename": "--appendfilename",
    "appendfsync": "--appendfsync",
    "lfu-log-factor": "--lfu-log-factor",
    "lfu-decay-time": "--lfu-decay-time",
    "slowlog-log-slower-than": "--slowlog-log-slower-than",
    "slowlog-max-len": "--slowlog-max-len",
    "protected-mode": "--protected-mode",
    "aclfile": "--aclfile",
    "acl-pubsub-default": "--acl-pubsub-default",
    "acllog-max-len": "--acllog-max-len",
    "lua-enable-insecure-api": "--lua-enable-insecure-api",
    "lua-enable-deprecated-api": "--lua-enable-insecure-api",
}


def quote(v):
    """Quote a directive argument so rCache's config-style splitter reads it
    back unchanged (an empty string, or one with spaces or quotes)."""
    if v and not any(c in v for c in " \t\"'\\"):
        return v
    return '"' + v.replace("\\", "\\\\").replace('"', '\\"') + '"'


def parse_config(lines):
    out = []
    for line in lines:
        line = line.strip()
        if not line or line.startswith("#"):
            continue
        try:
            parts = shlex.split(line)
        except ValueError:
            parts = line.split()
        if parts:
            out.append((parts[0].lower(), parts[1:]))
    return out


def main():
    argv = sys.argv[1:]
    directives = []
    if argv and not argv[0].startswith("--"):
        with open(argv[0]) as f:
            directives.extend(parse_config(f.readlines()))
        argv = argv[1:]
    # Extra "--name value ..." arguments, as Redis accepts them.
    i = 0
    while i < len(argv):
        if argv[i].startswith("--"):
            name = argv[i][2:].lower()
            vals = []
            i += 1
            while i < len(argv) and not argv[i].startswith("--"):
                vals.append(argv[i])
                i += 1
            directives.append((name, vals))
        else:
            i += 1

    flags = ["--protected-mode", "no"]
    workdir = None
    for name, vals in directives:
        if name == "dir" and vals:
            workdir = vals[0]
        elif name == "user":
            flags += ["--user", " ".join(map(quote, vals))]
        elif name == "role":
            flags += ["--role", " ".join(map(quote, vals))]
        elif name in DIRECT and vals:
            flags += [DIRECT[name], " ".join(vals)]
    if workdir:
        os.makedirs(workdir, exist_ok=True)
        os.chdir(workdir)

    pid = os.getpid()
    sys.stdout.write(f"{pid}:M * rCache wrapper PID: {pid}\n")
    sys.stdout.write(f"{pid}:M * Server initialized\n")
    sys.stdout.write(f"{pid}:M * Ready to accept connections tcp\n")
    sys.stdout.flush()
    os.execv(BIN, [BIN] + flags)


if __name__ == "__main__":
    main()
