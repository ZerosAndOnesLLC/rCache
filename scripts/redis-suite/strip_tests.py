"""Copy a Redis Tcl test unit, dropping `test {...} {...}` blocks whose body
mentions any of the given words (for features rCache doesn't implement, so
one unsupported command doesn't abort the whole unit).

Usage: strip_tests.py in.tcl out.tcl WORD [WORD ...]
"""
import re
import sys

src, dst, words = sys.argv[1], sys.argv[2], sys.argv[3:]
text = open(src).read()
out = []
i = 0
pat = re.compile(r'^(\s*)test\s', re.M)
while True:
    m = pat.search(text, i)
    if not m:
        out.append(text[i:])
        break
    start = m.start()
    # Find the end of this test command: balance braces from the first '{'
    # or '"' after "test".
    j = m.end()
    depth = 0
    end = None
    k = j
    args_seen = 0
    while k < len(text):
        c = text[k]
        if c == '\\':
            k += 2
            continue
        if c == '{':
            depth += 1
        elif c == '}':
            depth -= 1
            if depth == 0:
                args_seen += 1
        elif c == '"' and depth == 0:
            # quoted test name
            q = k + 1
            while q < len(text) and text[q] != '"':
                q += 2 if text[q] == '\\' else 1
            k = q
            args_seen += 1
        elif c == '\n' and depth == 0 and args_seen >= 2:
            end = k
            break
        k += 1
    if end is None:
        end = len(text)
    block = text[start:end]
    out.append(text[i:start])
    if any(w in block for w in words):
        out.append(m.group(1) + "# (test removed: uses " + ",".join(words) + ")")
    else:
        out.append(block)
    i = end
open(dst, 'w').write(''.join(out))
