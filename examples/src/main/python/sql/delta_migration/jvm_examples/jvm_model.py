#!/usr/bin/env python3
"""Expected results for the JVM Hive examples, derived from the bytes of kv1.txt alone.

kv1.txt is read the way Hive's LazySimpleSerDe reads a well-formed line: split on byte 0x01,
the first field as a decimal INT key, the second field as the value bytes. Lines that are not
of that form raise, because this model only covers the unmodified example input.
"""
from collections import Counter


def parse_kv1(data):
    if not data.endswith(b"\n"):
        raise ValueError("kv1 must end with LF")
    rows = []
    for i, line in enumerate(data[:-1].split(b"\n"), 1):
        parts = line.split(b"\x01")
        if len(parts) != 2 or not parts[0].isdigit():
            raise ValueError("line %d is not KEY 0x01 VALUE" % i)
        rows.append((int(parts[0]), parts[1]))
    return rows


def src_after(rows, loads):
    return [(k, v.decode("utf-8"), v.hex().upper()) for k, v in rows] * loads


def expected_src(rows, loads, records_max):
    src = src_after(rows, loads)
    freq = Counter(k for k, _, _ in src)
    filt = sorted(((k, v) for k, v, _ in src if k < 10), key=lambda x: x[0])
    joined = [(k, "val_%d" % k, k, v) for k, v, _ in src if 1 <= k <= records_max]
    return {
        "rows": src,
        "count": len(src),
        "frequencies": sorted([k, n] for k, n in freq.items()),
        "filtered": [list(x) for x in filt],
        "printed": ["Key: %d, Value: %s" % x for x in filt],
        "joined": [list(x) for x in joined],
    }


def multiset_diff(a, b, limit=10):
    """Rows in a but not in b and rows in b but not in a, as counted multisets."""
    ca = Counter(tuple(x) for x in a)
    cb = Counter(tuple(x) for x in b)
    only_a = list((ca - cb).items())[:limit]
    only_b = list((cb - ca).items())[:limit]
    return only_a, only_b


def parse_show_tables(text):
    """Parse every table printed by Dataset.show() from stdout, in order."""
    tables, lines, i = [], text.splitlines(), 0
    while i < len(lines):
        ln = lines[i]
        if ln.startswith("+") and ln.endswith("+") and set(ln) <= {"+", "-"}:
            if i + 2 < len(lines) and lines[i + 1].startswith("|") and lines[i + 2] == ln:
                header = [c.strip() for c in lines[i + 1][1:-1].split("|")]
                rows, j = [], i + 3
                while j < len(lines) and lines[j].startswith("|"):
                    rows.append([c.strip() for c in lines[j][1:-1].split("|")])
                    j += 1
                if j >= len(lines) or lines[j] != ln:
                    raise ValueError("unterminated show() table at line %d" % (i + 1))
                more = j + 1 < len(lines) and lines[j + 1].startswith("only showing top")
                tables.append({"header": header, "rows": rows, "truncated": more})
                i = j + 1
                continue
        i += 1
    return tables
