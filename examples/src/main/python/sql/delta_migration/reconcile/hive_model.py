#!/usr/bin/env python3
"""Old Python model of Spark's examples/src/main/python/sql/hive.py (v4.3.0).

Written only from .source/hive.py and the raw .source/kv1.txt bytes. It keeps a
small on-disk stand-in for the Hive warehouse so repeated runs behave as the
source predicts: line 44 (CREATE TABLE IF NOT EXISTS) keeps an existing table,
and line 45 (LOAD DATA ... INTO TABLE, no OVERWRITE) adds another copy of the
input file to the table directory. This models predicted behavior. It is not a
Hive measurement.

Usage:
  python3 -B reconcile/hive_model.py --input .source/kv1.txt \
      --warehouse work/<fresh dir> --runs 1 --out <file.json>
"""
import argparse
import json
import os
import re
import shutil
import sys
from collections import Counter

sys.dont_write_bytecode = True

# Table created "USING hive" with no format options: textfile + LazySimpleSerDe,
# whose default field delimiter is Ctrl-A.
FIELD_SEP = b"\x01"
# Hadoop's LineRecordReader ends a line at LF, CR or CRLF.
LINE_BREAK = re.compile(rb"\r\n|\r|\n")
NULL_SEQUENCE = b"\\N"  # serialization.null.format default (Hive LazySerDeParameters)
INT_MIN, INT_MAX = -(2**31), 2**31 - 1
# hive.py:78-79, Row("key", "value") for i in range(1, 101)
RECORDS = [(i, "val_" + str(i)) for i in range(1, 101)]


def _is_digit(b):
    return 48 <= b <= 57


def parse_int(field):
    """INT column read from text, following Hive 2.3.10 LazyInteger.init/parseInt.

    NULL for: empty or obviously non-numeric text (LazyUtils.isNumberMaybe), any
    non-digit other than one leading sign (spaces included), a malformed fraction,
    or a value outside INT range. A '.' ends the integer part and the fraction is
    truncated, so "5.7" reads as 5.
    """
    if field is None:
        return None
    n = len(field)
    if n == 0 or (n == 1 and not _is_digit(field[0])):
        return None
    if n == 2 and not (_is_digit(field[0]) or _is_digit(field[1])):
        return None
    if n == 4 and field[0] in b"Nn":
        return None
    negative = field[0] == ord("-")
    i = 1 if negative or field[0] == ord("+") else 0
    value = 0
    while i < n:
        b = field[i]
        i += 1
        if _is_digit(b):
            value = value * 10 + (b - 48)
            if value > 2**31:
                return None
        elif b == ord("."):
            break
        else:
            return None
    while i < n:
        if not _is_digit(field[i]):
            return None
        i += 1
    value = -value if negative else value
    return value if INT_MIN <= value <= INT_MAX else None


def parse_text_table_file_bytes(data):
    """Rows of a (key INT, value STRING) textfile table, in file order, value as raw bytes."""
    lines = LINE_BREAK.split(data)
    if lines and lines[-1] == b"":
        lines.pop()
    rows = []
    for line in lines:
        fields = line.split(FIELD_SEP)
        key_f = fields[0]
        # Missing trailing columns read as NULL; extra fields are ignored.
        val_f = fields[1] if len(fields) > 1 else None
        key = None if key_f == NULL_SEQUENCE else parse_int(key_f)
        rows.append((key, None if val_f is None or val_f == NULL_SEQUENCE else val_f))
    return rows


def _utf8_size(b):
    if b < 0x80:
        return 1
    if 0xC2 <= b <= 0xDF:
        return 2
    if 0xE0 <= b <= 0xEF:
        return 3
    if 0xF0 <= b <= 0xF4:
        return 4
    return 0


def decode_value(v):
    """The value as Spark returns it when collected, from the bytes LazyString keeps.

    Each invalid sequence becomes one U+FFFD: a byte that cannot start a sequence, or a lead
    byte together with the continuation bytes (0x80-0xBF) it claims. This differs from
    Python's errors="replace" for an encoded surrogate (ED A0 80), which Spark 4.3.0
    returned as one U+FFFD. Stored bytes are compared separately, through hex(value).
    """
    if v is None:
        return None
    out, i, n = [], 0, len(v)
    while i < n:
        size = _utf8_size(v[i])
        if size:
            try:
                out.append(v[i : i + size].decode("utf-8"))
                i += size
                continue
            except UnicodeDecodeError:
                pass
        j = i + 1
        while size and j < min(n, i + size) and 0x80 <= v[j] <= 0xBF:
            j += 1
        out.append("\ufffd")
        i = j
    return "".join(out)


def hex_value(v):
    return None if v is None else v.hex().upper()


def parse_text_table_file(data):
    """Rows of a (key INT, value STRING) textfile table, in file order."""
    return [(k, decode_value(v)) for k, v in parse_text_table_file_bytes(data)]


class Warehouse:
    """Directory-backed stand-in for spark-warehouse/src."""

    def __init__(self, root):
        self.root = root
        self.table_dir = os.path.join(root, "src")

    def create_table_if_not_exists(self):
        if os.path.isdir(self.table_dir):
            return False
        os.makedirs(self.table_dir)
        return True

    def load_data_into(self, path):
        """LOAD DATA LOCAL INPATH ... INTO TABLE: copy, never replace."""
        base = os.path.basename(path)
        stem, ext = os.path.splitext(base)
        dest = os.path.join(self.table_dir, base)
        n = 0
        while os.path.exists(dest):
            n += 1
            dest = os.path.join(self.table_dir, "%s_copy_%d%s" % (stem, n, ext))
        shutil.copyfile(path, dest)
        return dest

    def files(self):
        return sorted(os.listdir(self.table_dir))

    def scan_bytes(self):
        rows = []
        for name in self.files():
            with open(os.path.join(self.table_dir, name), "rb") as f:
                rows.extend(parse_text_table_file_bytes(f.read()))
        return rows

    def scan(self):
        return [(k, decode_value(v)) for k, v in self.scan_bytes()]


def queries(src):
    """hive.py lines 48-83 over the rows of src."""
    count = len(src)  # SELECT COUNT(*) FROM src
    # SELECT key, value FROM src WHERE key < 10 ORDER BY key  (NULL key fails key < 10)
    filtered = sorted((r for r in src if r[0] is not None and r[0] < 10), key=lambda r: r[0])
    printed = ["Key: %d, Value: %s" % (k, v) for k, v in filtered]
    # SELECT * FROM records r JOIN src s ON r.key = s.key  (inner join, NULL never matches)
    by_key = {}
    for k, v in src:
        if k is not None:
            by_key.setdefault(k, []).append(v)
    joined = [(rk, rv, rk, sv) for rk, rv in RECORDS for sv in by_key.get(rk, [])]
    freq = Counter(k for k, _ in src)
    null_keys = freq.get(None, 0)
    return {
        "rows": [list(r) for r in src],
        "count": count,
        # A NULL key, if any, is its own group listed first (as GROUP BY key ORDER BY key does).
        "frequencies": [
            [k, n] for k, n in sorted(freq.items(), key=lambda kv: (kv[0] is not None, kv[0] or 0))
        ],
        "filtered": [list(r) for r in filtered],
        "printed": printed,
        "joined": [list(r) for r in joined],
    }, {"null_key_rows": null_keys}


def run_workload(warehouse, input_path):
    created = warehouse.create_table_if_not_exists()
    loaded = warehouse.load_data_into(input_path)
    result, meta = queries(warehouse.scan())
    result["rows_hex"] = [[k, hex_value(v)] for k, v in warehouse.scan_bytes()]
    meta.update(
        {
            "table_created": created,
            "loaded_file": os.path.basename(loaded),
            "table_files": warehouse.files(),
        }
    )
    return result, meta


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--input", required=True)
    ap.add_argument("--warehouse", required=True, help="must not exist yet")
    ap.add_argument("--runs", type=int, default=1)
    ap.add_argument("--out", required=True)
    a = ap.parse_args(argv)
    if os.path.exists(a.warehouse):
        sys.exit("refusing: warehouse %s already exists" % a.warehouse)
    wh = Warehouse(a.warehouse)
    for i in range(1, a.runs + 1):
        result, meta = run_workload(wh, a.input)
        print(
            "run %d: count=%d filtered=%d joined=%d files=%s"
            % (
                i,
                result["count"],
                len(result["filtered"]),
                len(result["joined"]),
                meta["table_files"],
            )
        )
    with open(a.out, "w") as f:
        json.dump(result, f)
    return 0


if __name__ == "__main__":
    sys.exit(main())
