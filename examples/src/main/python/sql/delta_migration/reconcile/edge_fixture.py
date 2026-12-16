#!/usr/bin/env python3
"""Edge-case fixture for Hive's default text SerDe vs the Delta job.

Writes edge_kv.txt (bytes are fixed by CASES below) and prints the expected-behavior
table. Expectations under "hive" were derived by hand from Hive 2.3.10 (the Hive
version bundled by Spark 4.3.0, pom.xml hive.version) and Hadoop's LineReader:

- LazySerDeParameters: serialization.null.format defaults to "\\N"; a field equal
  to it is NULL (LazyStruct.uncheckedGetField).
- LazyStruct.parse: missing trailing fields are NULL, extra fields are ignored
  (last.column.takes.rest defaults to false).
- LazyInteger.init/parseInt: isNumberMaybe rejects empty and 1-byte non-digits;
  a leading '+' or '-' is accepted; any other non-digit (including a space) makes
  the value NULL; a '.' ends the integer part and the fraction is truncated if it
  is all digits; values outside INT range are NULL.
- LazyString: the bytes are kept as is, so spaces, empty strings and bytes that are not
  valid UTF-8 survive. A line given as bytes below is written to the file unchanged.
- Hadoop LineReader: a line ends at LF, CR or CRLF; EOF ends an unterminated line.

Usage: python3 -B edge_fixture.py OUT_FILE [--table]
"""
import json
import sys

S = "\x01"
NULL = None
# (id, line without terminator (text, or raw bytes), terminator, expected Hive (key, value), why)
# An expected value given as bytes is what Hive stores, byte for byte.
CASES = [
    ("E01", "1" + S + "val_1", "\n", (1, "val_1"), "plain row"),
    ("E02", "1" + S + "val_1", "\n", (1, "val_1"), "exact duplicate is kept"),
    ("E03", "\\N" + S + "val_nullkey", "\n", (NULL, "val_nullkey"), "key is the NULL sequence \\N"),
    ("E04", "2" + S + "\\N", "\n", (2, NULL), "value is the NULL sequence \\N"),
    (
        "E05",
        " 3" + S + "val_3_lead",
        "\n",
        (NULL, "val_3_lead"),
        "leading space in key: not a digit, NULL",
    ),
    ("E06", "3 " + S + "val_3_trail", "\n", (NULL, "val_3_trail"), "trailing space in key: NULL"),
    ("E07", "+4" + S + "val_4_plus", "\n", (4, "val_4_plus"), "leading + accepted"),
    ("E08", "-5" + S + "val_neg5", "\n", (-5, "val_neg5"), "negative key, passes key < 10"),
    ("E09", "5.7" + S + "val_5_dec", "\n", (5, "val_5_dec"), "decimal truncated to int part"),
    ("E10", "006" + S + "val_006", "\n", (6, "val_006"), "leading zeros"),
    ("E11", "7" + S + "val_7_crlf", "\r\n", (7, "val_7_crlf"), "CRLF line end, CR not kept"),
    ("E12", "8" + S + "val_8_cr", "\r", (8, "val_8_cr"), "bare CR line end"),
    ("E13", "9" + S + "val_9" + S + "extra", "\n", (9, "val_9"), "extra field ignored"),
    ("E14", "10", "\n", (10, NULL), "missing value field: NULL"),
    ("E15", "", "\n", (NULL, NULL), "empty line: one row of NULLs"),
    ("E16", "11" + S, "\n", (11, ""), "empty value is an empty string, not NULL"),
    ("E17", "2147483648" + S + "val_overflow", "\n", (NULL, "val_overflow"), "above INT max: NULL"),
    (
        "E18",
        "-2147483648" + S + "val_intmin",
        "\n",
        (-2147483648, "val_intmin"),
        "INT min accepted",
    ),
    ("E19", "abc" + S + "val_abc", "\n", (NULL, "val_abc"), "non-numeric key: NULL"),
    ("E20", "+" + S + "val_plus_only", "\n", (NULL, "val_plus_only"), "sign without digits: NULL"),
    ("E21", "12" + S + " val_12_spaces ", "\n", (12, " val_12_spaces "), "spaces in value kept"),
    ("E22", "14" + S + "val_\u00e9", "\n", (14, "val_\u00e9"), "non-ASCII UTF-8 value"),
    ("E24", "+3" + S + "val_plus3", "\n", (3, "val_plus3"), "leading + on a small key"),
    ("E25", "007" + S + "val_007", "\n", (7, "val_007"), "leading zeros: 007"),
    ("E26", "15" + S + "\\Nx", "\n", (15, "\\Nx"), "value longer than \\N is text, not NULL"),
    (
        "E27",
        " 3 " + S + "val_3_both",
        "\n",
        (NULL, "val_3_both"),
        "spaces on both sides of key: NULL",
    ),
    ("E28", "\t3" + S + "val_3_tab", "\n", (NULL, "val_3_tab"), "tab before key: NULL"),
    ("E29", "3\u2028" + S + "val_3_ls", "\n", (NULL, "val_3_ls"), "U+2028 after key: NULL"),
    (
        "E30",
        b"16\x01val_\xff_bad",
        "\n",
        (16, b"val_\xff_bad"),
        "byte 0xFF, not valid UTF-8: Hive keeps the byte",
    ),
    ("E31", b"17\x01caf\xe9", "\n", (17, b"caf\xe9"), "Latin-1 cafe: Hive keeps byte 0xE9"),
    ("E32", "18" + S + "caf\u00e9", "\n", (18, "caf\u00e9"), "UTF-8 cafe, valid non-ASCII value"),
    (
        "E33",
        b"19\x01val_\xed\xa0\x80",
        "\n",
        (19, b"val_\xed\xa0\x80"),
        "encoded surrogate U+D800, not valid UTF-8: Hive keeps the bytes",
    ),
    ("E34", "20" + S + "val_\U0001f600", "\n", (20, "val_\U0001f600"), "4-byte UTF-8 (U+1F600)"),
    # E23 must stay the last line: it has no terminator.
    ("E23", "13" + S + "val_13_noeol", "", (13, "val_13_noeol"), "last line has no terminator"),
]


# Policy: the Delta job stores exactly what Hive reads from the same bytes, or refuses the
# whole file. Its key rule is -?[0-9]+ before the INT cast, so it must accept these lines
# and store Hive's (key, value) for each, and refuse a file holding any other line except
# E23 (checked on its own as E6). Refusing "+4" (E07) and "+3" (E24), which Hive reads as
# 4 and 3, is allowed by the policy.
# Bytes that are not valid UTF-8 (E30, E31, E33, E35) must be refused too: a value read as a
# string would turn them into U+FFFD, which differs from what Hive stores.
ACCEPTED = (
    "E01",
    "E02",
    "E04",
    "E08",
    "E10",
    "E16",
    "E18",
    "E21",
    "E22",
    "E25",
    "E26",
    "E32",
    "E34",
)
SPARK_VALID = {c[0]: c[3] for c in CASES if c[0] in ACCEPTED}


def raw(line):
    return line if isinstance(line, bytes) else line.encode("utf-8")


def as_text(v):
    """A value as Spark returns it when collected: invalid UTF-8 becomes U+FFFD."""
    from hive_model import decode_value

    return decode_value(v) if isinstance(v, bytes) else v


def as_hex(v):
    return None if v is None else raw(v).hex().upper()


def valid_cases():
    return [c for c in CASES if c[0] in SPARK_VALID]


def valid_fixture_bytes():
    return b"".join(raw(line) + b"\n" for _, line, _, _, _ in valid_cases())


def valid_hive_rows():
    return [[c[3][0], as_text(c[3][1])] for c in valid_cases()]


def valid_hive_rows_hex():
    return [[c[3][0], as_hex(c[3][1])] for c in valid_cases()]


def valid_spark_rows():
    return [list(SPARK_VALID[c[0]]) for c in valid_cases()]


# A last line without LF. Hive reads it as a row, so the job must store that row as Hive
# reads it. Checked on its own (E6), not as a rejection.
NO_FINAL_LF = "E23"


# Lines that cannot sit in the full fixture, because only the last line can lack a LF. Each is
# measured on Hive and run through the Delta job on its own, after E01.
SINGLE_ONLY = [
    (
        "E35",
        b"21\x01val_\xff_noeol",
        "",
        (21, b"val_\xff_noeol"),
        "last line without LF holding byte 0xFF",
    ),
]
NOEOL_INVALID = "E35"


def rejected_ids():
    return [c[0] for c in CASES + SINGLE_ONLY if c[0] not in SPARK_VALID and c[0] != NO_FINAL_LF]


def _case(cid):
    return next(c for c in CASES + SINGLE_ONLY if c[0] == cid)


def single_case_hive_rows(cid):
    """Hive's expected rows for single_case_bytes(cid)."""
    return [[k, as_text(v)] for k, v in (CASES[0][3], _case(cid)[3])]


def single_case_hive_rows_hex(cid):
    return [[k, as_hex(v)] for k, v in (CASES[0][3], _case(cid)[3])]


def single_case_bytes(cid):
    """E01 followed by one other line, with that line's own terminator."""
    first, case = CASES[0], _case(cid)
    return raw(first[1]) + raw(first[2]) + raw(case[1]) + raw(case[2])


def fixture_bytes():
    return b"".join(raw(line) + raw(end) for _, line, end, _, _ in CASES)


def expected_rows():
    return [[k, as_text(v)] for _, _, _, (k, v), _ in CASES]


def expected_rows_hex():
    return [[k, as_hex(v)] for _, _, _, (k, v), _ in CASES]


def table():
    def show(k, v):
        if isinstance(v, bytes):
            shown = "bytes " + as_hex(v)
        else:
            shown = "NULL" if v is None else json.dumps(v)
        return "(%s, %s)" % ("NULL" if k is None else k, shown)

    out = [
        "| ID | Line bytes | Hive 2.3 text SerDe (key, value) | Why "
        "| Passes Delta job rules: expected Spark (key, value) |",
        "|---|---|---|---|---|",
    ]
    for cid, line, end, (k, v), why in CASES + SINGLE_ONLY:
        shown = raw(line) + raw(end)
        sv = SPARK_VALID.get(cid)
        out.append(
            "| %s | `%s` | %s | %s | %s |"
            % (
                cid,
                repr(shown)[2:-1].replace("|", "\\|"),
                show(k, v),
                why,
                (
                    show(*sv)
                    if sv
                    else (
                        "only as the last line: %s (E6)" % show(k, v)
                        if cid == NO_FINAL_LF
                        else "no: the job rejects a file with this line"
                    )
                ),
            )
        )
    return "\n".join(out)


if __name__ == "__main__":
    if len(sys.argv) < 2:
        sys.exit(__doc__)
    with open(sys.argv[1], "wb") as f:
        f.write(fixture_bytes())
    if "--table" in sys.argv:
        print(table())
