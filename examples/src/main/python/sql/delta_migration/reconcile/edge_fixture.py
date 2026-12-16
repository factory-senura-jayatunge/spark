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
- LazyString: the bytes are kept as is, so spaces and empty strings survive.
- Hadoop LineReader: a line ends at LF, CR or CRLF; EOF ends an unterminated line.

Usage: python3 -B edge_fixture.py OUT_FILE [--table]
"""
import json
import sys

S = "\x01"
NULL = None
# (id, line text without terminator, terminator, expected Hive (key, value), why)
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
    # E23 must stay the last line: it has no terminator.
    ("E23", "13" + S + "val_13_noeol", "", (13, "val_13_noeol"), "last line has no terminator"),
]


# Policy: the Delta job stores exactly what Hive reads from the same bytes, or refuses the
# whole file. Its key rule is -?[0-9]+ before the INT cast, so it must accept these lines
# and store Hive's (key, value) for each, and refuse a file holding any other line except
# E23 (checked on its own as E6). Refusing "+4" (E07) and "+3" (E24), which Hive reads as
# 4 and 3, is allowed by the policy.
ACCEPTED = ("E01", "E02", "E04", "E08", "E10", "E16", "E18", "E21", "E22", "E25", "E26")
SPARK_VALID = {c[0]: c[3] for c in CASES if c[0] in ACCEPTED}


def valid_cases():
    return [c for c in CASES if c[0] in SPARK_VALID]


def valid_fixture_bytes():
    return b"".join((line + "\n").encode("utf-8") for _, line, _, _, _ in valid_cases())


def valid_hive_rows():
    return [list(c[3]) for c in valid_cases()]


def valid_spark_rows():
    return [list(SPARK_VALID[c[0]]) for c in valid_cases()]


# A last line without LF. Hive reads it as a row, so the job must store that row as Hive
# reads it. Checked on its own (E6), not as a rejection.
NO_FINAL_LF = "E23"


def rejected_ids():
    return [c[0] for c in CASES if c[0] not in SPARK_VALID and c[0] != NO_FINAL_LF]


def single_case_hive_rows(cid):
    """Hive's expected rows for single_case_bytes(cid)."""
    case = next(c for c in CASES if c[0] == cid)
    return [list(CASES[0][3]), list(case[3])]


def single_case_bytes(cid):
    """E01 followed by one other line, with that line's own terminator."""
    first = CASES[0]
    case = next(c for c in CASES if c[0] == cid)
    return (first[1] + first[2] + case[1] + case[2]).encode("utf-8")


def fixture_bytes():
    return b"".join((line + end).encode("utf-8") for _, line, end, _, _ in CASES)


def expected_rows():
    return [list(exp) for _, _, _, exp, _ in CASES]


def table():
    def show(k, v):
        return "(%s, %s)" % ("NULL" if k is None else k, "NULL" if v is None else json.dumps(v))

    out = [
        "| ID | Line bytes | Hive 2.3 text SerDe (key, value) | Why "
        "| Passes Delta job rules: expected Spark (key, value) |",
        "|---|---|---|---|---|",
    ]
    for cid, line, end, (k, v), why in CASES:
        shown = (line + end).encode("utf-8")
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
