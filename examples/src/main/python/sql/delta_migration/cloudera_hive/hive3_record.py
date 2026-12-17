#
# Licensed to the Apache Software Foundation (ASF) under one or more
# contributor license agreements.  See the NOTICE file distributed with
# this work for additional information regarding copyright ownership.
# The ASF licenses this file to You under the Apache License, Version 2.0
# (the "License"); you may not use this file except in compliance with
# the License.  You may obtain a copy of the License at
#
#    http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
#

"""Compact, order-independent fingerprints of the hive.py outputs.

The Hive 3 baseline is recorded with these fingerprints so that a run without Java 8, Hadoop and
Hive 3 (such as CI) can still compare Spark and Delta with it. Every key count is kept in full.
"""

import hashlib
import json

MULTISETS = ("rows", "rows_hex", "filtered", "printed", "joined")


def multiset_digest(items):
    lines = sorted(json.dumps(x, separators=(",", ":")) for x in items)
    return hashlib.sha256("\n".join(lines).encode("utf-8")).hexdigest()


def frequencies_text(freq):
    return ",".join("%s:%d" % ("NULL" if k is None else k, n) for k, n in freq)


def fingerprint(o):
    return {
        "rows": len(o["rows"]),
        "count": o["count"],
        "distinct_keys": len(o["frequencies"]),
        "filtered": len(o["filtered"]),
        "joined": len(o["joined"]),
        "frequencies": frequencies_text(o["frequencies"]),
        "filtered_keys": [r[0] for r in o["filtered"]],
        "digests": {k: multiset_digest(o[k]) for k in MULTISETS},
    }


def differences(a, b):
    """Names of the fields where two fingerprints differ (empty when equal)."""
    out = [k for k in a if k != "digests" and a[k] != b.get(k)]
    out += ["digest:" + k for k in a["digests"] if a["digests"][k] != b["digests"].get(k)]
    return out
