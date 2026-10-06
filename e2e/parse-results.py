#!/usr/bin/env python3
# SPDX-FileCopyrightText: 2026 Unparallel Innovation, Lda.
# SPDX-License-Identifier: MIT
"""Turn the functional suite's surefire XML into e2e result rows.

Usage: parse-results.py <report-dir> <path/to/EndToEndIT.java>

Scenario IDs (E2E-nn) live in each test's @DisplayName; surefire records the
Java method name, so the mapping is read from the source. Every scenario
declared in EndToEndIT must appear in the XML — a scenario that did not run
is a failure, not a silent omission. Appends rows to <report-dir>/results.tsv
and exits 1 if any row failed or nothing ran.
"""
import glob
import re
import sys
import xml.etree.ElementTree as ET


def main(report: str, source: str) -> int:
    declared = {}
    with open(source, encoding="utf-8") as f:
        text = f.read()
    for m in re.finditer(r'@DisplayName\("(E2E-\d+)\s+([^"]*)"\)\s*void\s+(\w+)', text):
        declared[m.group(3)] = (m.group(1), m.group(2))

    rows, seen = [], set()
    for path in sorted(glob.glob(f"{report}/surefire/TEST-*EndToEndIT.xml")):
        for case in ET.parse(path).getroot().iter("testcase"):
            method = case.get("name", "")
            scenario, description = declared.get(method, (method, ""))
            seen.add(method)
            problem = case.find("failure")
            if problem is None:
                problem = case.find("error")
            if problem is not None:
                message = (problem.get("message") or problem.tag).replace("\n", " ").replace("\t", " ")[:220]
                rows.append((scenario, description, "FAIL", message))
            else:
                rows.append((scenario, description, "PASS", f"{float(case.get('time', 0)):.1f}s"))

    for method, (scenario, description) in declared.items():
        if method not in seen:
            rows.append((scenario, description, "FAIL", "declared in EndToEndIT but did not run"))
    if not declared:
        rows.append(("E2E-SUITE", "functional suite", "FAIL", "no scenarios found in EndToEndIT"))

    rows.sort(key=lambda r: r[0])
    with open(f"{report}/results.tsv", "a", encoding="utf-8") as out:
        for r in rows:
            out.write("\t".join(r) + "\n")
            print(f"   [{r[2]}] {r[0]} {r[1]} — {r[3]}")
    print(f"   {len(seen & declared.keys())} of {len(declared)} declared scenarios executed")
    return 0 if rows and all(r[2] == "PASS" for r in rows) else 1


if __name__ == "__main__":
    sys.exit(main(sys.argv[1], sys.argv[2]))
