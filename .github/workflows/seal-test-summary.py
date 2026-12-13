"""Print per-module surefire totals and every skipped test with its reason.

Reads <module>/target/surefire-reports/TEST-*.xml for each module named on the
command line and prints the summary as the last output of the job's test run.
Surefire 2.16 records no message for JUnit assumption failures or bare @Ignore,
so for those the reason is taken from the test method's source: its @Ignore
annotation or the Assume/assume* call that skipped it (parameterized tests skip
some parameter sets that way).
"""

import glob
import os
import re
import sys
import xml.etree.ElementTree as ET

_source_cache = {}


def _read_source(module, classname):
    key = (module, classname)
    if key not in _source_cache:
        path = os.path.join(module, "src", "test", "java", *classname.split(".")) + ".java"
        try:
            with open(path, encoding="utf-8", errors="replace") as handle:
                _source_cache[key] = handle.read().splitlines()
        except OSError:
            _source_cache[key] = None
    return _source_cache[key]


def _superclass(lines):
    for line in lines:
        match = re.search(r"\bclass\s+\w+\s+extends\s+([\w.]+)", line)
        if match:
            return match.group(1)
    return None


def _source_reason(module, classname, method):
    """Return the @Ignore/Assume line skipping `method`, searching superclasses."""
    name = method.split("[")[0].split(" ")[0]
    package = classname.rsplit(".", 1)[0]
    for _ in range(5):
        lines = _read_source(module, classname)
        if lines is None:
            return None
        for idx, line in enumerate(lines):
            if re.search(r"\bvoid\s+%s\s*\(" % re.escape(name), line):
                for prev in lines[max(0, idx - 4):idx]:
                    if re.search(r"@(org\.junit\.)?Ignore\b", prev):
                        return "@Ignore in source: " + prev.strip()
                for nxt in lines[idx + 1:idx + 12]:
                    if re.search(r"\bassume\w*\s*\(", nxt, re.IGNORECASE):
                        return "assumption not met for this parameter set: " + nxt.strip()
                return None
        parent = _superclass(lines)
        if not parent:
            return None
        classname = parent if "." in parent else package + "." + parent
    return None


grand = {"tests": 0, "failures": 0, "errors": 0, "skipped": 0}
skips = []
for module in sys.argv[1:]:
    totals = {"tests": 0, "failures": 0, "errors": 0, "skipped": 0}
    for path in sorted(glob.glob(os.path.join(module, "target", "surefire-reports", "TEST-*.xml"))):
        suite = ET.parse(path).getroot()
        for key in totals:
            totals[key] += int(suite.get(key, "0") or 0)
        for case in suite.iter("testcase"):
            skipped = case.find("skipped")
            if skipped is not None:
                classname = case.get("classname")
                reason = skipped.get("message") or _source_reason(module, classname, case.get("name"))
                reason = reason or "@Ignore / assumption (no message in report or source)"
                skips.append("%s: %s#%s - %s" % (module, classname, case.get("name"), reason))
    for key in totals:
        grand[key] += totals[key]
    print(
        "MODULE %s: tests=%d failures=%d errors=%d skipped=%d passed=%d"
        % (module, totals["tests"], totals["failures"], totals["errors"], totals["skipped"],
           totals["tests"] - totals["failures"] - totals["errors"] - totals["skipped"])
    )
for line in skips:
    print("SKIPPED " + line)
print(
    "TOTAL: tests=%d failures=%d errors=%d skipped=%d PASSED=%d"
    % (grand["tests"], grand["failures"], grand["errors"], grand["skipped"],
       grand["tests"] - grand["failures"] - grand["errors"] - grand["skipped"])
)
