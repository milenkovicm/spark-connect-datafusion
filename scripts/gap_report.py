#!/usr/bin/env python
"""Turn pytest results (and the optional function probe) into a Markdown gap report.

Inputs (defaults):
  pytests/reports/results.json     written by pytests/conftest.py
  pytests/reports/functions.json   written by scripts/probe_functions.py (optional)
Output:
  pytests/reports/GAPS.md

Failures are grouped by area (test module) and by root cause. The root cause is a short
signature derived from the error message, so 40 failures caused by one bug show up as one line.
"""

from __future__ import annotations

import argparse
import json
import re
from collections import Counter, defaultdict
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
REPORTS = ROOT / "pytests" / "reports"

# Ordered (pattern, category) rules; first match wins.
CATEGORIES = [
    (r"UNRESOLVED_ROUTINE|Cannot resolve routine", "missing function"),
    (r"TableFunctionImpl::call", "range()/table functions broken (DataFusion TableFunctionImpl API)"),
    (r"(?i)not implemented|todo|NOT_IMPLEMENTED|UNSUPPORTED|unsupported", "not implemented / unsupported"),
    (r"^AssertionError: assert None == '|getCondition|error_condition", "error condition missing"),
    (r"(?i)DID NOT RAISE", "no error raised (Spark raises)"),
    (r"(?i)columns|column name", "column naming"),
    (r"(?i)type|dtype|schema", "type / schema mismatch"),
    (r"^assert|AssertionError", "wrong result"),
]


def signature(entry: dict) -> str:
    """A short, de-duplicated root cause for a failing test."""
    err = entry.get("error", "") or ""
    et = entry.get("error_type", "")
    if et == "AssertionError" or err.startswith("assert"):
        return "wrong result"
    # normalise literals so similar messages collapse
    msg = re.sub(r"`[^`]*`", "`?`", err)
    msg = re.sub(r"'[^']*'", "'?'", msg)
    msg = re.sub(r"\b\d+\b", "N", msg)
    msg = re.sub(r"\s+", " ", msg).strip()
    return f"{et}: {msg[:160]}"


def category(entry: dict) -> str:
    text = f"{entry.get('error_type', '')}: {entry.get('error', '')}"
    for pat, cat in CATEGORIES:
        if re.search(pat, text):
            return cat
    return "error"


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--results", default=str(REPORTS / "results.json"))
    parser.add_argument("--functions", default=str(REPORTS / "functions.json"))
    parser.add_argument("--out", default=str(REPORTS / "GAPS.md"))
    args = parser.parse_args()

    data = json.loads(Path(args.results).read_text())
    results = data["results"]

    by_area: dict[str, list[dict]] = defaultdict(list)
    for r in results:
        by_area[r["area"]].append(r)

    lines = [
        "# Spark Connect compatibility gaps",
        "",
        f"Generated {data['generated_at']} with pyspark {data['pyspark_version']} (Python {data['python']}).",
        "",
        "## Summary by area",
        "",
        "| Area | Passed | Failed | Pass rate |",
        "| --- | ---: | ---: | ---: |",
    ]
    total_pass = total_fail = 0
    for area in sorted(by_area):
        items = by_area[area]
        p = sum(1 for r in items if r["outcome"] == "passed")
        f = sum(1 for r in items if r["outcome"] == "failed")
        total_pass += p
        total_fail += f
        rate = f"{100 * p / (p + f):.0f}%" if p + f else "-"
        lines.append(f"| {area} | {p} | {f} | {rate} |")
    rate = f"{100 * total_pass / (total_pass + total_fail):.0f}%" if total_pass + total_fail else "-"
    lines.append(f"| **total** | **{total_pass}** | **{total_fail}** | **{rate}** |")

    failed = [r for r in results if r["outcome"] == "failed"]

    # Root causes across all areas: the most valuable section for prioritising fixes.
    sig_counts = Counter(signature(r) for r in failed if signature(r) != "wrong result")
    lines += ["", "## Top root causes (errors raised by the server)", ""]
    lines += ["| Failures | Error |", "| ---: | --- |"]
    for sig, n in sig_counts.most_common(30):
        lines.append(f"| {n} | `{sig.replace('|', '/')}` |")

    cat_counts = Counter(category(r) for r in failed)
    lines += ["", "## Failures by category", ""]
    for cat, n in cat_counts.most_common():
        lines.append(f"- **{cat}**: {n}")

    lines += ["", "## Failures by area", ""]
    for area in sorted(by_area):
        fails = [r for r in by_area[area] if r["outcome"] == "failed"]
        if not fails:
            continue
        lines += [f"### {area} ({len(fails)})", "", "| Test | Category | Error |", "| --- | --- | --- |"]
        for r in fails:
            name = r["name"].replace("|", "/")
            err = (r.get("error") or "").replace("|", "/").replace("\n", " ")[:220]
            et = r.get("error_type", "")
            lines.append(f"| `{name}` | {category(r)} | {et}: {err} |")
        lines.append("")

    fpath = Path(args.functions)
    if fpath.exists():
        fdata = json.loads(fpath.read_text())
        fres = fdata["results"]
        c = Counter(r["status"] for r in fres)
        lines += [
            "## Function coverage probe",
            "",
            f"{len(fres)} functions from `pyspark.sql.functions`: **{c['resolved']}** resolved, "
            f"**{c['arity']}** exist but rejected the probe arguments, **{c['missing']}** missing, "
            f"**{c['error']}** other errors.",
            "",
            "### Missing functions",
            "",
        ]
        missing = sorted(r["sql_name"] for r in fres if r["status"] == "missing")
        lines.append(", ".join(f"`{m}`" for m in missing) or "_none_")
        others = [r for r in fres if r["status"] == "error"]
        if others:
            lines += ["", "### Other probe errors", "", "| Function | Error |", "| --- | --- |"]
            for r in others:
                lines.append(f"| `{r['sql_name']}` | {(r.get('error') or '').replace('|', '/')[:200]} |")
        lines.append("")

    Path(args.out).write_text("\n".join(lines) + "\n")
    print(f"wrote {args.out}: {total_pass} passed, {total_fail} failed")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
