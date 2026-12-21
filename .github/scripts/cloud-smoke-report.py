#!/usr/bin/env python3
"""Reports of the managed-cloud smoke test (hack/cloud-smoke).

Usage:
  cloud-smoke-report.py platform <results-dir> <planned-ids>
      Read <results-dir>/facts.json and <results-dir>/junit.xml, print the
      platform's Markdown summary (cluster facts, then one row per
      scenario) and write <results-dir>/result.json for the aggregate.
  cloud-smoke-report.py aggregate <dir> [<run-url>]
      Read every result.json under <dir> and print one table row per
      platform. Platforms that were planned but left no result (the job
      failed before testing, or was skipped) come from <dir>/*/status.json
      written by the workflow.

Always exits 0: a report must never fail a job.
"""
import importlib.util
import json
import os
import sys
import xml.etree.ElementTree as ET

HERE = os.path.dirname(os.path.abspath(__file__))


def load_e2e_summary():
    spec = importlib.util.spec_from_file_location("e2e_summary", os.path.join(HERE, "e2e-summary.py"))
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def read_json(path):
    try:
        with open(path, encoding="utf-8") as f:
            return json.load(f)
    except (OSError, ValueError):
        return {}


def junit_counts(path):
    counts = {"passed": 0, "failed": 0, "skipped": 0, "seconds": 0.0, "failures": [], "skips": []}
    try:
        cases = ET.parse(path).getroot().findall("testcase")
    except (OSError, ET.ParseError):
        return counts
    for case in cases:
        name = case.get("name", "")
        counts["seconds"] += float(case.get("time") or 0)
        failure, skip = case.find("failure"), case.find("skipped")
        if failure is not None:
            counts["failed"] += 1
            counts["failures"].append({"scenario": name, "where": failure.get("type", ""), "message": failure.get("message", "")})
        elif skip is not None:
            counts["skipped"] += 1
            counts["skips"].append({"scenario": name, "reason": skip.get("message", "")})
        else:
            counts["passed"] += 1
    return counts


def platform(results, planned_file):
    e2e = load_e2e_summary()
    facts = read_json(os.path.join(results, "facts.json"))
    junit = os.path.join(results, "junit.xml")
    counts = junit_counts(junit)
    planned = []
    try:
        with open(planned_file, encoding="utf-8") as f:
            planned = [p for p in f.read().replace(",", " ").split() if p]
    except OSError:
        pass
    ran = counts["passed"] + counts["failed"] + counts["skipped"]
    status = "fail" if counts["failed"] or ran < len(planned) or not ran else "pass"
    result = dict(facts, status=status, **{k: counts[k] for k in ("passed", "failed", "skipped", "seconds", "failures", "skips")},
                  planned=len(planned))
    with open(os.path.join(results, "result.json"), "w", encoding="utf-8") as f:
        json.dump(result, f, indent=2)

    name = facts.get("platform", "?")
    print(f"## Cloud smoke: {name}\n")
    print("| Bloodraven | Kubernetes | Node arch | Instance types | Zones |")
    print("| --- | --- | --- | --- | --- |")
    print(f"| {facts.get('bloodravenVersion', '?')} | {facts.get('kubernetesVersion', '?')} | "
          f"{', '.join(facts.get('nodeArchitectures', [])) or '?'} | "
          f"{', '.join(facts.get('instanceTypes', [])) or '?'} | {', '.join(facts.get('zones', [])) or '?'} |\n")
    e2e.main(["e2e-summary", f"Scenarios on {name}", junit, planned_file])


def duration(seconds):
    seconds = int(round(seconds or 0))
    return f"{seconds // 60}m{seconds % 60:02d}s"


def aggregate(root, run_url=""):
    rows, failures = [], []
    for dirpath, _, files in sorted(os.walk(root)):
        if "result.json" in files:
            r = read_json(os.path.join(dirpath, "result.json"))
        elif "status.json" in files:
            r = read_json(os.path.join(dirpath, "status.json"))
        else:
            continue
        name = r.get("platform", os.path.basename(dirpath))
        status = r.get("status", "?")
        mark = {"pass": "pass", "fail": "**FAIL**", "skipped": "skipped"}.get(status, status)
        counts = f"{r.get('passed', 0)}/{r.get('failed', 0)}/{r.get('skipped', 0)}" if "passed" in r else ""
        rows.append(f"| {name} | {mark} | {r.get('kubernetesVersion', '')} | {', '.join(r.get('nodeArchitectures', []))} | "
                    f"{counts} | {duration(r.get('seconds')) if 'seconds' in r else ''} | {r.get('note', '')} |")
        for f in r.get("failures", []):
            failures.append(f"- **{name}** `{f['scenario']}` ({f['where']}): {f['message'][:300]}")
        if status == "fail" and not r.get("failures"):
            failures.append(f"- **{name}**: {r.get('note') or 'failed before or outside the scenarios (see the job log)'}")
    print("| Platform | Result | Kubernetes | Node arch | Passed/failed/skipped | Scenario time | Note |")
    print("| --- | --- | --- | --- | --- | --- | --- |")
    print("\n".join(rows) if rows else "| (no platform ran) | | | | | | |")
    if failures:
        print("\n### Failures\n")
        print("\n".join(failures))
    if run_url:
        print(f"\nRun: {run_url} (JUnit and forensics are the run's artifacts)")


def main(argv):
    if len(argv) >= 4 and argv[1] == "platform":
        platform(argv[2], argv[3])
    elif len(argv) >= 3 and argv[1] == "aggregate":
        aggregate(argv[2], argv[3] if len(argv) > 3 else "")
    else:
        print(__doc__)


if __name__ == "__main__":
    try:
        main(sys.argv)
    except Exception as err:  # noqa: BLE001 - never fail the job
        print(f"cloud-smoke-report: {err}")
