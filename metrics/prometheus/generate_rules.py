#!/usr/bin/env python3
"""Generate rules/ton-triage-alerts.yml from the dashboards' triage conditions registry.

  python3 metrics/prometheus/generate_rules.py            # write the file
  python3 metrics/prometheus/generate_rules.py --check     # fail on drift, write nothing

One alert per registry condition, so a threshold moves in one place and both the Triage strip and
the pager follow. The panel form and the rule form of a condition are two renderings of the same
definition; the rewrite that turns one into the other lives in the DSL (`Condition.rule_expr`).
"""

import argparse
import difflib
import re
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))

from metrics.grafana.dashgen.ton_overview import TRIAGE_CONDITIONS  # noqa: E402

RULES = ROOT / "metrics" / "prometheus" / "rules"
GENERATED = RULES / "ton-triage-alerts.yml"
HANDWRITTEN = RULES / "ton-alerts.yml"
GROUP = "ton.alerts.triage"
INTERVAL = "15s"
WIDTH = 96  # wrap generated PromQL at review width; whitespace is free in PromQL
PROSE = re.compile(r"\{\{[^}]*\}\}\S*|\S+")  # a {{ label }} reference wraps as one word

HEADER = f"""\
# GENERATED - do not edit. Every threshold, window and severity here comes from the triage
# conditions registry the dashboards read (TRIAGE_CONDITIONS in
# metrics/grafana/dashgen/ton_overview.py); this file is only its paging rendering.
#
#     python3 metrics/prometheus/generate_rules.py            # rewrite this file
#     python3 metrics/prometheus/generate_rules.py --check     # fail if it has drifted
#
# A panel may read dashboard variables and an alert rule may not, so each condition renders twice
# from one definition: inline with $job/$instance/${{slot_seconds:raw}} for the Triage strip, and
# here with the fleet filter dropped (the alert's own labels say where), fleet-wide aggregations
# grouped by {{job}} so one Prometheus scraping two chains alerts on each, Grafana's adaptive rate
# window fixed, the slot textbox joined from ton:slot_seconds (ton-deployment.yml, DEPLOYMENT-
# OWNED - without it the two slot-relative alerts never fire), and `bool` dropped so each 0/1
# panel signal becomes the filtering comparison an alert needs and {{{{ $value }}}} prints the
# measurement.
#
# Alerts NOT derived from a triage condition stay hand-written in ton-alerts.yml. A condition
# lives in one file or the other, never both - the generator refuses to emit a name that file
# still defines.

groups:
  - name: {GROUP}
    interval: {INTERVAL}
    rules:
"""

SCOPE_NOTE = {
    "node": "The reading is {{ $labels.instance }}'s own, over that node alone.",
    "chain": ("Aggregated per job over every node scraped for {{ $labels.job }}: the chain's "
              "reading, not one reporter's."),
}
PROVENANCE = ("TON Overview -> Triage shows who is breaching and since when; the threshold "
              "itself lives in TRIAGE_CONDITIONS (metrics/grafana/dashgen/ton_overview.py), "
              "which this rule is generated from.")


def duration(seconds):
    """Go duration, in the largest unit that divides: 60 -> 1m, 7200 -> 2h."""
    for unit, size in (("h", 3600), ("m", 60)):
        if seconds % size == 0:
            return f"{seconds // size}{unit}"
    return f"{seconds}s"


def atoms(expr):
    """`expr` split on the spaces outside its string literals, so wrapping cannot cut a token."""
    out, token, quoted = [], "", False
    for char in expr:
        quoted ^= char == '"'
        if char == " " and not quoted:
            out += [token] if token else []
            token = ""
        else:
            token += char
    return out + ([token] if token else [])


def wrapped(pieces, indent):
    """`pieces` greedily filled into lines of at most WIDTH columns at `indent`."""
    lines, line = [], ""
    for piece in pieces:
        candidate = f"{line} {piece}" if line else piece
        if line and len(indent) + len(candidate) > WIDTH:
            lines.append(indent + line)
            line = piece
        else:
            line = candidate
    return "\n".join(lines + [indent + line])


def block(key, text, indent, *, style):
    """A YAML block scalar: `|` keeps the PromQL as written, `>-` folds prose back into a line."""
    pieces = atoms(text) if style == "|" else PROSE.findall(text)
    return f"{indent}{key}: {style}\n" + wrapped(pieces, indent + "  ")


def summary(condition):
    """Who, what, and the number - the one line a pager shows before anything else."""
    who = "{{ $labels.instance }}" if condition.scope == "node" else "{{ $labels.job }}"
    return f"{who} - {condition.label}, now {{{{ $value }}}} ({condition.threshold})"


def description(condition):
    return " ".join((
        f"Triage condition `{condition.key}` has held {condition.threshold} for",
        f"{duration(condition.for_s)}.", SCOPE_NOTE[condition.scope], PROVENANCE,
    ))


def rule(condition):
    lines = [f"      - alert: {condition.alertname}"]
    lines.append(block("expr", condition.rule_expr, " " * 8, style="|"))
    lines.append(f"        for: {duration(condition.for_s)}")
    lines.append("        labels:")
    lines.append(f"          severity: {condition.severity}")
    lines.append("        annotations:")
    lines.append(block("summary", summary(condition), " " * 10, style=">-"))
    lines.append(block("description", description(condition), " " * 10, style=">-"))
    return "\n".join(lines)


def alerting(conditions):
    return [c for c in conditions if c.alertname]


def collisions(conditions):
    """Names still defined by hand: the registry and ton-alerts.yml must not both own a rule."""
    hand = set(re.findall(r"^\s*- alert:\s*(\S+)", HANDWRITTEN.read_text(), re.M))
    return sorted(hand.intersection(c.alertname for c in alerting(conditions)))


def render(conditions):
    return HEADER + "\n\n".join(rule(c) for c in alerting(conditions)) + "\n"


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--check", action="store_true", help="diff against the committed file")
    args = parser.parse_args(argv)

    duplicated = collisions(TRIAGE_CONDITIONS)
    if duplicated:
        print(f"{HANDWRITTEN.name} still defines registry-owned alerts: {', '.join(duplicated)}")
        return 1

    text = render(TRIAGE_CONDITIONS)
    if not args.check:
        GENERATED.write_text(text, encoding="utf-8")
        print(f"wrote {GENERATED} ({len(alerting(TRIAGE_CONDITIONS))} alerts)")
        return 0

    on_disk = GENERATED.read_text(encoding="utf-8") if GENERATED.exists() else ""
    if on_disk == text:
        print(f"{GENERATED.name}: match")
        return 0
    print(f"{GENERATED.name}: DRIFT")
    sys.stdout.writelines(difflib.unified_diff(
        on_disk.splitlines(keepends=True), text.splitlines(keepends=True),
        fromfile=str(GENERATED), tofile="generated", n=1))
    return 1


if __name__ == "__main__":
    sys.exit(main())
