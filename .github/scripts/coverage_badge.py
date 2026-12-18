#!/usr/bin/env python3
"""Writes an SVG coverage badge from a JaCoCo XML report.

Usage: coverage_badge.py REPORT.xml OUTPUT.svg

Prints the line coverage percentage. Uses only the standard library.
"""
import sys
import xml.etree.ElementTree as ET


def line_coverage(report_path: str) -> float:
    root = ET.parse(report_path).getroot()
    # The report-level counters are the direct children of <report>.
    for counter in root.findall("counter"):
        if counter.get("type") == "LINE":
            missed = int(counter.get("missed"))
            covered = int(counter.get("covered"))
            return 100.0 * covered / (missed + covered)
    raise SystemExit(f"no LINE counter in {report_path}")


def color(percent: float) -> str:
    if percent >= 90:
        return "#3fb950"
    if percent >= 80:
        return "#97ca00"
    if percent >= 70:
        return "#dfb317"
    return "#e05d44"


def badge(percent: float) -> str:
    label, value = "coverage", f"{percent:.1f}%"
    label_width, value_width = 63, 7 * len(value) + 10
    width = label_width + value_width
    return f"""<svg xmlns="http://www.w3.org/2000/svg" width="{width}" height="20" role="img" aria-label="{label}: {value}">
  <title>{label}: {value}</title>
  <rect width="{label_width}" height="20" fill="#555"/>
  <rect x="{label_width}" width="{value_width}" height="20" fill="{color(percent)}"/>
  <g fill="#fff" text-anchor="middle" font-family="Verdana,DejaVu Sans,sans-serif" font-size="11">
    <text x="{label_width / 2}" y="14">{label}</text>
    <text x="{label_width + value_width / 2}" y="14">{value}</text>
  </g>
</svg>
"""


def main() -> None:
    if len(sys.argv) != 3:
        raise SystemExit(__doc__)
    percent = line_coverage(sys.argv[1])
    with open(sys.argv[2], "w", encoding="utf-8") as out:
        out.write(badge(percent))
    print(f"{percent:.1f}")


if __name__ == "__main__":
    main()
