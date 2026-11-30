"""Refresh the generated result tables inside REPORT.md.

Only the blocks between <!-- results:NAME --> and <!-- /results --> are
replaced by the content of results/NAME.md (or a JSON summary for
results/NAME.json). Everything else in REPORT.md, in particular the text
written by the group, is left untouched.

Usage: python3 scripts/update_report.py
"""

import json
import re
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
REPORT = ROOT / "REPORT.md"
RESULTS = ROOT / "results"
BLOCK = re.compile(r"(<!-- results:([\w.-]+) -->\n)(.*?)(<!-- /results -->)",
                   re.S)


def render(name):
    md = RESULTS / f"{name}.md"
    js = RESULTS / f"{name}.json"
    if md.exists():
        return md.read_text(encoding="utf-8")
    if js.exists():
        data = json.loads(js.read_text(encoding="utf-8"))
        if isinstance(data, dict):
            rows = ["| metric | value |", "|---|---|"]
            for key, value in data.items():
                if isinstance(value, dict):
                    for sub, v in value.items():
                        rows.append(f"| {key}.{sub} | {v} |")
                else:
                    rows.append(f"| {key} | {value} |")
            return "\n".join(rows) + "\n"
        return "```json\n" + json.dumps(data, indent=2) + "\n```\n"
    return f"_Result `{name}` not generated yet._\n"


def main():
    text = REPORT.read_text(encoding="utf-8")
    count = 0

    def replace(match):
        nonlocal count
        count += 1
        return match.group(1) + "\n" + render(match.group(2)) + "\n" \
            + match.group(4)

    REPORT.write_text(BLOCK.sub(replace, text), encoding="utf-8")
    print(f"{count} result blocks refreshed in {REPORT.name}")


if __name__ == "__main__":
    main()
