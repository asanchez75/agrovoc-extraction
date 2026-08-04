#!/usr/bin/env python3
"""Merge downloaded AGROVOC N-Triples part files into one file and sanity-check the count.

Usage:
    uv run merge_parts.py
    uv run merge_parts.py --output-dir data --merged agrovoc.nt.gz
"""

from __future__ import annotations

import argparse
import gzip
import sys
from pathlib import Path

DEFAULT_OUTPUT_DIR = Path(__file__).parent / "data"


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output-dir", type=Path, default=DEFAULT_OUTPUT_DIR)
    parser.add_argument("--merged", default="agrovoc.nt.gz", help="Merged output filename, written under --output-dir")
    args = parser.parse_args()

    parts_dir = args.output_dir / "parts"
    parts = sorted(parts_dir.glob("agrovoc_*.nt.gz"))
    if not parts:
        print(f"No part files found in {parts_dir}", file=sys.stderr)
        return 1

    merged_path = args.output_dir / args.merged
    total_lines = 0
    with gzip.open(merged_path, "wb") as out:
        for part in parts:
            with gzip.open(part, "rb") as f:
                data = f.read()
            out.write(data)
            total_lines += sum(1 for line in data.split(b"\n") if line.strip())

    print(f"Merged {len(parts)} parts -> {merged_path}")
    print(f"Total triples written: {total_lines}")
    print("Compare this against the live endpoint count with:")
    print(
        '  curl -s "https://agrovoc.fao.org/sparql" '
        "--data-urlencode \"query=SELECT (COUNT(*) AS ?c) WHERE {?s ?p ?o}\" "
        '-H "Accept: application/sparql-results+json"'
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
