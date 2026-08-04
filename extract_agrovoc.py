#!/usr/bin/env python3
"""Rate-limited bulk extraction of AGROVOC RDF triples via SPARQL CONSTRUCT paging.

Pages through the whole default graph with plain `CONSTRUCT {?s ?p ?o} WHERE
{?s ?p ?o} LIMIT n OFFSET k` (no ORDER BY / DISTINCT: those forced a full
sort on this endpoint and made every page take 30s+; plain LIMIT/OFFSET
against the static graph stayed under ~2s even at offset 9M). Each page is
written as its own gzip-compressed N-Triples part file, and a checkpoint
file records the next offset to fetch so a killed/interrupted run can be
resumed without redownloading completed pages.

Usage:
    uv run extract_agrovoc.py
    uv run extract_agrovoc.py --batch-size 5000 --delay 1.5
    uv run extract_agrovoc.py --resume        # default; continues from checkpoint
    uv run extract_agrovoc.py --restart        # ignore checkpoint, start at offset 0
"""

from __future__ import annotations

import argparse
import gzip
import json
import logging
import sys
import time
from pathlib import Path

import requests
from requests.adapters import HTTPAdapter
from tqdm import tqdm
from urllib3.util.retry import Retry

DEFAULT_ENDPOINT = "https://agrovoc.fao.org/sparql"
DEFAULT_OUTPUT_DIR = Path(__file__).parent / "data"
CONTACT = "data@landportal.info"
USER_AGENT = f"agrovoc-bulk-extractor/1.0 (contact: {CONTACT}; one-off research dump)"

log = logging.getLogger("extract_agrovoc")


def build_session(timeout: float) -> requests.Session:
    session = requests.Session()
    session.headers.update({"User-Agent": USER_AGENT})
    retry = Retry(
        total=8,
        backoff_factor=2.0,
        status_forcelist=[429, 500, 502, 503, 504],
        allowed_methods=["GET"],
        respect_retry_after_header=True,
        raise_on_status=False,
    )
    adapter = HTTPAdapter(max_retries=retry)
    session.mount("https://", adapter)
    session.mount("http://", adapter)
    session.request_timeout = timeout  # type: ignore[attr-defined]
    return session


def sparql_get(session: requests.Session, endpoint: str, query: str, accept: str, timeout: float) -> requests.Response:
    resp = session.get(endpoint, params={"query": query}, headers={"Accept": accept}, timeout=timeout)
    resp.raise_for_status()
    return resp


def fetch_total_triples(session: requests.Session, endpoint: str, timeout: float) -> int:
    query = "SELECT (COUNT(*) AS ?c) WHERE {?s ?p ?o}"
    resp = sparql_get(session, endpoint, query, "application/sparql-results+json", timeout)
    data = resp.json()
    return int(data["results"]["bindings"][0]["c"]["value"])


def construct_page(session: requests.Session, endpoint: str, limit: int, offset: int, timeout: float) -> bytes:
    query = f"CONSTRUCT {{?s ?p ?o}} WHERE {{?s ?p ?o}} LIMIT {limit} OFFSET {offset}"
    resp = sparql_get(session, endpoint, query, "application/n-triples", timeout)
    return resp.content


def read_checkpoint(path: Path, batch_size: int) -> int:
    if not path.exists():
        return 0
    try:
        state = json.loads(path.read_text())
        saved_batch_size = int(state["batch_size"])
        if saved_batch_size != batch_size:
            log.error(
                "Checkpoint was created with --batch-size %d, but this run uses %d. "
                "Offsets would no longer line up with the part files on disk. "
                "Rerun with --batch-size %d, or use --restart to start over.",
                saved_batch_size, batch_size, saved_batch_size,
            )
            raise SystemExit(1)
        return int(state["next_offset"])
    except (json.JSONDecodeError, KeyError, ValueError):
        log.warning("Checkpoint file %s is unreadable, starting from offset 0", path)
        return 0


def write_checkpoint(path: Path, next_offset: int, batch_size: int) -> None:
    tmp = path.with_suffix(".tmp")
    tmp.write_text(json.dumps({"next_offset": next_offset, "batch_size": batch_size}))
    tmp.replace(path)


def count_ntriples_lines(data: bytes) -> int:
    if not data:
        return 0
    # Each triple is one non-blank line in N-Triples output.
    return sum(1 for line in data.split(b"\n") if line.strip())


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--endpoint", default=DEFAULT_ENDPOINT, help="SPARQL endpoint URL")
    parser.add_argument("--output-dir", type=Path, default=DEFAULT_OUTPUT_DIR, help="Directory for output parts")
    parser.add_argument("--batch-size", type=int, default=5000, help="Triples requested per page (LIMIT)")
    parser.add_argument("--delay", type=float, default=1.5, help="Seconds to sleep between requests (rate limit)")
    parser.add_argument("--timeout", type=float, default=120.0, help="Per-request HTTP timeout in seconds")
    parser.add_argument("--restart", action="store_true", help="Ignore checkpoint and start over from offset 0")
    parser.add_argument("--max-pages", type=int, default=None, help="Stop after this many pages (for testing)")
    parser.add_argument("-v", "--verbose", action="store_true")
    args = parser.parse_args()

    logging.basicConfig(
        level=logging.DEBUG if args.verbose else logging.INFO,
        format="%(asctime)s %(levelname)s %(message)s",
        datefmt="%H:%M:%S",
    )

    parts_dir = args.output_dir / "parts"
    parts_dir.mkdir(parents=True, exist_ok=True)
    checkpoint_path = args.output_dir / "checkpoint.json"

    session = build_session(args.timeout)

    log.info("Querying total triple count from %s", args.endpoint)
    try:
        total_triples = fetch_total_triples(session, args.endpoint, args.timeout)
    except requests.RequestException as exc:
        log.error("Could not reach endpoint: %s", exc)
        return 1
    log.info("Endpoint reports %d triples in the default graph", total_triples)

    offset = 0 if args.restart else read_checkpoint(checkpoint_path, args.batch_size)
    if offset:
        log.info("Resuming from checkpoint at offset %d", offset)

    pages_done = 0
    triples_written = 0
    pbar = tqdm(total=total_triples, initial=offset, unit="triple", desc="agrovoc")

    try:
        while True:
            if args.max_pages is not None and pages_done >= args.max_pages:
                log.info("Reached --max-pages=%d, stopping", args.max_pages)
                break

            part_path = parts_dir / f"agrovoc_{offset:010d}.nt.gz"

            if part_path.exists():
                # Part already downloaded in a previous run; trust it and skip ahead.
                with gzip.open(part_path, "rb") as f:
                    n = count_ntriples_lines(f.read())
                log.debug("Skipping existing part %s (%d triples)", part_path.name, n)
                offset += args.batch_size
                pbar.update(n)
                write_checkpoint(checkpoint_path, offset, args.batch_size)
                continue

            try:
                data = construct_page(session, args.endpoint, args.batch_size, offset, args.timeout)
            except requests.RequestException as exc:
                log.error("Request failed at offset %d after retries: %s", offset, exc)
                log.error("Checkpoint saved at offset %d; rerun the script to resume.", offset)
                return 1

            n = count_ntriples_lines(data)
            if n == 0:
                log.info("Empty page at offset %d: reached end of data", offset)
                break

            with gzip.open(part_path, "wb") as f:
                f.write(data)

            triples_written += n
            pages_done += 1
            offset += args.batch_size
            pbar.update(n)
            write_checkpoint(checkpoint_path, offset, args.batch_size)

            if n < args.batch_size:
                # Short page: this was the last one.
                log.info("Short page (%d < %d) at that offset: reached end of data", n, args.batch_size)
                break

            time.sleep(args.delay)
    finally:
        pbar.close()

    log.info("Done. %d pages fetched this run, %d triples written this run.", pages_done, triples_written)
    log.info("Parts are in %s -- run merge_parts.py to combine + verify.", parts_dir)
    return 0


if __name__ == "__main__":
    sys.exit(main())
