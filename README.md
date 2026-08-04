# AGROVOC extractor

Bulk-downloads all RDF triples from the public AGROVOC SPARQL endpoint
(`https://agrovoc.fao.org/sparql`, ~10.08M triples in one graph) as
gzip-compressed N-Triples, with a rate limit and resumable checkpointing.

## Setup

```sh
export VIRTUAL_ENV=/home/adam/.venv/agrovoc
uv sync --active
```

## Run

```sh
uv run --active extract_agrovoc.py
```

Defaults: 5000 triples/request, 1.5s delay between requests (~2000
requests, roughly 1-1.5 hours end to end). Adjust with `--batch-size` and
`--delay` if you want it faster/gentler. Progress is checkpointed to
`data/checkpoint.json`; if the run is interrupted (Ctrl-C, network error,
etc.), just run the same command again and it resumes from the last
completed page. Use `--restart` to ignore the checkpoint and start over.

Output parts land in `data/parts/agrovoc_<offset>.nt.gz`.

## Merge + sanity check

```sh
uv run --active merge_parts.py
```

Combines all parts into `data/agrovoc.nt.gz` and prints the total triple
count, which should match the live `COUNT(*)` on the endpoint (the script
prints the curl command to check it).

## Why plain LIMIT/OFFSET

The endpoint is Apache Jena Fuseki. `SELECT DISTINCT ... ORDER BY` paging
(a common keyset-pagination approach for large dumps) forced a full
scan+sort on every page here and took 30s+ per page. Plain
`CONSTRUCT {?s ?p ?o} WHERE {?s ?p ?o} LIMIT n OFFSET k` with no ORDER BY
stayed under ~2s even at offset 9M, so that's what's used. This relies on
the dataset not being mutated mid-extraction, which is fine for the
FAO-hosted public copy (updated on its own release cycle, not by us).
