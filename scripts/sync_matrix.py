"""Plan stable batches from the eligible rows returned by each integration."""

import json
import os
import re
from collections import defaultdict
from pathlib import Path

BEM5_BATCH_SIZE = 50


def group_sort_key(name):
    match = re.fullmatch(r"([A-Za-z]+)(\d+)", name)
    return (match[1], int(match[2])) if match else (name, 0)


def group_name(row):
    return (row.bem or "").strip().upper() or "sem_grupo"


def species_ids():
    raw = os.getenv("BEM_ID", "").strip()
    if not raw:
        if os.getenv("SYNC_MODE") == "batch":
            raise ValueError("Lote sem IDs de espécies")
        return []
    ids = [int(value) for value in raw.split(",")]
    if min(ids) <= 0:
        raise ValueError("BEM_ID deve conter apenas IDs positivos")
    return ids


def select_rows(rows, ids):
    """Intersect the group filter with the integration's filtered ID query."""
    raw = os.getenv("BEM", "").strip()
    if raw:
        groups = {value.strip().upper() for value in raw.split(",")}
        if "" in groups:
            raise ValueError("Código de grupo vazio")
        rows = [row for row in rows if group_name(row).upper() in groups]
    if not rows and (raw or ids):
        raise ValueError("Nenhuma espécie elegível para os filtros informados")
    if os.getenv("SYNC_MODE") == "batch" and {row.id for row in rows} != set(ids):
        raise ValueError("As espécies elegíveis mudaram. Gere a matriz novamente.")
    return rows


def build_matrix(rows):
    groups = defaultdict(list)
    for row in rows:
        groups[group_name(row)].append(row.id)

    jobs = []
    for name in sorted(groups, key=group_sort_key):
        ids = sorted(groups[name])
        size = BEM5_BATCH_SIZE if name == "BEM5" else len(ids)
        for start in range(0, len(ids), size):
            batch = ids[start : start + size]
            label = name if len(ids) <= size else f"{name} lote {start // size + 1}"
            jobs.append({"label": label, "ids": ",".join(map(str, batch)), "count": len(batch)})
    return jobs


def write_matrix(rows):
    jobs = build_matrix(rows)
    if len(jobs) > 256:
        raise ValueError("A matriz ultrapassa o limite de 256 jobs")
    print(f"Espécies: {len(rows)} | Lotes: {len(jobs)}")
    with Path(os.environ["GITHUB_OUTPUT"]).open("a", encoding="utf-8") as output:
        print(f"matrix={json.dumps({'include': jobs})}", file=output)
        print(f"count={len(jobs)}", file=output)
