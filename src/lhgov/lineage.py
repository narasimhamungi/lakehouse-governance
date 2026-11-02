"""Run-level lineage: every job writes one lineage_run row and one edge per
(input dataset, output dataset) it touched, with row counts. Edges that
lhgov observes are drawn solid; edges declared in config/lineage_declared.yml
(jobs in marketdata-lakehouse that lhgov does not run) are drawn dashed, so
the graph never presents a declared dependency as an observed one."""
from __future__ import annotations

import re
import subprocess
import uuid
from dataclasses import dataclass
from pathlib import Path

import yaml

from lhgov import __version__
from lhgov.db import Json
from lhgov.settings import PROJECT_ROOT

LAYER_ORDER = ("source", "landing", "bronze", "silver", "gold", "governance", "serving")


def code_version() -> str:
    try:
        sha = subprocess.run(["git", "rev-parse", "--short", "HEAD"], cwd=PROJECT_ROOT,
                             capture_output=True, text=True, timeout=5)
        if sha.returncode == 0 and sha.stdout.strip():
            return f"{__version__}+{sha.stdout.strip()}"
    except (OSError, subprocess.SubprocessError):
        pass
    return __version__


def start_run(conn, job_name: str, parameters: dict | None = None) -> uuid.UUID:
    run_id = uuid.uuid4()
    with conn.cursor() as cur:
        cur.execute(
            "INSERT INTO governance.lineage_run (run_id, job_name, code_version, parameters) VALUES (%s, %s, %s, %s)",
            (str(run_id), job_name, code_version(), Json(parameters or {})),
        )
    conn.commit()
    return run_id


def add_edge(conn, run_id: uuid.UUID, input_dataset: str, output_dataset: str, *, source_id: str | None = None,
             input_partition: str | None = None, output_partition: str | None = None,
             rows_in: int | None = None, rows_out: int | None = None) -> None:
    with conn.cursor() as cur:
        cur.execute(
            """INSERT INTO governance.lineage_edge
                   (run_id, source_id, input_dataset, output_dataset, input_partition, output_partition, rows_in, rows_out)
               VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
               ON CONFLICT (run_id, input_dataset, output_dataset) DO UPDATE
                 SET rows_in = EXCLUDED.rows_in, rows_out = EXCLUDED.rows_out""",
            (str(run_id), source_id, input_dataset, output_dataset, input_partition, output_partition, rows_in, rows_out),
        )
    conn.commit()


def finish_run(conn, run_id: uuid.UUID, status: str) -> None:
    with conn.cursor() as cur:
        cur.execute("UPDATE governance.lineage_run SET finished_at = clock_timestamp(), status = %s WHERE run_id = %s",
                    (status, str(run_id)))
    conn.commit()


@dataclass(frozen=True)
class GraphEdge:
    src: str
    dst: str
    job: str
    rows_out: int | None
    observed: bool


def observed_edges(conn) -> list[GraphEdge]:
    """Latest edge per (input, output, job)."""
    with conn.cursor() as cur:
        cur.execute(
            """SELECT DISTINCT ON (e.input_dataset, e.output_dataset, r.job_name)
                      e.input_dataset, e.output_dataset, r.job_name, e.rows_out
               FROM governance.lineage_edge e
               JOIN governance.lineage_run r USING (run_id)
               WHERE r.status <> 'running'
               ORDER BY e.input_dataset, e.output_dataset, r.job_name, r.started_at DESC"""
        )
        return [GraphEdge(a, b, job, rows, True) for a, b, job, rows in cur.fetchall()]


def declared_edges(path: Path) -> list[GraphEdge]:
    if not path.exists():
        return []
    raw = yaml.safe_load(path.read_text(encoding="utf-8")) or {}
    edges = []
    for job in raw.get("jobs", []):
        for src in job["inputs"]:
            for dst in job["outputs"]:
                edges.append(GraphEdge(src, dst, job["name"], None, False))
    return edges


def _node_id(name: str) -> str:
    return "n_" + re.sub(r"[^A-Za-z0-9_]", "_", name)


def _layer(name: str) -> str:
    head = name.split(".", 1)[0]
    return head if head in LAYER_ORDER else "governance"


def merge_edges(observed: list[GraphEdge], declared: list[GraphEdge]) -> list[GraphEdge]:
    seen = {(e.src, e.dst) for e in observed}
    return observed + [e for e in declared if (e.src, e.dst) not in seen]


def render_mermaid(edges: list[GraphEdge]) -> str:
    nodes = sorted({e.src for e in edges} | {e.dst for e in edges},
                   key=lambda n: (LAYER_ORDER.index(_layer(n)), n))
    lines = ["flowchart LR"]
    styles = {
        "source": "fill:#f2f2f2,stroke:#888", "landing": "fill:#fff4e5,stroke:#c77700",
        "bronze": "fill:#f6e3d0,stroke:#9c5b1c", "silver": "fill:#eef1f4,stroke:#6b7a89",
        "gold": "fill:#fff7cc,stroke:#b38f00", "governance": "fill:#fde8e8,stroke:#b42318",
        "serving": "fill:#e6f4ea,stroke:#1e7b34",
    }
    for layer, style in styles.items():
        lines.append(f"    classDef {layer} {style}")
    for n in nodes:
        lines.append(f'    {_node_id(n)}["{n}"]:::{_layer(n)}')
    for e in edges:
        label = e.job if e.rows_out is None else f"{e.job} · {e.rows_out:,} rows"
        arrow = "-->" if e.observed else "-.->"
        lines.append(f'    {_node_id(e.src)} {arrow}|"{label}"| {_node_id(e.dst)}')
    return "\n".join(lines)


def render_dot(edges: list[GraphEdge]) -> str:
    nodes = sorted({e.src for e in edges} | {e.dst for e in edges})
    lines = ["digraph lineage {", "  rankdir=LR;", '  node [shape=box, fontname="Helvetica"];']
    for n in nodes:
        lines.append(f'  {_node_id(n)} [label="{n}"];')
    for e in edges:
        label = e.job if e.rows_out is None else f"{e.job}\\n{e.rows_out:,} rows"
        style = "solid" if e.observed else "dashed"
        lines.append(f'  {_node_id(e.src)} -> {_node_id(e.dst)} [label="{label}", style={style}];')
    lines.append("}")
    return "\n".join(lines)


def write_lineage_docs(conn, declared_path: Path, out_dir: Path) -> tuple[Path, Path]:
    edges = merge_edges(observed_edges(conn), declared_edges(declared_path))
    out_dir.mkdir(parents=True, exist_ok=True)
    md = out_dir / "lineage.md"
    md.write_text(
        "# Lineage\n\n"
        "Generated by `lhgov lineage render` from `governance.lineage_edge`. Solid arrows are edges lhgov "
        "recorded when it ran; dashed arrows are declared in `lineage_declared.yml` (jobs that run in "
        "marketdata-lakehouse, outside lhgov). Row counts are from the latest run of each job.\n\n"
        f"```mermaid\n{render_mermaid(edges)}\n```\n",
        encoding="utf-8",
    )
    dot = out_dir / "lineage.dot"
    dot.write_text(render_dot(edges) + "\n", encoding="utf-8")
    return md, dot
