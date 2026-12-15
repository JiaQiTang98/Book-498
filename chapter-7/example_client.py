"""ClickHouse client helpers for the chapter’s small profiling examples."""

import csv
import io
from pathlib import Path
import subprocess


ROOT = Path(__file__).resolve().parent
SERVICES = ("coordinator", "shard1", "shard2")
def compose(*args, **options):
    return subprocess.run(
        ["docker", "compose", *args], cwd=ROOT, check=True, text=True, **options
    )


def client(node, statement, params=None, query_id=None, settings=()):
    args = ["exec", "-T", node, "clickhouse-client", *settings]
    if query_id is not None:
        args.append(f"--query_id={query_id}")
    args.extend(f"--param_{name}={value}" for name, value in (params or {}).items())
    return [*args, "--query", statement]


def query(statement, params=None, *, node="coordinator", query_id=None, settings=(), stdin=None):
    return compose(
        *client(node, statement, params, query_id, settings),
        stdin=stdin, stdout=subprocess.PIPE, timeout=120,
    ).stdout


def tsv(text):
    return list(csv.DictReader(io.StringIO(text), delimiter="\t"))


def save(directory, filename, value):
    (directory / filename).write_text(value, encoding="utf-8")


def flush(*nodes):
    for node in nodes:
        query("SYSTEM FLUSH LOGS", node=node)
