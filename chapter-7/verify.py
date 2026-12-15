"""Recheck the printed SQL after setup.sh in a fresh ClickHouse client session."""
from pathlib import Path
import re
import subprocess

ROOT = Path(__file__).resolve().parent


def blocks():
    found = {}
    for filename in ("steps.sql", "profile.sql"):
        text = (ROOT / "sql" / filename).read_text(encoding="utf-8")
        for name, body in re.findall(
            r"^-- 7\.(\d+[abc]?)  [^\n]*\n(.*?)(?=^-- 7\.|\Z)", text, re.M | re.S
        ):
            found[name] = body.strip()
    return found


def require(test, message):
    if not test:
        raise SystemExit(f"Check failed: {message}")


def main():
    sql = blocks()
    sequence = ["15", "16", "17", "18", "19", "20", "21", "22", "23", "24",
                "25a", "25b", "25c", "18", "22", "23"]
    sql["order"] = """
        SELECT log_comment FROM system.query_log
        WHERE type = 'QueryFinish' AND is_initial_query = 1
          AND query_start_time_microseconds >= (SELECT since FROM lab_start)
          AND log_comment IN ('ch7-mt', 'ch7-small', 'ch7-compact')
        ORDER BY query_start_time_microseconds, query_id;"""
    sequence.append("order")
    script = "\n".join(
        f"SELECT '__{i}_{name}__' FORMAT TSV;\n{sql[name]}"
        for i, name in enumerate(sequence)
    )
    run = subprocess.run(
        ["docker", "compose", "exec", "-T", "coordinator", "clickhouse-client",
         "--multiquery", "--database", "chapter7"],
        input=script + "\n", cwd=ROOT, text=True, stdout=subprocess.PIPE, check=True,
    )
    parts = {}
    for key, values in re.findall(r"^__\d+_(\w+)__\n(.*?)(?=^__|\Z)", run.stdout, re.M | re.S):
        parts.setdefault(key, []).append([line.split("\t") for line in values.strip().splitlines()])

    def rows(name, index=-1):
        require(name in parts, f"missing output for 7.{name}")
        return parts[name][index]

    require(rows("15")[0] == ["0", "45", "45"], "report preview")
    for name in ("16", "25a"):
        require(rows(name) == [["1"]], f"7.{name} report differs")
    require("PrimaryKey" in str(rows("19")), "missing MergeTree primary index")
    for name in ("20", "21"):
        require("ReadFromObjectStorage" in str(rows(name)), f"7.{name} object reader")
    require(sorted(rows("24")) == [["compact", "2", "25000", "25000", "50000"],
                                   ["small", "25", "2000", "2000", "50000"]], "file layout")
    expected = {"ch7-mt": (57344, 0, 0), "ch7-small": (50000, 10, 25),
                "ch7-compact": (50000, 10, 2)}
    for i, size in enumerate((2, 3)):
        groups = set(list(expected)[:size])
        a, b, c = rows("18", i), rows("22", i), rows("23", i)
        require(len(a) == size and {row[0] for row in a} == groups, "7.18 timing groups")
        require(len(b) == len(c) == size * 5, "7.22 and 7.23 request counts")
        for tag, count, ms, low, high in a:
            require(count == "5" and low == high == str(expected[tag][0]), f"7.18 rows for {tag}")
        for tag, qid, ms, read, skipped, candidates, opened, gets, s3_bytes, requested, hits in b:
            require((int(read), int(skipped), int(opened)) == expected[tag],
                    f"7.22 rows or objects for {tag} {qid}")
            require(candidates == opened, f"candidate files for {qid}")
            require(requested == "0", f"7.15 session setting for {qid}. Check query settings logging.")
            if tag != "ch7-mt":
                require(int(hits) > 0, f"No metadata cache hits for {qid}. "
                        "Check the setup setting and warm-up before comparing with the book.")
        keys = {tuple(row[:3]) for row in b}
        require(len(keys) == len(b) and keys == {tuple(row[:3]) for row in c}, "request IDs")
        require(all(row[-1] == "50000" for row in c), "reader output")
    mt, small = "ch7-mt", "ch7-small"
    expected_order = [mt, small, small, mt, mt, small, small, mt, mt, small] + ["ch7-compact"] * 5
    require([row[0] for row in rows("order")] == expected_order, "7.17 and 7.25b order")
    summary = rows("25c")
    require([row[0] for row in summary] == [mt, small, "ch7-compact"], "7.25c layout order")
    for tag, runs, median, read, opened, size in summary:
        require([tag, runs, median, read, read] in rows("18"), f"7.25c totals for {tag}")
        requests = [row for row in rows("22") if row[0] == tag]
        for column, reported in ((6, opened), (8, size)):
            values = {row[column] for row in requests}
            expected_value = values.pop() if len(values) == 1 else r"\N"
            require(reported == expected_value, f"7.25c object counts or bytes for {tag}")
    print("7.22: requested_cache = 0. Observed (metadata_hits, gets) per request:")
    for tag in ("ch7-small", "ch7-compact"):
        print(tag, sorted({(int(r[10]), int(r[7])) for r in rows("22") if r[0] == tag}))
    print("Both reports match. All 15 timed requests agree with the file and row checks.")
    print("run\truns\tmedian_ms\tread_rows\topened\ts3_bytes")
    for record in summary:
        print("\t".join(record))
    print("Iceberg files opened per day: small 25, compact 2. Reader output: 50000 rows.")


if __name__ == "__main__":
    main()
