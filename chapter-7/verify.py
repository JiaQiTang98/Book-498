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
            r"^-- 7\.(\d+[ab]?)  [^\n]*\n(.*?)(?=^-- 7\.|\Z)", text, re.M | re.S
        ):
            found[name] = body.strip()
    return found


def require(test, message):
    if not test:
        raise SystemExit(f"Check failed: {message}")


def main():
    sql = blocks()
    sql["reverse"] = "\n".join(reversed(sql["17"].split("\n\n")))
    sequence = ["15", "16", "17", "reverse", "17", "reverse", "17",
                "18", "19", "20", "21", "22", "23", "24", "25a"]
    sequence += ["25b"] * 5 + ["18", "22", "23"]
    script = "\n".join(
        f"SELECT '__{i}_{name}__' FORMAT TSV;\n{sql[name]}"
        for i, name in enumerate(sequence)
    )
    run = subprocess.run(
        ["docker", "compose", "exec", "-T", "coordinator", "clickhouse-client",
         "--multiquery", "--database", "chapter7", "--format", "TSV"],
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
        require(len(a) == size and {row[0] for row in a} == groups, "A timing groups")
        require(len(b) == len(c) == size * 5, "B/C request count")
        for tag, count, ms, low, high in a:
            require(count == "5" and low == high == str(expected[tag][0]), f"A rows for {tag}")
        for tag, qid, ms, read, skipped, candidates, opened, gets, s3_bytes in b:
            require((int(read), int(skipped), int(opened)) == expected[tag],
                    f"B rows or objects for {tag} {qid}")
            require(candidates == opened, f"candidate files for {qid}")
        keys = {tuple(row[:3]) for row in b}
        require(len(keys) == len(b) and keys == {tuple(row[:3]) for row in c}, "request IDs")
        require(all(row[-1] == "50000" for row in c), "reader output")
    print("Both reports match. All 15 timed requests agree with the file and row checks.")
    print("run\truns\tmedian_ms\tmin_rows\tmax_rows")
    for record in rows("18"):
        print("\t".join(record))
    print("Iceberg files opened per day: small 25, compact 2. Reader output: 50000 rows.")


if __name__ == "__main__":
    main()
