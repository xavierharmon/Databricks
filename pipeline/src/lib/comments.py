"""Column comments that survive a gold publish. (Update 18)

The problem, shown in the workspace on 2026-12-08: gold.publish() rewrites each gold table with overwrite + overwriteSchema, which Delta records as
CREATE OR REPLACE TABLE AS SELECT. A replace takes its column definitions from the INCOMING data, and the staging tables carry no column comments, so every
publish wiped them. They came back only when the `governance` task ran afterwards (DESCRIBE HISTORY of gold.tix_dim_event: a replace at version 61, the next
comment commit at version 62, 3.5 minutes later; the experiment in docs/DELTA_AND_LINEAGE_LAB.md step 2 reproduced it: comments survive only when the
incoming DataFrame carries them).

The fix: put the comments on the DataFrame that is being published (a column comment is the key "comment" in that column's metadata), so the replace
carries them. The comments come from the contract, exactly as `governance` writes them, and placeholders that only repeat the column name are skipped
for the same reason. After the write the published table is READ BACK; anything that did not arrive is written with COMMENT ON COLUMN and reported, so the
fix can never leave things worse than before, and the log says which route worked.
Nothing here imports pyspark: it only calls methods on the DataFrame and session it is given, so Tier A tests can use plain fakes.
"""


def sql_str(text: str) -> str:
    """A Spark SQL string literal. Backslash escapes, NOT a doubled quote: in Spark SQL 'It''s' is two adjacent literals and silently becomes 'Its'."""
    return "'" + str(text).replace("\\", "\\\\").replace("'", "\\'").replace("\r", " ").replace("\n", " ") + "'"


def clean(text) -> str:
    """The comment text exactly as `governance` stores it: line breaks become spaces (a comment is one line)."""
    return str(text).replace("\r", " ").replace("\n", " ")


def is_placeholder(column: str, description: str) -> bool:
    """True when a description just restates the column name, so writing it as a comment would add nothing."""
    d = " ".join(str(description or "").lower().replace("_", " ").replace(".", " ").split())
    return d == "" or d == " ".join(column.lower().replace("_", " ").split())


def contract_column_comments(obj):
    """[(column, description)] for the columns of a contract object that deserve a comment, in contract order; and how many were skipped as placeholders."""
    keep, skipped = [], 0
    for p in obj.get("properties", []):
        if is_placeholder(p["name"], p.get("description")):
            skipped += 1
        else:
            keep.append((p["name"], p["description"]))
    return keep, skipped


def carry_comments(df, comments):
    """The DataFrame with each comment attached to its column's metadata. Columns the frame does not have are ignored (the schema checks report those)."""
    have = set(df.columns)
    for column, text in comments:
        if column in have:
            df = df.withMetadata(column, {"comment": clean(text)})     # PySpark 3.3+; on an older engine the read-back below repairs the comments instead
    return df


def comment_of(df, column):
    """The comment Delta holds for a column of this DataFrame ('' if none)."""
    try:
        return (df.schema[column].metadata or {}).get("comment", "") or ""
    except Exception:  # noqa: BLE001: a missing column simply has no comment
        return ""


def missing_comments(df, comments):
    """[(column, description)] whose stored comment is not the expected one."""
    have = set(df.columns)
    return [(c, t) for c, t in comments if c in have and comment_of(df, c) != clean(t)]


def publish_with_comments(spark, stage_table, physical, columns, log=print):
    """Copy a staged table into its published name, carrying the contract's column comments through the replace.

    `columns` = [(column, description)] from contract_column_comments(). Returns {"expected", "carried", "repaired", "failed"}.
    The write is exactly the one gold.publish() always did (overwrite + overwriteSchema, saveAsTable); only the DataFrame's column metadata differs.
    """
    df = carry_comments(spark.table(stage_table), columns)
    df.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(physical)
    out = {"expected": len(columns), "carried": 0, "repaired": 0, "failed": 0}
    missing = missing_comments(spark.table(physical), columns)
    out["carried"] = len(columns) - len(missing)
    for column, text in missing:                                   # the carry did not work for these: write them the way `governance` does
        try:
            spark.sql(f"COMMENT ON COLUMN {physical}.{column} IS {sql_str(text)}")
            out["repaired"] += 1
        except Exception as e:  # noqa: BLE001: never fail a publish over a description; report it
            out["failed"] += 1
            log(f"    could not write the comment of {physical}.{column}: {' '.join(str(e).split())[:120]}")
    return out


def describe(r) -> str:
    """The one-line summary the publish logs, so the Job output says WHICH route worked."""
    if not r["expected"]:
        return "column comments: none expected (no described columns in the contract)"
    if not r["repaired"] and not r["failed"]:
        return f"column comments carried through the replace {r['carried']}/{r['expected']}"
    bits = [f"carried {r['carried']}/{r['expected']}"]
    if r["repaired"]:
        bits.append(f"REPAIRED {r['repaired']} with COMMENT ON COLUMN (the carry did not work for them)")
    if r["failed"]:
        bits.append(f"FAILED {r['failed']}")
    return "column comments " + ", ".join(bits)
