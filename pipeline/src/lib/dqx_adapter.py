"""Translate OUR data-quality rules into DQX checks. Pure Python: no Spark, no DQX import, so it is cheap to test and safe to import anywhere.

Why this exists (Update 22): DQX (a Databricks Labs library) reads ODCS contracts, but only rules written as `engine: dqx`. Ours are written
for our own engine (`fbl-dq-engine`), so DQX skips every one of them. Rather than rewrite 150 rules in the contracts, this adapter reads the rules
our engine already compiles (governance.dq_rules rows) and builds the equivalent DQX check metadata at run time. The contract stays the single
source of truth; DQX is a second opinion on the same rules. Nothing here changes what the pipeline does.

Each rule is `translated` (an equivalent DQX check exists and has been compared with our engine on test data) or `unsupported` (with a reason).
A translated rule carries its own identity in `user_metadata` (rule_id, rule_type, action, layer, table), which DQX copies into every failing row's
error entry. That is how a DQX result is tied back to a rule of ours.

Semantics we copy from src/lib/dq_engine.py (a row VIOLATES the rule when ...):
  not_null        any listed column is NULL, or blank after trimming
  no_nulls        any column (`*` = every non-underscore column, minus the names in `expression`) is NULL
  allowed_values  the value is NOT NULL and not in the list        (NULL is not a violation: a not_null rule owns that)
  range           the value is NOT NULL and outside `a AND b`      (same)
  custom          NOT coalesce(<expression>, TRUE)                 (NULL is not a violation)
  referential     the value is NOT NULL and missing from the parent table's column
  unique_strict   the key columns are all NOT NULL and repeat       (EVERY copy violates)
DQX's `sql_expression` wants the VALID condition, so the range, list and custom checks are written as "NULL, or inside the range", and so on.
"""
DQX_VERSION = "0.17.2"                                   # pin: DQX is a Labs project and changes quickly
DQX_REQUIREMENT = f"databricks-labs-dqx=={DQX_VERSION}"

CRITICALITY = {"quarantine": "error", "fail": "error", "warn": "warn"}

TRANSLATED_TYPES = ("not_null", "no_nulls", "allowed_values", "range", "custom", "referential", "unique_strict")

UNSUPPORTED = {
    "unique": "keeps the FIRST copy and rejects later ones; DQX is_unique flags every row of a duplicate group (needs a custom check function)",
    "exact_duplicate": "an ACTION (dedupe), not a check: DQX flags rows, it does not remove them",
    "standardized": "an ACTION (standardize): DQX does not rewrite values",
    "sql_audit": "a whole-table SQL audit run by the gold stage, not a row check",
    "join_check": "needs a join and a free-form violation condition; not translated yet",
}
UNSUPPORTED_ACTIONS = {
    "dedupe": "action dedupe removes rows; DQX only flags them",
    "standardize": "action standardize rewrites values; DQX only flags them",
}


def _q(c):
    return f"`{c}`"


def _cols(rule):
    return [c.strip() for c in (rule.get("columns") or "").split(",") if c.strip()]


def _meta(rule):
    return {"rule_id": rule["rule_id"], "rule_type": rule["rule_type"], "action": rule["action"],
            "layer": rule.get("layer", ""), "table": rule.get("table_name", ""), "origin": "dqx-shadow"}


def _check(rule, function, arguments, name=None):
    return {"name": name or rule["rule_id"], "criticality": CRITICALITY[rule["action"]],
            "check": {"function": function, "arguments": arguments}, "user_metadata": _meta(rule)}


def _sql(rule, valid_expression, columns):
    return _check(rule, "sql_expression", {"expression": valid_expression, "columns": list(columns), "msg": rule.get("description") or rule["rule_id"]})


def translate_rule(rule: dict, df_columns=None) -> dict:
    """-> {"status": "translated" | "unsupported", "checks": [DQX check dicts], "reason": str}.

    `df_columns` is only needed for no_nulls with `*` (the rule means "every column of the frame")."""
    t, action = rule["rule_type"], rule["action"]
    if t in UNSUPPORTED:
        return {"status": "unsupported", "checks": [], "reason": UNSUPPORTED[t]}
    if action in UNSUPPORTED_ACTIONS:
        return {"status": "unsupported", "checks": [], "reason": UNSUPPORTED_ACTIONS[action]}
    if action not in CRITICALITY:
        return {"status": "unsupported", "checks": [], "reason": f"unknown action {action!r}"}
    if t not in TRANSLATED_TYPES:
        return {"status": "unsupported", "checks": [], "reason": f"rule type {t!r} has no translation yet"}
    cols, e = _cols(rule), (rule.get("expression") or "").strip()
    if t == "not_null":
        return {"status": "translated", "reason": "", "checks": [
            _check(rule, "is_not_null_and_not_empty", {"column": c, "trim_strings": True}, name=f"{rule['rule_id']}__{c}") for c in cols]}
    if t == "no_nulls":
        exclude = {x.strip() for x in e.split(",") if x.strip()}
        if cols == ["*"]:
            if df_columns is None:
                return {"status": "unsupported", "checks": [], "reason": "no_nulls on '*' needs the frame's column list"}
            target = [c for c in df_columns if c not in exclude and not c.startswith("_")]
        else:
            target = cols
        return {"status": "translated", "reason": "", "checks": [
            _check(rule, "is_not_null", {"column": c}, name=f"{rule['rule_id']}__{c}") for c in target]}
    if t == "allowed_values":
        c = cols[0]
        return {"status": "translated", "reason": "", "checks": [_sql(rule, f"{_q(c)} IS NULL OR {_q(c)} IN ({e})", [c])]}
    if t == "range":
        c = cols[0]
        return {"status": "translated", "reason": "", "checks": [_sql(rule, f"{_q(c)} IS NULL OR {_q(c)} BETWEEN {e}", [c])]}
    if t == "custom":
        return {"status": "translated", "reason": "", "checks": [_sql(rule, f"coalesce(({e}), TRUE)", cols)]}
    if t == "referential":
        ref_table, ref_col = e.rsplit(".", 1)
        return {"status": "translated", "reason": "", "checks": [
            _check(rule, "foreign_key", {"columns": [cols[0]], "ref_columns": [ref_col], "ref_table": ref_table})]}
    # unique_strict
    return {"status": "translated", "reason": "", "checks": [_check(rule, "is_unique", {"columns": cols, "nulls_distinct": True})]}


def translate_rules(rules: list, df_columns=None):
    """-> (checks, report) where report = one dict per rule: rule_id, rule_type, action, status, reason, n_checks."""
    checks, report = [], []
    for r in rules:
        t = translate_rule(r, df_columns)
        checks += t["checks"]
        report.append({"rule_id": r["rule_id"], "rule_type": r["rule_type"], "action": r["action"], "status": t["status"],
                       "reason": t["reason"], "n_checks": len(t["checks"])})
    return checks, report


def coverage(rules: list) -> dict:
    """How much of a rule set can be translated: counts by status and by rule type, plus the reason per unsupported type."""
    by_type, reasons = {}, {}
    for r in rules:
        t = translate_rule(r, df_columns=["x"])           # columns only matter for no_nulls '*', which still counts as translated here
        by_type.setdefault(r["rule_type"], {"translated": 0, "unsupported": 0})[t["status"]] += 1
        if t["status"] == "unsupported":
            reasons.setdefault(r["rule_type"] if r["rule_type"] in UNSUPPORTED else r["action"], t["reason"])
    n_t = sum(v["translated"] for v in by_type.values())
    return {"total": len(rules), "translated": n_t, "unsupported": len(rules) - n_t, "by_type": by_type, "reasons": reasons}
