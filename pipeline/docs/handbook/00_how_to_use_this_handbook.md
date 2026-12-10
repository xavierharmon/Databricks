# Chapter 0. How to use this handbook

This handbook explains the `tix-platform` pipeline: what each script does, how it works, and why it sits where it does. It replaces the older
Script Runner Lab Handbook (removed in Update 19). It is written to be learned from and then taught to other data engineers and analytics engineers.

## Status tags: how much to trust a sentence

Every claim carries one tag. A claim with no tag is a definition or an opinion, and the text says so.

| Tag | Meaning |
|---|---|
| `[code]` | Read from a file in the repo. The file or function is named so you can open it and check. |
| `[sandbox]` | Run on Linux with local Spark 3.5.1 and Java 21. Proves the code does this, not that Databricks does. |
| `[workspace]` | Shown by output you pasted from your Databricks workspace. This is the only tag that proves Databricks behaviour. |
| `[docs]` | From Databricks documentation, with its URL. |
| `[reasoned]` | My inference. Treat it as a hypothesis until it carries one of the tags above. |
| "designed, not proven" | Written, tested in the sandbox at most, never run in your workspace. |

## Two reading tracks

| Track | Read this if you build and run the platform | Core chapters |
|---|---|---|
| **DE** (data engineering) | runner, plan, stages, write-audit-publish, Delta behaviour, the Job, the tests | 1, the task chapters, 4, 5 |
| **AE** (analytics engineering) | contracts, gold transform SQL, metric views, semantic contracts, tags, certification, Pages | 1, 3, the `tag`, `governance`, `certify` chapters |

Chapter 1 is for both. Each later chapter names its track at the top.

## The shape of every task chapter

1. What it is for, and what breaks without it.
2. The exact Job parameters, line by line.
3. The code path: file, function, what each does and why, with real lines.
4. How it fails and what the failure looks like.
5. The tests that guard it, and one deliberate break that makes each fail.
6. A "break it on purpose" lab.
7. A "why here" section: why the task sits at this point in the Job.
8. A "teach it in 10 minutes" box: the one-sentence point, three talking points, one whiteboard diagram, one live demo.
9. A self-check of five questions.

## How we learn: predict, then check

At the top of each section you will see **Predict first**. Answer in your head (or write it down) before reading on. Being wrong and seeing why is the fastest way to learn
a system, and it is also how you will teach it: ask your audience the same question.

## What is and is not verified (as of Update 19)

Verified in your workspace `[workspace]` from output you pasted: the Job tasks `lakehouse_tests`, `pipeline`, `tag`, `governance`, `verify`; metric views and `MEASURE()`;
certification and its gate; row filters and masks; Domains and Pages; Genie One citing a published Page; the Delta probes. Not yet run: the incremental-load experiment
(`deploy/incremental_*.job.yml`) and the Update 18 comment fix (Phase 10 of `docs/WORKSPACE_TEST_PLAN.md`; its results have not been pasted). The full register will be
an appendix.
