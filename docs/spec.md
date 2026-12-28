# CutoverCert: project spec

## Problem

A data engineering team replaces table A with table B: new stack, new column names, some new logic.
The modeling and strategy teams that read A ask one question: **is my model safe after the switch?**

The usual answer is "B matches A at 99%". That can hide a serious problem:

- The 1% can sit entirely in one segment.
- An approved logic change and a bug both appear as "mismatch".
- A match rate says nothing about whether any model decision changes.

## Product

CutoverCert compares A and B against a contract agreed with the consumer, and issues a one-page
certificate with evidence. It has four verdicts:

- **READY FOR SIGN-OFF:** every check passed.
- **NEEDS ACCEPTANCE:** no defects, but B corrects errors in A that the consumer has not accepted yet.
- **KEEP RUNNING:** parallel runs only. No defects, but not enough days yet.
- **BLOCK:** at least one check failed. A defect always outranks the other two.

It never says "certified" on its own. A person signs.

## How a value is classified

For each contracted column, B is first converted back to A's terms (names, codes, units).

| Class | Meaning |
|---|---|
| Equivalent | B equals A, within tolerance |
| Expected | B differs from A, and equals what the approved change says it should be |
| Corrected | A was wrong in a way the contract describes, and B holds the correct value |
| Unexplained | Anything else, including an approved change or correction that was not applied |

Approved changes and corrections are formulas, not waivers. The new value has to match.

## When the old table is wrong

B often fixes old bugs, and that still moves model decisions, so the consumer has to agree.

- **Wrong values** (`legacy_fix`): which rows are wrong, the correct value, and who accepted it.
- **Repeated keys** (`legacy_duplicates`): the rule for which row is real. Rows that tie on the rule but
  differ are reported as unresolved and block.
- **A fix nobody declared** shows up as unexplained. The team investigates, then adds it to the contract.

Keys that were duplicated in A form their own segment, because that is where a wrong choice hides.

## Checks

1. Both tables hold the same single snapshot.
2. Every column in A and B is mapped, or explicitly listed as retired or added.
3. Keys: no nulls, no duplicates, none missing, none extra.
4. Unexplained rate per column, overall.
5. Unexplained rate per column **within each segment**.
6. Corrections to the old table are accepted by the consumer.
7. Downstream decisions: score the consumer's model on A, on A corrected, on that with approved
   changes applied, and on B. Each step has one cause, so defects are separated from agreed changes.

8. On Databricks: every table that reads A, according to Unity Catalog lineage, is listed in the contract.
9. On Databricks: every listed table shows up in lineage. If one does not, lineage cannot be trusted yet.

Every check is a fixed rule with a limit from the contract. No AI makes a pass/fail decision.

## Parallel runs

With a `parallel_run` section in the contract, both tables hold one snapshot per calendar day. Each day is
certified on its own, with the checks above. Then the days are judged together:

1. **Clean days in a row.** Counted back from the latest day. A missing day breaks the run.
2. **A month end among them**, if the contract asks for one.
3. **On time.** The last row of each of the latest days was loaded by the deadline.
4. **No drift.** No difference, overall or in any segment, is growing fast enough to pass its limit soon.
5. **Every row has a snapshot date**, because a row without one belongs to no day.

Nobody chooses the days, so nobody can pick a good week. They run up to the old table's latest day, and
reach back as far as the contract needs. `--start` can only add earlier days.

- A defect on an earlier day can be fixed by reloading that day. The next certificate reads it again.
- A reload replaces the load time, so a reloaded day counts as late. Only the latest `clean_days` days are
  held to the deadline, so a repaired month end can still count.
- If the newest day is missing but its deadline has not passed, it is left out, not failed.

**How drift is judged.** A straight line is fitted to each rate over the latest `clean_days` days. It blocks
when the rise is 99.9% certain and the line reaches the limit within the horizon. The uncertainty is never
taken to be smaller than the row counts alone would cause.

Simulated on five days, with limits of 1% overall and 2% per segment:

| Case | Blocked for drift |
|---|---|
| Steady defect, ordinary chance variation (10 rates tested together) | Under 1% |
| Steady defect that also swings by about 30% from day to day | Up to 8% |
| Rate growing 0.1 points a day, 50,000 rows | Over 99% |
| Rate growing 0.1 points a day, 10,000 rows | 90% |
| Rate growing 0.1 points a day, 2,500 rows | 21% |

So slow drift in a small segment needs more than five days to show.

## Suggested mappings

A model proposes, the data tests, a person decides.

- The model picks a partner for each old column and one of four kinds: same value, renamed codes, changed
  unit, or "needs a rule". It cannot write SQL. The tool builds the expression itself.
- Names or codes that are not in the tables are thrown out, and the draft lists them.
- Every pair is tested on keys that appear once in both tables. A line is marked `CHECK` when any row
  disagrees, when another column fits as well or better, or when the column has only one value.
- If a unit change only works the other way round, the tool reverses it and says so.
- Each approval is tied to the exact mapping. The certifier refuses the contract if a line is unapproved or
  was edited after approval.

What it does not do:

- It does not decide what may change. A person still adds approved changes, fixes and limits.
- The reviewer's name is typed in, not verified. Keep contracts in git and review them like code.
- Removing the whole `mapping_review` section turns the draft into an ordinary hand-written contract. Git
  review has to catch that.
- It pairs one old column with one new column. Splits and merges need a hand-written expression.

## Sign-off

The app records decisions in a `signoffs` table next to the certificates. A cutover is approved when the
decisions that stand, the latest from each role, are both approvals by different people. Each decision
stores the fingerprint of the evidence that was signed.

Before an approval the app checks that:

- the person is listed for that role in the `approvers` table;
- the certificate is the newest one for the table, and is not a BLOCK;
- the evidence files still match the fingerprint taken when the certificate was issued;
- neither table has changed since the certified version, apart from file maintenance such as `OPTIMIZE`.

What it does not do:

- It does not perform or prevent the cutover itself. Someone still has to act on the decision.
- `signoffs` is append-only, which stops edits and deletes by accident. Its owner could still remove that
  setting, so it is an audit trail, not a tamper-proof one.
- The app cannot tell whether an approver should be on the list. Guard changes to `approvers`.

## Demo

A fictional streaming service rebuilds `customer_activity`. A churn model reads it and picks who
receives a retention offer. All data is synthetic. Defects are planted, so the right answer is known.

The scenarios are listed in the [README](../README.md#demo-scenarios), with the
[parallel runs](../README.md#certify-several-days-not-just-one). The
[benchmark](benchmark.md) runs 150 random variations.

## Limits of what a certificate proves

- Matching A does not prove A was right. That needs a source of record.
- It covers the columns, segments and model in the contract, for the days on the certificate.
- Parallel runs expect a snapshot every calendar day. Tables without weekend loads are not supported.
- Load times come from a column that the new pipeline fills in itself.
- Drift means a growing gap between the tables. If both change together, that is not reported.
- A table that gains a new day after certification counts as changed, so sign before the next load or
  certify again.
- Decisions are compared only for keys present in both tables.
- Lineage arrives late, often by a minute or more, and covers tables one step downstream. It does not show
  file extracts, tools outside Databricks, or a reader that has not run recently.
- Lineage comes from the lineage REST API. The `system.access` lineage tables hold more history, but were
  not usable in the workspace this was built in.

## Related work

[lakefreight](https://github.com/sidbhaumik/lakefreight) proves a *copied* table is identical.
CutoverCert covers a table that was *changed on purpose*.

## Milestones

1. **Done:** local Spark, one table pair, three defects, HTML and JSON certificate.
2. **Done:** old bugs fixed in B, duplicate keys, and a benchmark with detection and false-alarm rates.
3. **Done:** Unity Catalog tables, a bundle, and lineage to find affected consumers.
4. **Done:** Databricks App with sign-off history.
5. **Done:** AI-suggested column mappings, approved by a person.
6. **Done, local only:** parallel runs over several days. Not yet run on Databricks.

Out of scope for now: real-time alerts, other platforms, a data catalog, login and roles.
