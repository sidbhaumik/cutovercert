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
certificate with evidence. It has three verdicts:

- **READY FOR SIGN-OFF:** every check passed.
- **NEEDS ACCEPTANCE:** no defects, but B corrects errors in A that the consumer has not accepted yet.
- **BLOCK:** at least one check failed. A defect always outranks a pending acceptance.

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

The scenarios are listed in the [README](../README.md#demo-scenarios). The
[benchmark](benchmark.md) runs 150 random variations.

## Limits of what a certificate proves

- Matching A does not prove A was right. That needs a source of record.
- It covers the columns, segments and model in the contract, for one snapshot.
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

Out of scope for now: real-time alerts, other platforms, a data catalog, login and roles.
