<img src="docs/banner.svg" width="100%" alt="SafeToSwitch: prove that a rebuilt table is safe for the models that depend on it, before you switch. In the demo, 99.32% of rows match, which passes a 99% test. But 13.42% are wrong in one region, so SafeToSwitch blocks the switch.">

[![tests](https://github.com/sidbhaumik/safetoswitch/actions/workflows/tests.yml/badge.svg?branch=main)](https://github.com/sidbhaumik/safetoswitch/actions/workflows/tests.yml)

When a data team rebuilds a table, the usual sign-off is "it matches at 99%". The banner shows how that
goes wrong. One region's feed is converted from minutes to hours twice, yet every column still matches at
99% or better. SafeToSwitch **finds where the errors sit, shows which decisions they change, and blocks the
switch**.

> All data is synthetic, from a fictional streaming service. This project was first called CutoverCert.

## Watch a first run

From this page to a first verdict, then the sign-off, in 2 minutes 25 seconds:

[<img src="docs/demo-video.jpg" width="760" alt="Play the demo video. It shows the demo's certificate for a table that passes a simple 99% match test, with the verdict BLOCK.">](docs/demo.mp4)

## What you get

One page that says whether it is safe to switch, and why. This one is from the demo. Every day passes, both
the simple 99% test and SafeToSwitch's own daily checks. But the errors grow each day, and would pass the
agreed limit about three days later:

<img src="docs/certificate.png" width="760" alt="A certificate with the verdict BLOCK. All five days are clean and pass a simple 99% test, but unexplained differences in last_active_date grow from 0.11% to 0.59%. A chart continues the trend to the 1% limit in about 3 days.">

The rest of the page lists the approved changes, the accepted corrections and what the certificate does not prove.

## Does it work?

150 random synthetic migrations, compared with two versions of the 99% test
([full results and caveats](docs/benchmark.md)):

| Blocked | Simple 99% test | 99% test that allows for intended changes | SafeToSwitch |
|---|---|---|---|
| 50 healthy migrations | 30 | 0 | **0** |
| 76 defects over the contract's limits | 59 | 35 | **76** |

The other 24 runs had defects smaller than the limits, or that hit nobody. This shows that the engine
enforces its contract. It does not predict detection rates on real data.

## Try it

You need Python 3.11 or 3.12 and [uv](https://docs.astral.sh/uv/). Spark and Java install inside
the project folder. No Databricks account is needed.

```bash
uv venv --python 3.12 .venv
uv pip install --python .venv/bin/python -e ".[local,dev,app]"
.venv/bin/safetoswitch demo
```

Then open `out/regional_feed/certificate.html`. To repeat the benchmark (about two minutes):

```bash
.venv/bin/safetoswitch benchmark
```

## What it does

1. Reads a [contract](src/safetoswitch/demo/contract.yaml) agreed with the consumer: critical
   columns, mappings, tolerances and approved logic changes.
2. Converts B back into A's names, codes and units, and compares every row.
3. Sorts each difference into **equivalent**, **expected** (it equals what the approved change says
   it should be), **corrected** (it fixes a known bug in the old table) or **unexplained**.
4. Checks unexplained differences overall and within every segment.
5. Runs the consumer's model on both tables, and separates decisions moved by approved changes from
   decisions moved by defects.
6. Writes a one-page certificate, **READY FOR SIGN-OFF**, **NEEDS ACCEPTANCE** or **BLOCK**, plus a
   JSON record.

Every pass or fail is a fixed rule from the contract. A person still signs.

## Demo scenarios

| Scenario | Simple 99% test | SafeToSwitch |
|---|---|---|
| `clean`: renames, new codes and units, one approved change, two accepted corrections | Pass | Ready for sign-off |
| `unaccepted_fix`: the same tables, corrections not accepted yet | Pass | Needs acceptance |
| `undeclared_fix`: the new table fixes an old bug nobody wrote down | **Pass** | **Block** |
| `regional_feed`: hours converted twice for one region's feed | **Pass** | **Block** |
| `stale_duplicates`: old duplicates removed, but the outdated copy kept | **Pass** | **Block** |
| `duplicate_keys`: a join repeats some customers | **Pass** | **Block** |
| `null_to_zero`: missing survey scores become 0 | Fail | Block |
| `timezone_shift`: last-active date taken in UTC | Fail | Block |

## Certify several days, not just one

Some problems never show on the day you happen to check. Before a switch, teams run both tables side by
side for a while. Add this to the contract, and `certify` judges the days together:

```yaml
parallel_run:
  clean_days: 5             # this many clean days in a row, up to the latest
  include_month_end: true   # and a month end among them
  drift_horizon_days: 30    # block if a growing difference would pass its limit within 30 days
  arrival: {column: load_ts, deadline: "06:00", timezone: UTC}   # the day after the snapshot
```

In every one of these demo runs, the latest day would pass on its own:

| Parallel run | Verdict |
|---|---|
| `run_clean`: five clean days, month end included, all on time | Ready for sign-off |
| `run_too_short`: clean, but only three days so far | Keep running |
| `run_month_end`: plan changes applied a day early, on the last day of the month only | **Block** |
| `run_late`: the data is right, but one load missed the deadline | **Block** |
| `run_drift`: a date error reaches more customers each day, still under every limit | **Block** |

```bash
.venv/bin/safetoswitch demo runs
```

**Keep running** means no defects so far, but not enough days. It gives the earliest day that could
complete the run, and it cannot be signed.

## Run it on Databricks

You need the [Databricks CLI](https://docs.databricks.com/dev-tools/cli/), a workspace with Unity
Catalog and serverless compute, and a catalog where you can create a schema.

```bash
databricks bundle deploy --profile <your-profile>
```

```bash
databricks bundle run cutover_demo --profile <your-profile>
```

The [bundle](databricks.yml) creates one schema (`workspace.cutovercert_dev` by default, from the project's first name), a volume,
one unscheduled job and the sign-off app. The job writes synthetic Delta tables, certifies nine cutovers and
five parallel runs, and fails if any
verdict differs from what was planted. Results go to the `certificates` table, and the pages to the
`files` volume. `databricks bundle destroy` deletes the schema and everything in it.

On Databricks, each certificate also:

- **Finds who reads the old table**, from Unity Catalog lineage, and which contracted columns they read.
  A table that is not in the contract blocks the cutover.
- **Pins both tables to a Delta version**, so the evidence can be reproduced.

To certify your own tables, run the `certify` command as a wheel task. `--gate` makes the task fail
unless the verdict is ready, so a cutover step that depends on it cannot run.

## Let AI draft the column mappings

Matching old columns to new ones is slow by hand. A model can draft it, the data tests the draft, and a
person approves each line. The certifier refuses the contract until every line is approved.

1. On Databricks, `safetoswitch suggest --old ... --new ... --out draft.yaml` writes the draft. The demo job
   does this too, and saves it in the volume under `drafts/`.
2. Lines marked `CHECK` need a closer look. In the demo it marks three: the changed activity rule, the
   wrong ticket counts and the load time.
3. Approve line by line:

```bash
.venv/bin/safetoswitch review draft.yaml --reviewer "Your Name"
```

Editing a line afterwards cancels its approval. The draft has the strictest limits and no approved
changes, because what is allowed to change is a decision for people.

On three made-up table pairs, run three times each, both models tried found every real partner. Matching
by similar names found half. [Results and limits](docs/mapping.md).

The model runs inside Databricks. It sees column names, types, null rates, the lowest and highest numbers and
dates, and short lists of codes. Use `--names-only` to leave out the ranges and codes.

## Sign it off

A certificate is evidence. A person still decides. The [sign-off app](app/) shows each cutover, its
evidence, and who approved or rejected it.

- The table owner and the consumer both sign, and they must be different people.
- A blocked certificate, or an unfinished parallel run, cannot be signed. The consumer has to accept each correction to the old table.
- Approval is refused if either table, or the evidence files, changed after certification.
- Decisions are only ever added. Changing your mind adds a new entry and keeps the old one.

Try it locally with made-up people:

```bash
.venv/bin/safetoswitch demo
```

```bash
SAFETOSWITCH_DEMO=out .venv/bin/uvicorn app:app --app-dir app --port 8791
```

On Databricks, `bundle deploy` creates the app. Run the demo job once, then start the app:

```bash
databricks bundle run signoff --profile <your-profile>
```

A running app uses compute until you stop it with `databricks apps stop <app-name>`. Edit the
`approvers` table to choose who can sign. It starts with you in both roles, so approving a cutover needs
a second person there. The app has its own identity, which can read the schema and add sign-offs.

## Status

All five planned milestones are done, and parallel runs were added after them. The [spec](docs/spec.md) covers the design and its limits.

## Tests

```bash
.venv/bin/pytest
```

The same tests run on GitHub for every push and pull request, on Python 3.11 and 3.12.

## License

[MIT](LICENSE)
