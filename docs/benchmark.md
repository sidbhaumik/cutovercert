# Benchmark

150 random migrations of 20,000 customers each: 50 healthy, the rest with one planted defect.
Every run also contains the intended differences: renames, new units, an approved logic change and two
accepted corrections to the old table. How common those are, and how many customers each defect hits, is random.

Three tests are compared:

- **Simple 99%:** row counts agree within 1%, and every column matches the old table at 99% or better.
- **Adjusted 99%:** the same, but differences the contract explains are allowed. This is a careful manual check.
- **SafeToSwitch:** adds exact keys, limits within every segment, and the effect on model decisions.

| Blocked | Simple 99% | Adjusted 99% | SafeToSwitch | 95% interval for SafeToSwitch |
|---|---|---|---|---|
| Healthy migrations (should be none) | 30 of 50 | 0 of 50 | 0 of 50 | 0% to 7% |
| Defects over the contract's row limits (should be all) | 59 of 76 | 35 of 76 | 76 of 76 | 95% to 100% |
| Smaller defects, within the row limits | 17 of 21 | 0 of 21 | 11 of 21 | 32% to 72% |

SafeToSwitch reported the difference on the right columns or keys in 97 of 97 defective runs.

The simple test's catches are partly luck: it also blocks many healthy migrations, because it cannot tell an
intended change from a bug. Smaller defects can still be blocked when they move too many decisions. The ones that
are not blocked are inside what the contract allows, and the certificate lists them as unexplained.

## By defect

| Over the row limits | Simple 99% | Adjusted 99% | SafeToSwitch |
|---|---|---|---|
| `regional_feed` | 11 of 14 | 7 of 14 | 14 of 14 |
| `null_to_zero` | 10 of 10 | 9 of 10 | 10 of 10 |
| `timezone_shift` | 16 of 16 | 16 of 16 | 16 of 16 |
| `stale_duplicates` | 10 of 16 | 0 of 16 | 16 of 16 |
| `duplicate_keys` | 12 of 20 | 3 of 20 | 20 of 20 |

## Reading this fairly

- The data and the defects are synthetic, and the same author wrote the generator and the engine. This shows the
  engine does what the contract says. It does not predict detection rates on real migrations.
- Whether a defect is over the limits is measured directly from the generated data, not by the engine.
- The simple test's false alarms depend on how common intended changes are. Here each affects between 0.2% and 5% of customers
  (duplicates: 0.2% to 1%).
- Every defect here is a type the contract covers. A wrong contract, or a column left out of the model's real
  inputs, would not be caught.
- 3 runs were left out because the defect happened to hit no customers.
