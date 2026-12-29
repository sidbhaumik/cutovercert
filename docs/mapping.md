# How good are the suggested mappings?

Three made-up table pairs with known answers: streaming customers, shop orders and device sensors. They have
abbreviated names, renamed codes, changed units and look-alike columns. Each model ran three times on each
pair, so every total below counts the same 32 columns three times.

| Method | Right partner | Wrong partner | Wrong ones flagged by the data | Right ones that agree on 99% of rows |
|---|---|---|---|---|
| Similar names, no model | 16 of 32 | 5 | not tested | not tested |
| `gpt-oss-120b` (default) | 96 of 96 | 3 | 3 of 3 | 77 of 78 |
| `gpt-oss-20b` | 96 of 96 | 3 | 3 of 3 | 74 of 78 |

- The wrong partner is the same one each time. Both models pair the old load time with the new load time.
  The names do match in meaning, but the values are unrelated, so the answer key retires the old column.
- The last column leaves out keys and snapshot dates. The five misses are right partners with a conversion that did
  not work. The draft marks these `CHECK`.
- Both models often gave a unit change the wrong way round. The tool found and reversed 27 of these.

## Limits

- Three small, invented cases, written by the author of the tool. Real tables are messier, and results there
  could be worse.
- The unit-change instruction and the reversal check were added after a first trial on these same cases.
- The models can change, and the same question can get a different answer.

Run it again (this calls the models, which Databricks bills per token):

```bash
.venv/bin/safetoswitch evaluate-suggestions --warehouse <id> --profile <your-profile> --models system.ai.gpt-oss-120b,system.ai.gpt-oss-20b
```

Every answer is in [mapping-runs.json](mapping-runs.json).
