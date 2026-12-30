# Security policy

## Reporting a vulnerability

Please do not open a public issue for a security problem. Report it privately through GitHub instead: on the repository's **Security** tab, choose **Report a vulnerability**.

Include what you found, how to reproduce it, and the version or commit of SafeToSwitch you used. You should get a reply within a week. If the report is confirmed, a fix is released and the advisory is published with credit to you, unless you prefer otherwise.

## Supported versions

Only the latest release and the latest commit on `main` get security fixes.

## What counts

People rely on a certificate, and on who signed it, to decide whether a table can be replaced. These are in scope:

- Table data, column names or a model's reply that produce **READY FOR SIGN-OFF** when a check in the contract should have failed
- Signing in the app without being listed for that role, as someone else, or for both roles when two people are required
- Approving a certificate that is blocked, unfinished or replaced by a newer one, or whose tables or evidence files changed after it was issued
- Changing or removing a recorded decision through the app
- Table data or contract text that runs script in the certificate page or the sign-off app
- Text in a table's column names or codes that makes the AI mapping draft run SQL, or skip a person's approval
- `suggest --names-only` sending ranges or codes to the model, or any run sending values beyond those the README lists
- The demo's user switcher working on a Databricks deployment

## What does not count

- **SQL in a contract.** Mappings, approved changes and fixes are SQL expressions that run with your permissions. Review contracts like code, and do not run one you do not trust.
- **Limits the design already states.** [docs/spec.md](docs/spec.md) lists them. For example, the owner of the `signoffs` table can remove its append-only setting, and the name typed into `safetoswitch review` is not verified.
- **A wrong or incomplete contract.** A certificate covers only the columns, segments and model in it.

A defect that SafeToSwitch misses with no security impact is still worth reporting, as a normal issue. Problems in Spark, Databricks, FastAPI or other dependencies should go to their maintainers.
