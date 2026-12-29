"""Command line: certify Unity Catalog tables, or run the demo and the benchmark."""

from __future__ import annotations

import argparse
from datetime import date
from pathlib import Path

from .demo.generate import SCENARIOS
from .demo.parallel import RUNS
from .verdict import READY

DEFAULT_MODEL = "system.ai.gpt-oss-120b"


def run_demo(args: argparse.Namespace) -> int:
    from .catalog import describe
    from .certificate import write
    from .demo.model import RetentionStrategy
    from .demo.parallel import certify_demo_run, correct_run
    from .demo.run import correct, run_scenario
    from .parallel import write_run
    from .spark import get_spark

    groups = {"all": [*SCENARIOS, *RUNS], "days": list(SCENARIOS), "runs": list(RUNS)}
    names = groups.get(args.scenario, [args.scenario])
    spark = get_spark()
    decide = RetentionStrategy()
    right = 0
    for name in names:
        folder = args.out / name
        if name in RUNS:
            cert = certify_demo_run(spark, name, folder, decide, args.rows, args.seed)
            page, ok = write_run(cert, folder), correct_run(name, cert)
        else:
            cert = run_scenario(spark, name, folder, decide, args.rows, args.seed)
            page, ok = write(cert, folder), correct(name, cert)
        right += ok
        print(f"\n{name}: {(SCENARIOS | RUNS)[name]}")
        print(f"  Simple 99% match test: {'pass' if cert.simple_test_passes else 'fail'}")
        print(f"  SafeToSwitch:           {cert.verdict}")
        print(f"  {describe(cert)}")
        for check in cert.failed:
            print(f"    failed: {check.name}: {check.found}. {check.limit}")
        for check in cert.pending:
            print(f"    to accept: {check.found}")
        for check in cert.checks:
            if check.waiting:
                print(f"    needs more days: {check.name}: {check.found}. {check.limit}")
        print(f"  Matches what was planted: {'yes' if ok else 'NO'}")
        print(f"  {page}")
    print(f"\n{right} of {len(names)} scenarios judged correctly")
    return 0 if right == len(names) else 1


def run_bench(args: argparse.Namespace) -> int:
    from .demo.benchmark import run_benchmark, write_report

    runs = run_benchmark(args.healthy, args.per_defect, args.rows, args.jobs)
    page = write_report(runs, args.rows, args.out)
    print(page.read_text())
    print(page)
    return 0


def run_certify(args: argparse.Namespace) -> int:
    from .catalog import certify_tables, describe
    from .spark import get_spark

    cert = certify_tables(
        get_spark(),
        args.contract,
        args.old,
        args.new,
        args.model,
        args.out,
        args.results,
        args.lineage_wait,
        start=args.start,
    )
    print(cert.verdict)
    print(describe(cert))
    for check in cert.checks:
        if check.passed:
            continue
        print(f"  {check.name}: {check.found}. {check.limit}")
    return 1 if args.gate and cert.verdict != READY else 0


def run_suggest(args: argparse.Namespace) -> int:
    import yaml

    from .catalog import read_pinned
    from .spark import get_spark
    from .suggest import ask_spark, suggest_contract

    spark = get_spark()
    draft = suggest_contract(
        read_pinned(spark, args.old)[0],
        read_pinned(spark, args.new)[0],
        ask_spark(spark, args.model),
        old_table=args.old,
        new_table=args.new,
        model=args.model,
        share_values=not args.names_only,
    )
    text = yaml.safe_dump(draft, sort_keys=False, width=100)
    args.out.parent.mkdir(parents=True, exist_ok=True)
    with args.out.open("w" if args.overwrite else "x") as f:  # never replace a reviewed contract
        f.write(text)
    print(text)
    return 0


def run_review(args: argparse.Namespace) -> int:
    import yaml

    from .review import review

    raw = yaml.safe_load(args.contract.read_text())
    left = review(raw, args.reviewer)
    args.contract.write_text(yaml.safe_dump(raw, sort_keys=False, width=100))
    print(f"\n{left} still to approve" if left else "\nEvery mapping is approved")
    return 0


def run_evaluate(args: argparse.Namespace) -> int:
    from .demo.mapping_eval import evaluate

    print(evaluate(args.models.split(","), args.warehouse, args.profile, args.runs, args.out))
    return 0


def run_setup(args: argparse.Namespace) -> int:
    from .demo.databricks import setup
    from .spark import get_spark

    setup(get_spark(), args.schema, args.volume, args.rows, args.seed)
    return 0


def run_signoff_tables(args: argparse.Namespace) -> int:
    from .catalog import create_signoff_tables
    from .spark import get_spark

    def emails(text: str) -> list[str]:
        return [e.strip().lower() for e in text.split(",") if e.strip()]

    create_signoff_tables(
        get_spark(), args.schema, emails(args.owners), emails(args.consumers), args.app_principal
    )
    return 0


def run_grade(args: argparse.Namespace) -> int:
    from .demo.databricks import grade
    from .spark import get_spark

    return 0 if grade(get_spark(), args.schema) else 1


def positive(text: str) -> int:
    value = int(text)
    if value < 1:
        raise argparse.ArgumentTypeError("must be at least 1")
    return value


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="safetoswitch", description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)

    demo = commands.add_parser("demo", help="Generate synthetic tables and certify them")
    demo.add_argument(
        "scenario", nargs="?", choices=[*SCENARIOS, *RUNS, "days", "runs", "all"], default="all"
    )
    demo.add_argument("--rows", type=positive, default=50_000)
    demo.add_argument("--seed", type=int, default=7)
    demo.add_argument("--out", type=Path, default=Path("out"))
    demo.set_defaults(run=run_demo)

    bench = commands.add_parser("benchmark", help="Measure detection and false alarms")
    bench.add_argument("--healthy", type=positive, default=50)
    bench.add_argument("--per-defect", type=positive, default=20)
    bench.add_argument("--rows", type=positive, default=20_000)
    bench.add_argument("--jobs", type=positive, default=4, help="Spark processes, 2 cores each")
    bench.add_argument("--out", type=Path, default=Path("out/benchmark"))
    bench.set_defaults(run=run_bench)

    cert = commands.add_parser("certify", help="Certify two Unity Catalog tables")
    cert.add_argument(
        "--contract", required=True, help="Path to the contract, such as a volume file"
    )
    cert.add_argument("--old", required=True, help="catalog.schema.table")
    cert.add_argument("--new", required=True, help="catalog.schema.table")
    cert.add_argument(
        "--model", required=True, help="package.module:factory for the decision function"
    )
    cert.add_argument("--out", required=True, help="Folder for certificates, such as a volume path")
    cert.add_argument("--results", help="Table to append the result to, as catalog.schema.table")
    cert.add_argument("--lineage-wait", type=float, default=600, help="Seconds to wait for lineage")
    cert.add_argument(
        "--start",
        type=date.fromisoformat,
        help="Parallel runs only: also show days from this date, as YYYY-MM-DD",
    )
    cert.add_argument("--gate", action="store_true", help="Fail unless the verdict is ready")
    cert.set_defaults(run=run_certify)

    suggest = commands.add_parser("suggest", help="Draft a contract with AI-suggested mappings")
    suggest.add_argument("--old", required=True, help="catalog.schema.table")
    suggest.add_argument("--new", required=True, help="catalog.schema.table")
    suggest.add_argument("--out", required=True, type=Path, help="Where to write the draft")
    suggest.add_argument("--model", default=DEFAULT_MODEL, help="Databricks-hosted model")
    suggest.add_argument("--names-only", action="store_true", help="Send no ranges or codes")
    suggest.add_argument("--overwrite", action="store_true", help="Replace an existing file")
    suggest.set_defaults(run=run_suggest)

    review = commands.add_parser("review", help="Approve suggested mappings, one at a time")
    review.add_argument("contract", type=Path)
    review.add_argument("--reviewer", required=True, help="Your name or email")
    review.set_defaults(run=run_review)

    ev = commands.add_parser(
        "evaluate-suggestions", help="Score models on tables with known answers"
    )
    ev.add_argument("--models", default=DEFAULT_MODEL, help="Comma-separated")
    ev.add_argument("--warehouse", required=True, help="SQL warehouse ID")
    ev.add_argument("--profile", required=True, help="Databricks CLI profile")
    ev.add_argument("--runs", type=positive, default=3)
    ev.add_argument("--out", type=Path, default=Path("out/mapping"))
    ev.set_defaults(run=run_evaluate)

    setup = commands.add_parser("setup-databricks-demo", help="Create the demo tables")
    setup.add_argument("--schema", required=True, help="catalog.schema")
    setup.add_argument("--volume", required=True, help="Volume path")
    setup.add_argument("--rows", type=positive, default=50_000)
    setup.add_argument("--seed", type=int, default=7)
    setup.set_defaults(run=run_setup)

    signoff = commands.add_parser("setup-signoff", help="Create the sign-off app's tables")
    signoff.add_argument("--schema", required=True, help="catalog.schema")
    signoff.add_argument("--owners", default="", help="Comma-separated emails")
    signoff.add_argument("--consumers", default="", help="Comma-separated emails")
    signoff.add_argument("--app-principal", help="Service principal that the app runs as")
    signoff.set_defaults(run=run_signoff_tables)

    grade = commands.add_parser("grade-databricks-demo", help="Check the demo certificates")
    grade.add_argument("--schema", required=True, help="catalog.schema")
    grade.set_defaults(run=run_grade)

    args = parser.parse_args(argv)
    return args.run(args)


def job() -> None:
    """Entry point for Databricks wheel tasks, which treat any SystemExit as a failure."""
    if code := main():
        raise RuntimeError(f"safetoswitch finished with exit code {code}")


if __name__ == "__main__":
    raise SystemExit(main())
