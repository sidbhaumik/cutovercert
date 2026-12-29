"""Compare two tables under a contract and classify every mismatch."""

from __future__ import annotations

import os
from dataclasses import dataclass, field

from pyspark.sql import Column as SparkColumn
from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

from .contract import Column, Contract

EXAMPLES_PER_COLUMN = 3
HISTORY = "history"  # built-in segment: was this key duplicated in the old table?
DUPLICATED = "duplicated in old"


@dataclass
class KeyResult:
    old_rows: int
    new_rows: int
    old_null_keys: int
    new_null_keys: int
    old_duplicate_keys: int
    old_unresolved_duplicates: int  # still ambiguous after the contract's rule
    new_duplicate_keys: int
    missing_from_new: int
    extra_in_new: int
    matched: int


@dataclass
class SegmentResult:
    segment: str
    value: str
    rows: int
    unexplained: int

    @property
    def label(self) -> str:
        return f"keys {self.value}" if self.segment == HISTORY else f"{self.segment} {self.value}"

    @property
    def rate(self) -> float:
        return self.unexplained / self.rows if self.rows else 0.0


@dataclass
class ColumnResult:
    name: str
    rows: int
    expected: int
    corrected: int
    unexplained: int
    segments: list[SegmentResult] = field(default_factory=list)
    examples: list[dict] = field(default_factory=list)

    @property
    def match_rate(self) -> float:
        """How a simple comparison sees it: intended changes count as mismatches too."""
        differing = self.expected + self.corrected + self.unexplained
        return 1 - differing / self.rows if self.rows else 0.0

    @property
    def unexplained_rate(self) -> float:
        return self.unexplained / self.rows if self.rows else 1.0

    @property
    def worst_segment(self) -> SegmentResult | None:
        return max(self.segments, key=lambda s: s.rate, default=None)


@dataclass
class Comparison:
    old_snapshots: list[str]
    new_snapshots: list[str]
    unlisted_old: list[str]
    unlisted_new: list[str]
    keys: KeyResult
    columns: list[ColumnResult]
    segments: dict[str, str]  # segment name -> its column in `joined`
    # One row per matched key, with four versions of every column X:
    # old__X, fixed__X (old bugs corrected), target__X (plus approved changes) and new__X.
    joined: DataFrame


UNMAPPED_NUMBER = -(2**31)  # the marker when the old codes are numbers


def _new_in_old_terms(c: Column) -> SparkColumn:
    if c.new_as_old:
        return F.expr(c.new_as_old)
    if c.value_map:
        # A code outside the map becomes a visible marker, so it can never pass as a null.
        out = F.when(F.col(c.new).isNull(), F.lit(None))
        for old, new in c.value_map.items():
            out = out.when(F.col(c.new) == F.lit(new), F.lit(old))
        if all(isinstance(old, int) for old in c.value_map):
            return out.otherwise(F.lit(UNMAPPED_NUMBER))
        return out.otherwise(F.concat(F.lit("unmapped:"), F.col(c.new).cast("string")))
    return F.col(c.new)


def _same(a: SparkColumn, b: SparkColumn, tolerance: float) -> SparkColumn:
    same = a.eqNullSafe(b)
    if tolerance:
        same = same | F.coalesce(F.abs(a - b) <= F.lit(tolerance), F.lit(False))
    return same


def _key_stats(df: DataFrame) -> tuple[int, int, int]:
    counts = df.groupBy("key").count()
    row = counts.agg(
        F.coalesce(F.sum("count"), F.lit(0)).alias("rows"),
        F.coalesce(F.sum(F.when(F.col("key").isNull(), F.col("count"))), F.lit(0)).alias("nulls"),
        F.count(F.when(F.col("key").isNotNull() & (F.col("count") > 1), 1)).alias("dupes"),
    ).first()
    return row["rows"], row["nulls"], row["dupes"]


def _unique(df: DataFrame) -> DataFrame:
    """Rows whose key appears once. Duplicates are reported, never compared by guesswork."""
    counts = df.groupBy("key").count().where("count = 1 AND key IS NOT NULL").select("key")
    return df.join(counts, "key")


def _resolve_duplicates(df: DataFrame) -> DataFrame:
    """Keep each key's latest row. Rows that tie but differ stay, and are reported as unresolved."""
    by_key = Window.partitionBy("key")
    return (
        df.where("key IS NOT NULL")
        .withColumn("copies", F.count("*").over(by_key))
        .withColumn("place", F.rank().over(by_key.orderBy(F.desc_nulls_last("load_order"))))
        .where("place = 1")
        .withColumn(HISTORY, F.when(F.col("copies") > 1, DUPLICATED).otherwise("single in old"))
        .drop("copies", "place", "load_order")
        .dropDuplicates()
    )


def _fixed(c: Column) -> SparkColumn:
    if c.legacy_fix:
        wrong = F.expr(c.legacy_fix.affected_when)
        return F.when(wrong, F.expr(c.legacy_fix.correct_value)).otherwise(F.col(c.old))
    return F.col(c.old)


def _target(c: Column) -> SparkColumn:
    return F.expr(c.approved_change.expected) if c.approved_change else _fixed(c)


def _cached(df: DataFrame) -> DataFrame:
    """Cache on a laptop only. On Databricks serverless, each session that caches leaves a hidden volume
    behind, and those count towards the metastore's volume limit. Results are the same either way."""
    return df if "DATABRICKS_RUNTIME_VERSION" in os.environ else df.cache()


def _snapshots(df: DataFrame, column: str) -> list[str]:
    rows = df.select(F.col(column).cast("string").alias("s")).distinct().limit(5).collect()
    return sorted(str(r["s"]) for r in rows)


def compare(contract: Contract, old: DataFrame, new: DataFrame) -> Comparison:
    c = contract
    # Spark column names ignore case, so the coverage check does too.
    listed_old = {c.key["old"], c.snapshot["old"], *c.retired_columns, *(x.old for x in c.columns)}
    listed_new = {c.key["new"], c.snapshot["new"], *c.added_columns, *(x.new for x in c.columns)}
    listed_old = {n.lower() for n in listed_old}
    listed_new = {n.lower() for n in listed_new}

    left = old.select(
        F.col(c.key["old"]).alias("key"),
        *[F.col(x.old).alias(f"old__{x.name}") for x in c.columns],
        *[_fixed(x).alias(f"fixed__{x.name}") for x in c.columns],
        *[_target(x).alias(f"target__{x.name}") for x in c.columns],
        *(
            [F.col(c.legacy_duplicates.keep_latest).alias("load_order")]
            if c.legacy_duplicates
            else []
        ),
    )
    right = new.select(
        F.col(c.key["new"]).alias("key"),
        *[_new_in_old_terms(x).alias(f"new__{x.name}") for x in c.columns],
    )

    old_rows, old_nulls, old_dupes = _key_stats(left)
    new_rows, new_nulls, new_dupes = _key_stats(right)
    unresolved = old_dupes
    segments = {name: f"old__{name}" for name in c.segments}
    if c.legacy_duplicates:
        left = _resolve_duplicates(left)
        if old_dupes:
            unresolved = _key_stats(left)[2]
            segments[HISTORY] = HISTORY
    left_keys = left.select("key").where("key IS NOT NULL").distinct()
    right_keys = right.select("key").where("key IS NOT NULL").distinct()
    missing = left_keys.join(right_keys, "key", "left_anti").count()
    extra = right_keys.join(left_keys, "key", "left_anti").count()

    joined = _unique(left).join(_unique(right), "key")
    for x in c.columns:
        o, t, n = (F.col(f"{side}__{x.name}") for side in ("old", "target", "new"))
        meets_target = _same(t, n, x.tolerance)
        joined = joined.withColumn(
            f"class__{x.name}",
            F.when(~meets_target, "unexplained")
            .when(_same(o, n, x.tolerance), "equivalent")
            .otherwise("corrected" if x.legacy_fix else "expected"),
        )
    joined = _cached(joined)

    def tally(kind: str) -> list[SparkColumn]:
        return [
            F.count(F.when(F.col(f"class__{x.name}") == kind, 1)).alias(f"{kind}__{x.name}")
            for x in c.columns
        ]

    kinds = ("expected", "corrected", "unexplained")
    total = joined.agg(F.count("*").alias("rows"), *[t for k in kinds for t in tally(k)]).first()
    results = {
        x.name: ColumnResult(x.name, total["rows"], *[total[f"{k}__{x.name}"] for k in kinds])
        for x in c.columns
    }
    for segment, source in segments.items():
        groups = joined.groupBy(F.col(source).cast("string").alias("value"))
        for row in groups.agg(F.count("*").alias("rows"), *tally("unexplained")).collect():
            value = "(null)" if row["value"] is None else row["value"]
            for x in c.columns:
                results[x.name].segments.append(
                    SegmentResult(segment, value, row["rows"], row[f"unexplained__{x.name}"])
                )
    for x in c.columns:
        if results[x.name].unexplained:
            rows = (
                joined.where(F.col(f"class__{x.name}") == "unexplained")
                .orderBy("key")
                .limit(EXAMPLES_PER_COLUMN)
                .select(
                    F.col("key").cast("string"),
                    F.col(f"target__{x.name}").cast("string").alias("should_be"),
                    F.col(f"new__{x.name}").cast("string").alias("is"),
                )
                .collect()
            )
            results[x.name].examples = [r.asDict() for r in rows]

    return Comparison(
        old_snapshots=_snapshots(old, c.snapshot["old"]),
        new_snapshots=_snapshots(new, c.snapshot["new"]),
        unlisted_old=[n for n in old.columns if n.lower() not in listed_old],
        unlisted_new=[n for n in new.columns if n.lower() not in listed_new],
        keys=KeyResult(
            old_rows=old_rows,
            new_rows=new_rows,
            old_null_keys=old_nulls,
            new_null_keys=new_nulls,
            old_duplicate_keys=old_dupes,
            old_unresolved_duplicates=unresolved,
            new_duplicate_keys=new_dupes,
            missing_from_new=missing,
            extra_in_new=extra,
            matched=total["rows"],
        ),
        columns=list(results.values()),
        segments=segments,
        joined=joined,
    )
