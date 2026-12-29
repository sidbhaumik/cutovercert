"""AI suggestions: what is thrown out, what is flagged, and what a person has to approve."""

import json

import pytest
import yaml

from safetoswitch.compare import compare
from safetoswitch.contract import ContractError, parse_contract
from safetoswitch.demo.mapping_eval import cases, mapping, score
from safetoswitch.review import review, unapproved
from safetoswitch.suggest import (
    Pair,
    Profile,
    Suggestion,
    SuggestionError,
    draft,
    parse,
    profile,
    prompt,
    suggest,
    suggest_contract,
    verify,
)

OLDS = [Profile(n, "string", 0, 9) for n in ("id", "d", "a", "b")] + [
    Profile("cd", "string", 0, 2, codes=["X", "Y"])
]
NEWS = [Profile(n, "string", 0, 9) for n in ("key", "day", "a2", "b2")] + [
    Profile("code", "string", 0, 2, codes=["ex", "why"])
]


def reply(*columns, **extra):
    base = {"key": {"old": "id", "new": "key"}, "snapshot": {"old": "d", "new": "day"}}
    return json.dumps(base | {"columns": list(columns)} | extra)


def col(old, new, kind="same", **extra):
    return {"old": old, "new": new, "kind": kind, "reason": "r"} | extra


def test_good_answer():
    s = parse(
        "Sure:\n"
        + reply(col("a", "a2"), col("cd", "code", "codes", codes={"X": "ex", "Y": "why"})),
        OLDS,
        NEWS,
    )
    assert (s.key, s.snapshot) == (("id", "key"), ("d", "day"))
    assert [p.new for p in s.pairs] == ["a2", "code"] and not s.problems


@pytest.mark.parametrize(
    ("bad", "why"),
    [
        (col("a", "nope"), "real"),
        (col("a", "a2", "sql", sql="DROP TABLE x"), "unknown kind"),
        (col("a", "key"), "reuses"),
        (col("a", "a2", "linear", factor=0), "unusable"),
        (col("a", "a2", "linear", factor="1); DROP TABLE x"), "not a number"),
        (col("a", "a2", "linear", factor=float("inf")), "unusable"),
        (col("cd", "code", "codes", codes={"X": "ex", "Z": "why"}), "not in the data"),
        (col("cd", "code", "codes", codes={"X": "ex", "Y": "ex"}), "share"),
        ("just text", "real"),
    ],
)
def test_bad_entries_are_thrown_out_and_recorded(bad, why):
    s = parse(reply(bad, col("b", "b2")), OLDS, NEWS)
    assert [p.old for p in s.pairs] == ["b"]
    assert len(s.problems) == 1 and why in s.problems[0]


def test_retries_then_gives_up():
    replies = iter(["not json", reply(col("a", "a2"))])
    asked = []

    def ask(text):
        asked.append(text)
        return next(replies)

    assert suggest(ask, OLDS, NEWS).pairs[0].new == "a2"
    assert "rejected" in asked[1]
    with pytest.raises(SuggestionError, match="after 3 tries"):
        suggest(lambda _: "{}", OLDS, NEWS)


OLD_SCHEMA = "id long, day string, plan string, email string, gross double, net double, extra int"
NEW_SCHEMA = (
    "key long, on string, tier string, contact string, before double, after double, more int"
)


def tables(spark):
    old = [
        (i, "d1", "BS"[i % 2], f"p{i}@example.com", i * 1.0, i * 0.5, i % 7) for i in range(1, 60)
    ]
    new = [
        (i, "d1", ("basic", "std")[i % 2], f"p{i}@example.com", i * 100.0, i * 50.0, i % 7)
        for i in range(1, 60)
    ]
    return spark.createDataFrame(old, OLD_SCHEMA), spark.createDataFrame(new, NEW_SCHEMA)


def answer(**swap):
    pairs = [
        Pair("plan", "tier", "codes", {"B": "basic", "S": "std"}),
        Pair("email", "contact"),
        Pair("gross", swap.get("gross", "before"), "linear", factor=0.01),
        Pair("net", swap.get("net", "after"), "linear", factor=0.01),
    ]
    return Suggestion(("id", "key"), ("day", "on"), pairs)


def test_raw_values_are_not_sent(spark):
    olds, news = (profile(df) for df in tables(spark))
    text = prompt(olds, news)
    assert "@example.com" not in text and '"basic"' in text
    olds, news = (profile(df, share_values=False) for df in tables(spark))
    assert '["' not in prompt(olds, news) and "from 1" not in prompt(olds, news)


def test_right_and_swapped_columns(spark):
    old, new = tables(spark)
    e = verify(old, new, answer())
    assert e.rows == 59 and e.snapshot_agrees and set(e.match.values()) == {1.0}
    assert e.better == {"extra": ("more", 1.0)}  # a partner the model missed
    swapped = verify(old, new, answer(gross="after", net="before"))
    assert swapped.match["gross"] < 0.1 and swapped.match["net"] < 0.1


def test_reversed_unit_change_is_corrected(spark):
    old, new = tables(spark)
    s = Suggestion(
        ("id", "key"), None, [Pair("gross", "before", "linear", factor=100.0, offset=0.0)]
    )
    e = verify(old, new, s)
    assert e.match["gross"] == 1 and s.pairs[0].factor == 0.01 and "reversed" in s.pairs[0].note
    f = spark.createDataFrame([(i, i * 1.8 + 32) for i in range(1, 60)], "id long, f double")
    c = spark.createDataFrame([(i, float(i)) for i in range(1, 60)], "id long, c double")
    s = Suggestion(("id", "id"), None, [Pair("f", "c", "linear", factor=1 / 1.8, offset=-32 / 1.8)])
    assert verify(f, c, s).match["f"] == 1
    assert (s.pairs[0].factor, s.pairs[0].offset) == (pytest.approx(1.8), pytest.approx(32))


def test_small_values_do_not_pass_on_tolerance(spark):
    a = spark.createDataFrame([(i, i / 1e5) for i in range(1, 60)], "id long, rate double")
    b = spark.createDataFrame([(i, 0.005) for i in range(1, 60)], "id long, other double")
    s = Suggestion(("id", "id"), None, [Pair("rate", "other", "linear", factor=2.0)])
    assert verify(a, b, s).match["rate"] < 0.1


def test_weak_and_ambiguous_evidence_is_flagged(spark):
    old = spark.createDataFrame([(i, 1, i) for i in range(1, 60)], "id long, flat int, n int")
    new = spark.createDataFrame(
        [(i, 1, i, i) for i in range(1, 60)], "id long, f int, n1 int, n2 int"
    )
    s = Suggestion(("id", "id"), None, [Pair("flat", "f"), Pair("n", "n1")])
    d = draft(
        s, verify(old, new, s), profile(old), profile(new), old_table="a", new_table="b", model="m"
    )
    items = d["mapping_review"]["items"]
    assert "only one value" in items["columns.flat"]["evidence"]
    assert "n2 agrees on 100" in items["columns.n"]["evidence"]
    assert "fill it in" in items["snapshot"]["evidence"]


def test_numeric_and_yes_no_codes(spark):
    old = spark.createDataFrame(
        [(i, i % 2, "NY"[i % 2]) for i in range(1, 60)], "id long, st int, yn string"
    )
    new = spark.createDataFrame(
        [(i, ("ok", "bad")[i % 2] if i > 1 else "new code", bool(i % 2)) for i in range(1, 60)],
        "id long, health string, flag boolean",
    )
    text = json.dumps({"key": {"old": "id", "new": "id"}, "columns": [
        col("st", "health", "codes", codes={"0": "ok", "1": "bad"}),
        col("yn", "flag", "codes", codes={"N": False, "Y": "true"}),
    ]})  # fmt: skip
    s = parse(text, profile(old), profile(new))
    assert not s.problems and s.pairs[0].codes == {0: "ok", 1: "bad"}
    e = verify(old, new, s)  # the unlisted code is a mismatch, not a crash
    assert e.match == {"st": pytest.approx(58 / 59), "yn": 1.0}


def test_small_tables_do_not_leak_names(spark):
    df = spark.createDataFrame([(1, "Ana"), (2, "Bo")], "id long, person string")
    assert profile(df)[1].codes is None


def test_approved_draft_certifies(spark, tmp_path):
    """The approved draft runs in the real engine, and still reports the logic change."""
    case = cases()[0]
    frames = []
    for name, pdf in (("old", case.old), ("new", case.new)):
        pdf.to_parquet(tmp_path / f"{name}.parquet", index=False, coerce_timestamps="us")
        frames.append(spark.read.parquet(str(tmp_path / f"{name}.parquet")))
    codes = {
        "region_cd": {
            "NE": "northeast",
            "SE": "southeast",
            "MW": "midwest",
            "SW": "southwest",
            "W": "west",
            "MTN": "mountain",
        },
        "plan_cd": {"B": "basic", "S": "standard", "P": "premium"},
    }
    columns = []
    for a, b in case.truth.items():
        if b and a not in ("cust_id", "snapshot_dt"):
            extra = (
                {"codes": codes[a]}
                if a in codes
                else {"factor": 60}
                if a.startswith("watch")
                else {}
            )
            columns.append(
                col(
                    a,
                    b,
                    {"codes": "codes", "factor": "linear"}.get(next(iter(extra), ""), "same"),
                    **extra,
                )
            )
    text = json.dumps({"key": {"old": "cust_id", "new": "customer_id"},
        "snapshot": {"old": "snapshot_dt", "new": "snapshot_date"}, "columns": columns})  # fmt: skip
    raw = suggest_contract(*frames, lambda _: text, old_table="c.s.a", new_table="c.s.b", model="m")
    assert "CHECK" in raw["mapping_review"]["items"]["columns.active_days_30d"]["evidence"]
    review(raw, "Pat", lambda _: "y", lambda _: None)
    result = compare(parse_contract(yaml.safe_dump(raw, sort_keys=False)), *frames)
    assert not result.unlisted_old and not result.unlisted_new
    found = {c.name: c for c in result.columns}
    assert found["active_days_30d"].unexplained > 0
    assert found["region_cd"].unexplained == 0


def draft_contract(spark):
    old, new = tables(spark)
    s = answer()
    raw = draft(
        s,
        verify(old, new, s),
        profile(old),
        profile(new),
        old_table="c.s.a",
        new_table="c.s.b",
        model="m",
    )
    return raw


def test_draft_needs_every_approval(spark):
    raw = draft_contract(spark)
    assert (
        "CHECK: extra agrees with more"
        in raw["mapping_review"]["items"]["retired_columns"]["evidence"]
    )
    assert raw["segments"] == ["plan"]
    with pytest.raises(ContractError, match="draft.*columns.plan"):
        parse_contract(yaml.safe_dump(raw))

    said = []
    answers = iter(["y", "y", "", "y", "q"])
    assert review(raw, "Pat", lambda _: next(answers), said.append) == 5
    assert "columns.plan" in unapproved(raw)
    assert review(raw, "Pat", lambda _: "y", said.append) == 0
    contract = parse_contract(yaml.safe_dump(raw))
    assert contract.mapping_note == "Column mappings were suggested by m and approved by Pat."
    assert contract.limits.unexplained_rate == 0


def test_editing_a_mapping_cancels_its_approval(spark):
    raw = draft_contract(spark)
    review(raw, "Pat", lambda _: "y", lambda _: None)
    raw["columns"][2]["new_as_old"] = "`before` * 0.02"
    assert unapproved(raw) == ["columns.gross"]
    with pytest.raises(ContractError, match="columns.gross"):
        parse_contract(yaml.safe_dump(raw))
    raw["columns"].append({"name": "sneaky", "old": "x", "new": "y"})
    assert "columns.sneaky" in unapproved(raw)
    raw["columns"].pop()
    raw["limits"]["unexplained_rate"] = 0.01  # not a mapping, so not covered
    assert unapproved(raw) == ["columns.gross"]


def test_deleting_the_approvals_does_not_help(spark):
    raw = draft_contract(spark)
    raw["mapping_review"] = {}
    with pytest.raises(ContractError, match="draft"):
        parse_contract(yaml.safe_dump(raw))


def test_answer_key_is_consistent(spark, tmp_path):
    """Each evaluation case's stated truth must agree with its own data."""
    for case in cases():
        assert set(case.truth) == set(case.old.columns)
        partners = [v for v in case.truth.values() if v]
        assert len(set(partners)) == len(partners) and set(partners) <= set(case.new.columns)
        perfect = {k: v for k, v in case.truth.items() if v}
        assert score(case.truth, perfect) == {
            "right": len(perfect), "wrong": 0, "missed": 0, "partners": len(perfect),
        }  # fmt: skip


def test_whole_flow(spark):
    old, new = tables(spark)
    text = json.dumps(
        {
            "key": {"old": "id", "new": "key"},
            "snapshot": {"old": "day", "new": "on"},
            "columns": [
                col("plan", "tier", "codes", codes={"B": "basic", "S": "std"}),
                col("extra", "more"),
            ],
        }
    )
    raw = suggest_contract(
        old, new, lambda _: text, old_table="c.s.a", new_table="c.s.b", model="m"
    )
    assert raw["retired_columns"] == ["email", "gross", "net"]
    assert mapping(parse(text, profile(old), profile(new)))["extra"] == "more"
