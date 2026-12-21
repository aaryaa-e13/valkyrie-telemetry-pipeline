"""e2e/nmt.py and the SPARK_NMT option (Phase 4 slice 6, D4.6): no Docker, no JVM.

tests/fixtures/nmt/jdk17_summary.txt is a real `jcmd VM.native_memory summary` of a small
Spark JVM (OpenJDK 17.0.21, valkyrie-spark:dev, 512 MB heap, 2026-12-21).
"""

from __future__ import annotations

import json
from pathlib import Path

import pytest

from e2e import nmt
from streaming.config import nmt_java_options_from_env

ROOT = Path(__file__).resolve().parents[2]
SUMMARY = (ROOT / "tests/fixtures/nmt/jdk17_summary.txt").read_text(encoding="utf-8")
TOTAL_KB = 425_768


PROCS = "PROC 1 python 3 30000 1 0\nPROC 7 java 80 450000 1 1"


def _raw(anon_kb: int = 500_000, procs: str = PROCS,
         blocks: str = f"NMT 7\n{SUMMARY}ENDNMT 7 0") -> str:
    return f"ANON {anon_kb * 1024}\nCURRENT {(anon_kb + 100) * 1024}\n{procs}\n{blocks}\n"


# --- the parser ---------------------------------------------------------------------------

def test_the_saved_summary_is_read_whole() -> None:
    r = nmt.parse_nmt(SUMMARY)
    assert (r["committed_kb"], r["reserved_kb"], r["threads"], r["stacks_kb"]) == (
        TOTAL_KB, 2_185_628, 79, 7_004)
    c = r["categories"]
    assert len(c) == 20
    assert {k: c[k]["committed_kb"] for k in (
        "Java Heap", "Metaspace", "GC", "Symbol", "Shared class space", nmt.OWN_CATEGORY)} == {
        "Java Heap": 137_216, "Metaspace": 108_132, "GC": 55_596, "Symbol": 31_150,
        "Shared class space": 12_076, nmt.OWN_CATEGORY: 10_599}
    assert abs(sum(x["committed_kb"] for x in c.values()) - TOTAL_KB) <= len(c)


def test_malloc_and_arena_peaks_are_kept() -> None:
    c = nmt.parse_nmt(SUMMARY)["categories"]
    assert (c["Compiler"]["arena_kb"], c["Compiler"]["arena_peak_kb"]) == (166, 39_688)
    assert c["Thread"]["arena_peak_kb"] == 7_163
    assert c["Other"]["malloc_kb"] == c["Other"]["malloc_peak_kb"] == 516      # "(at peak)"


@pytest.mark.parametrize(("text", "said"), [
    ("7:\nNative memory tracking is not enabled\n", "Native memory tracking is not enabled"),
    ("", "empty output"),
    ("com.sun.tools.attach.AttachNotSupportedException: Unable to open socket", "Unable to open")])
def test_an_answer_that_is_no_summary_is_refused_with_its_first_line(text: str, said: str) -> None:
    with pytest.raises(nmt.NmtFormatError, match=said):
        nmt.parse_nmt(text)


def test_a_category_the_parser_misses_is_refused_not_ignored() -> None:
    changed = SUMMARY.replace("Metaspace (reserved=131812KB, committed=108132KB)", "Metaspace (?)")
    assert changed != SUMMARY
    with pytest.raises(nmt.NmtFormatError, match="add up to"):
        nmt.parse_nmt(changed)


# --- one reading, and the uncounted rest ----------------------------------------------------

def test_the_rest_is_anon_minus_nmt_minus_python() -> None:
    s = nmt.parse_sample(_raw(), "10:00:00")
    assert s is not None and s.errors == []
    assert (s.nmt_kb, s.python_kb, s.rest_kb) == (TOTAL_KB, 30_000, 500_000 - TOTAL_KB - 30_000)
    assert [(p.comm, p.threads) for p in s.procs] == [("python", 3), ("java", 80)]


def test_a_jvms_biggest_thread_groups_are_named() -> None:
    small = PROCS + "\nTGROUP 7 30 Executor task l\nTGROUP 7 9 GC Thread"
    big = small.replace("java 80", "java 700").replace("TGROUP 7 30", "TGROUP 7 640")
    found = _run([_raw(procs=big), _raw(procs=small)], ["valkyrie-spark"], [nmt.JOB])
    c = nmt.report(found, 30.0)["containers"]["valkyrie-spark"]
    assert c["threads_max"]["java"] == 700
    assert c["thread_groups_at_max"] == {"Executor task l": 640, "GC Thread": 9}


def test_the_rest_may_be_negative() -> None:
    s = nmt.parse_sample(_raw(anon_kb=400_000), "t")
    assert s is not None and s.rest_kb == 400_000 - TOTAL_KB - 30_000 < 0


def test_two_jvms_are_added() -> None:
    raw = _raw(anon_kb=1_000_000,
               procs="PROC 1 python 3 30000 1 0\nPROC 7 java 80 450000 1 1\n"
                     "PROC 90 python 2 20000 1 0\nPROC 95 java 60 440000 1 1",
               blocks=f"NMT 7\n{SUMMARY}ENDNMT 7 0\nNMT 95\n{SUMMARY}ENDNMT 95 0")
    s = nmt.parse_sample(raw, "t")
    assert s is not None
    assert (s.nmt_kb, s.python_kb) == (2 * TOTAL_KB, 50_000)
    assert s.rest_kb == 1_000_000 - 2 * TOTAL_KB - 50_000


@pytest.mark.parametrize(("procs", "blocks", "errors"), [
    ("PROC 1 python 3 30000 1 0\nPROC 7 java 80 450000 1 0", "", 0),            # NMT off
    ("PROC 1 python 3 30000 1 0", "", 0),                                       # no JVM yet
    ("PROC 7 java 80 450000 1 1\nPROC 95 java 60 440000 0 1",                   # one starting
     f"NMT 7\n{SUMMARY}ENDNMT 7 0", 0),
    ("PROC 7 java 80 450000 1 1", "NMT 7\nCannot attach\nENDNMT 7 1", 1)])
def test_no_rest_unless_every_jvm_was_read(procs: str, blocks: str, errors: int) -> None:
    s = nmt.parse_sample(_raw(procs=procs, blocks=blocks), "t")
    assert s is not None
    assert (s.nmt_kb, s.rest_kb, len(s.errors)) == (None, None, errors)


def test_without_the_cgroup_numbers_there_is_no_sample() -> None:
    assert nmt.parse_sample("PROC 7 java 80 450000 1 1\n", "t") is None
    assert nmt.parse_sample("ANON \nCURRENT 5\n", "t") is None


# --- the report ---------------------------------------------------------------------------

def _run(raws: list[str | None], names: list[str], patterns: list[str]
         ) -> dict[str, nmt.ContainerNmt]:
    left = list(raws)
    clock = iter(range(0, 10_000, 40))                    # each look at the clock: 40 s later
    return nmt.sample_until(lambda: len(left) <= 1, patterns, 30.0, names=lambda: names,
                            reader=lambda _: left.pop(0), sleep=lambda _: None,
                            clock=lambda: float(next(clock)), now=lambda: "t")


def test_the_report_has_the_reading_at_the_highest_anon_and_nmts_own_cost() -> None:
    found = _run([_raw(anon_kb=500_000), _raw(anon_kb=900_000), None, _raw(anon_kb=600_000)],
                 ["valkyrie-spark", "valkyrie-kafka"], [nmt.JOB])
    assert list(found) == ["valkyrie-spark"]
    c = nmt.report(found, 30.0)["containers"]["valkyrie-spark"]
    assert (c["samples"], c["samples_with_nmt"], c["failed"]) == (3, 3, 1)
    assert (c["at_max_anon"]["anon_kb"], c["last"]["anon_kb"]) == (900_000, 600_000)
    assert c["rest_kb_max"] == 900_000 - TOTAL_KB - 30_000
    assert (c["own_kb_max"], c["own_within_limit"]) == (10_599, True)
    assert c["threads_max"] == {"java": 80, "python": 3}
    assert next(iter(c["max_committed_kb"])) == "Java Heap"          # largest first
    assert len(c["series"]) == 3


@pytest.mark.parametrize(("kb", "ok"), [(48_828, True), (48_829, False)])
def test_nmts_own_line_is_50_mb(kb: int, ok: bool) -> None:
    """Plan section 11, fixed before the measurement: 50 MB = 50,000,000 bytes."""
    text = SUMMARY.replace("Native Memory Tracking (reserved=10599KB, committed=10599KB)",
                           f"Native Memory Tracking (reserved={kb}KB, committed={kb}KB)")
    text = text.replace(f"committed={TOTAL_KB}KB", f"committed={TOTAL_KB + kb - 10_599}KB")
    found = _run([_raw(blocks=f"NMT 7\n{text}ENDNMT 7 0")], ["valkyrie-spark"], [nmt.JOB])
    c = nmt.report(found, 30.0)["containers"]["valkyrie-spark"]
    assert (c["own_kb_max"], c["own_within_limit"]) == (kb, ok)


def test_without_nmt_threads_are_still_reported_and_nothing_is_judged() -> None:
    raw = _raw(procs="PROC 1 python 3 30000 1 0\nPROC 7 java 80 450000 1 0", blocks="")
    c = nmt.report(_run([raw], ["valkyrie-spark"], [nmt.JOB]), 30.0)["containers"]["valkyrie-spark"]
    assert c["threads_max"]["java"] == 80
    assert (c["own_within_limit"], c["at_max_anon"], c["samples_with_nmt"]) == (None, None, 0)


def test_the_summary_form_drops_only_the_series() -> None:
    doc = nmt.report(_run([_raw()], ["valkyrie-spark"], [nmt.JOB]), 30.0)
    small = nmt.without_series(doc)["containers"]["valkyrie-spark"]
    assert set(doc["containers"]["valkyrie-spark"]) - set(small) == {"series"}
    assert nmt.without_series({"measured": False, "reason": "x"}) == {
        "measured": False, "reason": "x", "containers": {}}
    json.dumps(doc)


def test_names_match_exactly_or_by_star() -> None:
    names = ["valkyrie-spark", "valkyrie-spark-tools-run-1", "valkyrie-kafka",
             "valkyrie-spark-run-2"]
    assert nmt.matching(names, [nmt.JOB]) == ["valkyrie-spark"]
    assert nmt.matching(names, [nmt.EVERY_SPARK]) == [
        "valkyrie-spark", "valkyrie-spark-run-2", "valkyrie-spark-tools-run-1"]


# --- the shell script and the option --------------------------------------------------------

def test_the_script_reads_memory_before_jcmd_and_skips_a_jvm_without_a_sigquit_handler() -> None:
    cmd = nmt.READ_CMD
    assert cmd.index('echo "ANON') < cmd.index("PROC $p") < cmd.index("VM.native_memory")
    assert '"${s##* }" = 1' in cmd and "SigCgt" in cmd and "@JCMD@" not in cmd


@pytest.mark.parametrize(("env", "want"), [
    ({}, ""), ({"SPARK_NMT": ""}, ""), ({"SPARK_NMT": " summary "},
                                        "-XX:NativeMemoryTracking=summary")])
def test_the_option_is_off_unless_asked(env: dict[str, str], want: str) -> None:
    assert nmt_java_options_from_env(env) == want


@pytest.mark.parametrize("bad", ["1", "detail", "off", "summary -Xmx9g"])
def test_any_other_value_is_refused(bad: str) -> None:
    with pytest.raises(ValueError, match="SPARK_NMT must be"):
        nmt_java_options_from_env({"SPARK_NMT": bad})


def test_compose_leaves_the_option_off_by_default() -> None:
    lines = [ln.split("#")[0].strip() for ln in
             (ROOT / "docker-compose.yml").read_text(encoding="utf-8").splitlines()
             if "SPARK_NMT:" in ln]
    assert lines == ["SPARK_NMT: ${SPARK_NMT:-}"] * 2              # spark and spark-tools
