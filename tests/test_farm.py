import io
import re
from types import SimpleNamespace

import cgatcore.pipeline.farm as farm


def test_result_builder_merges_tables_comments_and_renumbers(tmp_path):
    part1 = tmp_path / "part1.tsv"
    part2 = tmp_path / "part2.tsv"
    part1.write_text("# comment1\nid\tval\n# body_comment\na\t1\n", encoding="utf-8")
    part2.write_text("# comment2\nid\tval\nb\t2\n", encoding="utf-8")

    out = io.StringIO()
    log = io.StringIO()
    options = SimpleNamespace(output_header=True, stdlog=log)
    builder = farm.ResultBuilder(
        mapper=farm.MapperLocal(pattern="ID%02i"),
        field_index=0,
    )

    builder([("p1", str(part1)), ("p2", str(part2))], out, options)

    assert out.getvalue() == "id\tval\nID01\t1\nID02\t2\n"
    assert log.getvalue() == "# comment1\n# body_comment\n# comment2\n"


def test_result_builder_parse_header_with_regex(tmp_path):
    part = tmp_path / "part.tsv"
    part.write_text("preamble\nCOL1\tCOL2\nx\t10\n", encoding="utf-8")

    out = io.StringIO()
    log = io.StringIO()
    options = SimpleNamespace(output_header=True, stdlog=log)
    builder = farm.ResultBuilder(
        mapper=farm.MapperEmpty(),
        header_regex=re.compile(r"^COL1\t"),
    )

    builder([("p1", str(part))], out, options)

    assert out.getvalue() == "COL1\tCOL2\nx\t10\n"
    assert log.getvalue() == "preamble\n"


def test_main_subdirs_matches_exact_png_extension(tmp_path, monkeypatch):
    work_dir = tmp_path / "work"
    sub1 = work_dir / "0000000000.dir"
    sub2 = work_dir / "0000000001.dir"
    out_dir = tmp_path / "out"
    sub1.mkdir(parents=True)
    sub2.mkdir(parents=True)
    out_dir.mkdir()

    for idx, sub in enumerate((sub1, sub2)):
        (work_dir / f"000000000{idx}.out").write_text("", encoding="utf-8")
        (sub / "summary").write_text(f"k\tv\nr{idx}\t{idx}\n", encoding="utf-8")
        (sub / "counts.p").write_text(f"k\tv\np{idx}\t{idx}\n", encoding="utf-8")
        (sub / "notes.ng").write_text(f"k\tv\nn{idx}\t{idx}\n", encoding="utf-8")
        (sub / "plot.png").write_text(f"PNG{idx}", encoding="utf-8")

    options = SimpleNamespace(
        renumber_column=[],
        dry_run=False,
        collect=str(work_dir),
        renumber=None,
        binary=False,
        output_regex_header=None,
        stdout=io.StringIO(),
        subdirs=True,
        output_pattern=str(out_dir / "%s"),
        debug=True,
        resume=None,
        output_header=True,
        stdlog=io.StringIO(),
    )

    monkeypatch.setattr(farm, "get_option_parser", lambda: None)
    monkeypatch.setattr(farm.E, "start", lambda parser, **kwargs: (options, ["echo"]))
    monkeypatch.setattr(farm.E, "stop", lambda: None)
    monkeypatch.setattr(farm.P, "get_parameters", lambda: {})
    monkeypatch.setattr(farm.P, "start_session", lambda: None)

    farm.main()

    # Extensionless and substring-of-".png" files must merge via ResultBuilder, not ResultBuilderCopies
    for name, expected_rows in (
        ("summary", ["r0\t0", "r1\t1"]),
        ("counts.p", ["p0\t0", "p1\t1"]),
        ("notes.ng", ["n0\t0", "n1\t1"]),
    ):
        lines = (out_dir / name).read_text(encoding="utf-8").splitlines()
        assert lines[0] == "k\tv"
        assert sorted(lines[1:]) == expected_rows
    assert not (out_dir / "summary.1").exists()
    assert not (out_dir / "counts.1.p").exists()
    assert not (out_dir / "notes.1.ng").exists()

    # Actual .png files still use ResultBuilderCopies (indexed copies)
    assert sorted(p.name for p in out_dir.glob("plot*.png")) == ["plot.1.png", "plot.2.png", "plot.png"]
    assert {
        (out_dir / "plot.1.png").read_text(encoding="utf-8"),
        (out_dir / "plot.2.png").read_text(encoding="utf-8"),
    } == {"PNG0", "PNG1"}
