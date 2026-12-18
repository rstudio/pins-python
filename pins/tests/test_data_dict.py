import json
import os
import re
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pandas as pd
import pytest
import yaml

from pins import board_connect, board_folder
from pins import data_dict as dd
from pins.errors import PinsError

DICTIONARY = (
    "$version: 0.1.0\n$learn_more: https://data-dict.tidyverse.org/\n"
    "tables:\n  - name: data\n    columns:\n"
    "      - name: id\n        type: number(id)\n        examples: [1, 2]\n"
)
PROFILE_DICTIONARY = DICTIONARY + (
    "      - name: value\n        type: number\n        examples: [10, 30]\n"
    "      - name: group\n        type: string\n        examples: [a, b]\n"
)
MULTI_TABLE_DICTIONARY = DICTIONARY + "  - name: other\n    columns: []\n"


def _require_cli():
    try:
        dd._cli()
    except PinsError:
        if os.getenv("PINS_REQUIRE_DATA_DICT_CLI") == "1":
            raise
        pytest.skip("data-dict CLI not installed")


def test_authored_metadata_roundtrip_without_cli(tmp_path, monkeypatch):
    monkeypatch.setattr(dd, "_cli", lambda: pytest.fail("Unexpected CLI lookup"))
    path = tmp_path / "dictionary.yaml"
    path.write_text(DICTIONARY)
    metadata = {"owner": "example"}
    board = board_folder(tmp_path / "board")
    frame = pd.DataFrame({"id": [1, 2]})
    board.pin_write(frame, "data", type="csv", metadata=metadata, data_dict=path)
    assert metadata == {"owner": "example"}
    assert board.pin_meta("data").user == {"owner": "example", "data_dict": DICTIONARY}
    pd.testing.assert_frame_equal(board.pin_read("data"), frame)
    # Metadata-only edits preserve existing hash semantics unless explicitly forced.
    board.pin_write(
        frame, "data", type="csv", metadata={"data_dict": DICTIONARY + "# edit\n"}
    )
    assert board.pin_meta("data").user["data_dict"] == DICTIONARY
    board.pin_write(
        frame,
        "data",
        type="csv",
        metadata={"data_dict": DICTIONARY + "# edit\n"},
        force_identical_write=True,
        created=datetime.now(UTC) + timedelta(days=1),
    )
    assert board.pin_meta("data").user["data_dict"] == DICTIONARY + "# edit\n"


def test_discovered_dictionary_preserves_board_prepare_override(tmp_path, monkeypatch):
    (tmp_path / "data-dict.yaml").write_text(DICTIONARY, encoding="utf-8")
    monkeypatch.chdir(tmp_path)
    board = board_folder(tmp_path / "board")

    class CustomBoard(type(board)):
        def prepare_pin_version(self, *args, **kwargs):
            (Path(args[0]) / "custom.txt").write_text("prepared", encoding="utf-8")
            return super().prepare_pin_version(*args, **kwargs)

    custom = CustomBoard(board.board, board.fs)
    custom.pin_write(pd.DataFrame({"id": [1, 2]}), "data", type="csv")

    assert custom.pin_meta("data").user["data_dict"] == DICTIONARY
    assert next((tmp_path / "board").rglob("custom.txt")).read_text() == "prepared"


@pytest.mark.parametrize("dictionary", [True, False, 42])
def test_invalid_option(dictionary):
    with pytest.raises(PinsError, match="must be None or a YAML file path"):
        dd.prepare_metadata(None, dictionary, None)


@pytest.mark.parametrize(
    "text",
    [
        "tables: [oops]",
        "tables: []",
        "!!python/object:bad {}",
        "[broken",
        "- not a mapping",
    ],
)
def test_invalid_yaml(text):
    with pytest.raises(PinsError):
        dd.prepare_metadata({"data_dict": text}, None, None)


def test_conflict_and_source_aliases():
    with pytest.raises(PinsError, match="not both"):
        dd.prepare_metadata({"data_dict": DICTIONARY}, "data-dict.yaml", None)
    text = "template: &table {name: data, source: {parquet: /secret/data.parquet}}\ntables: [*table]"
    with pytest.raises(PinsError, match="omit table source"):
        dd.prepare_metadata({"data_dict": text}, None, None)


def test_discovery_in_working_directory(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    (tmp_path / "data-dict.yaml").write_text(DICTIONARY, encoding="utf-8")
    board = board_folder(tmp_path / "board")
    frame = pd.DataFrame({"id": [1, 2]})

    assert board.pin_write(frame, "auto", type="csv").user["data_dict"] == DICTIONARY
    assert not board.pin_write(frame, "off", type="csv", data_dict=None).user
    explicit = DICTIONARY + "# authored metadata"
    assert (
        board.pin_write(frame, "meta", type="csv", metadata={"data_dict": explicit}).user[
            "data_dict"
        ]
        == explicit
    )


def test_upload_discovers_only_beside_files(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    (tmp_path / "data-dict.yaml").write_text("invalid yaml for these files")
    folder = tmp_path / "input"
    folder.mkdir()
    first = folder / "first.csv"
    second = folder / "second.csv"
    other = tmp_path / "other.csv"
    for file in (first, second, other):
        file.write_text("id\n1\n")
    board = board_folder(tmp_path / "board")

    assert not board.pin_upload(first, "no-dictionary").user
    (folder / "data-dict.yaml").write_text(DICTIONARY, encoding="utf-8")
    assert board.pin_upload(first, "single").user["data_dict"] == DICTIONARY
    assert board.pin_upload([first, second], "paired").user["data_dict"] == DICTIONARY
    assert not board.pin_upload([first, other], "mixed").user
    assert not board.pin_upload(first, "off", data_dict=None).user
    (folder / "data-dict.yaml").write_text("tables: []", encoding="utf-8")
    with pytest.raises(PinsError, match="table mapping"):
        board.pin_upload(first, "invalid")
    assert not board.pin_exists("invalid")


def test_authored_dictionary_and_connect_entrypoint(tmp_path):
    _require_cli()
    frame = pd.DataFrame({"id": [1, 2]})
    local = board_folder(tmp_path / "board")
    meta = local.pin_write(frame, "data", type="csv", metadata={"data_dict": DICTIONARY})
    connect = board_connect(
        server_url="https://example.com", api_key="offline", cache=None
    )
    output = tmp_path / "bundle"
    output.mkdir()
    prepared = connect.prepare_pin_version(
        output, frame, "owner/data", type="csv", metadata=meta.user
    )
    assert "Data dictionary" in (output / "index.html").read_text(encoding="utf-8")
    assert (
        yaml.safe_load((output / "data.txt").read_text(encoding="utf-8"))["user"]
        == meta.user
    )
    pd.testing.assert_frame_equal(pd.read_csv(output / prepared.file), frame)
    assert not (output / "lib").exists()
    # A real CLI failure must abort rendering rather than use the default preview.
    bad = DICTIONARY.replace("number(id)", "not-a-data-dict-type")
    failed = tmp_path / "failed"
    failed.mkdir()
    with pytest.raises(PinsError, match="data-dict failed"):
        dd.render(bad, failed)
    assert not (failed / "index.html").exists()


def test_render_does_not_overwrite_index(tmp_path):
    index = tmp_path / "index.html"
    index.write_text("publisher's original")
    with pytest.raises(PinsError, match="overwrite index.html"):
        dd.render(DICTIONARY, tmp_path)
    assert index.read_text(encoding="utf-8") == "publisher's original"


def test_missing_cli(monkeypatch):
    def missing(_):
        raise dd.PackageNotFoundError

    monkeypatch.setattr(dd, "distribution", missing)
    monkeypatch.setattr(dd.shutil, "which", lambda _: None)
    with pytest.raises(PinsError, match="Install data-dict-yaml"):
        dd._cli()


def test_cli_uses_executable_distribution_binary(tmp_path, monkeypatch):
    binary = tmp_path / "data-dict"
    binary.write_text("binary", encoding="utf-8")
    binary.chmod(0o755)

    class Package:
        files = [Path("data-dict")]

        def locate_file(self, _):
            return binary

    monkeypatch.setattr(dd, "distribution", lambda _: Package())
    monkeypatch.setattr(
        dd.shutil, "which", lambda _: pytest.fail("Unexpected PATH lookup")
    )

    assert dd._cli() == str(binary)


@pytest.mark.skipif(os.name == "nt", reason="POSIX executable bits are required")
def test_cli_repairs_non_executable_distribution_binary(tmp_path, monkeypatch):
    binary = tmp_path / "data-dict"
    binary.write_text("binary", encoding="utf-8")
    binary.chmod(0o644)

    class Package:
        files = [Path("data-dict")]

        def locate_file(self, _):
            return binary

    monkeypatch.setattr(dd, "distribution", lambda _: Package())
    monkeypatch.setattr(dd.shutil, "which", lambda _: "/usr/local/bin/data-dict")

    assert dd._cli() == str(binary)
    assert binary.stat().st_mode & 0o100


@pytest.mark.skipif(os.name == "nt", reason="POSIX executable bits are required")
def test_cli_falls_back_to_path_when_bundled_binary_is_not_executable(
    tmp_path, monkeypatch
):
    binary = tmp_path / "data-dict"
    binary.write_text("binary", encoding="utf-8")
    binary.chmod(0o644)

    class Package:
        files = [Path("data-dict")]

        def locate_file(self, _):
            return binary

    monkeypatch.setattr(dd, "distribution", lambda _: Package())
    monkeypatch.setattr(dd.shutil, "which", lambda _: "/usr/local/bin/data-dict")

    def deny_chmod(*args, **kwargs):
        raise PermissionError("denied")

    monkeypatch.setattr(Path, "chmod", deny_chmod)
    assert dd._cli() == "/usr/local/bin/data-dict"
    assert binary.stat().st_mode & 0o100 == 0


@pytest.mark.skipif(os.name == "nt", reason="POSIX executable bits are required")
def test_cli_reports_failed_binary_repair(tmp_path, monkeypatch):
    binary = tmp_path / "data-dict"
    binary.write_text("binary", encoding="utf-8")
    binary.chmod(0o644)

    class Package:
        files = [Path("data-dict")]

        def locate_file(self, _):
            return binary

    monkeypatch.setattr(dd, "distribution", lambda _: Package())
    monkeypatch.setattr(dd.shutil, "which", lambda _: None)
    monkeypatch.setattr(
        Path,
        "chmod",
        lambda *args, **kwargs: (_ for _ in ()).throw(PermissionError("denied")),
    )

    with pytest.raises(PinsError, match="data-dict.*execute permission"):
        dd._cli()


def test_connect_parquet_profiles(tmp_path):
    _require_cli()
    pytest.importorskip("pyarrow")
    frame = pd.DataFrame(
        {"id": [1, 2, 3], "value": [10.0, None, 30.0], "group": ["a", "b", "a"]}
    )
    local = board_folder(tmp_path / "board")
    metadata = local.pin_write(
        frame, "data", type="parquet", metadata={"data_dict": PROFILE_DICTIONARY}
    ).user
    connect = board_connect(
        server_url="https://example.com", api_key="offline", cache=None
    )
    output = tmp_path / "bundle"
    output.mkdir()
    meta = connect.prepare_pin_version(
        output, frame, "owner/data", type="parquet", metadata=metadata
    )
    overview = (output / "index.html").read_text(encoding="utf-8")
    assert 'src="dictionary.html"' in overview
    assert "Download metadata" in overview and "Use this pin" in overview
    html = (output / "dictionary.html").read_text(encoding="utf-8")
    assert '<script src="theme.js"></script>' in html
    assert "#theme-toggle{display:none}" in html
    embedded = json.loads(
        re.search(r'<script[^>]*id="dict"[^>]*>(.*?)</script>', html, re.S)[1]
    )
    table = embedded["tables"][0]
    profiles = {column["name"]: column["profile"] for column in table["columns"]}
    assert table["rows"] == 3
    assert table["source"]["parquet"] == meta.file
    assert profiles["id"]["distinct"]["count"] == 3
    assert profiles["value"]["missing"] == 1
    assert profiles["value"]["range"] == {"min": 10.0, "max": 30.0}
    assert sum(bucket["count"] for bucket in profiles["value"]["histogram"]["bins"]) == 2
    assert profiles["group"]["common_values"]["values"] == [
        {"value": "a", "count": 2},
        {"value": "b", "count": 1},
    ]
    assert (
        yaml.safe_load((output / "data.txt").read_text(encoding="utf-8"))["user"]
        == metadata
    )
    assert "source" not in yaml.safe_load(metadata["data_dict"])["tables"][0]
    assert not list(output.glob("*.yaml"))
    assert (output / "pin.css").exists() and (output / "pin.js").exists()
    assert str(output) not in html
    pd.testing.assert_frame_equal(pd.read_parquet(output / meta.file), frame)


def test_cli_falls_back_to_path(monkeypatch):
    def missing(_):
        raise dd.PackageNotFoundError

    monkeypatch.setattr(dd, "distribution", missing)
    monkeypatch.setattr(dd.shutil, "which", lambda _: "/usr/local/bin/data-dict")
    assert dd._cli() == "/usr/local/bin/data-dict"


def test_required_cli_fails_when_missing(monkeypatch):
    monkeypatch.setenv("PINS_REQUIRE_DATA_DICT_CLI", "1")

    def missing():
        raise PinsError("data-dict is missing")

    monkeypatch.setattr(dd, "_cli", missing)
    with pytest.raises(PinsError, match="data-dict is missing"):
        _require_cli()


@pytest.mark.parametrize(
    "file_bytes, cause",
    [(None, FileNotFoundError), (b"\xff", UnicodeDecodeError)],
)
def test_data_dict_file_errors_are_pins_errors(tmp_path, file_bytes, cause):
    path = tmp_path / "dictionary.yaml"
    if file_bytes is not None:
        path.write_bytes(file_bytes)

    with pytest.raises(PinsError) as error:
        dd.prepare_metadata(None, path, None)

    assert str(error.value).startswith(f"Could not read data dictionary file {path}: ")
    assert str(error.value).endswith(f"\n{OPT_OUT}")
    assert isinstance(error.value.__cause__, cause)


def test_run_rejects_unsupported_cli_version_before_command(monkeypatch):
    calls = []
    monkeypatch.setattr(dd, "_cli", lambda: "data-dict")

    def run(args, **kwargs):
        calls.append(args)
        return dd.subprocess.CompletedProcess(args, 0, "data-dict 0.0.4\n", "")

    monkeypatch.setattr(dd.subprocess, "run", run)

    with pytest.raises(PinsError, match="requires data-dict 0.0.3"):
        dd._run(["render"])

    assert calls == [["data-dict", "--version"]]


@pytest.mark.parametrize(
    "error",
    [OSError("not executable"), dd.subprocess.TimeoutExpired("data-dict", 300)],
)
def test_run_os_and_timeout_errors_are_pins_errors(monkeypatch, error):
    monkeypatch.setattr(dd, "_cli", lambda: "data-dict")

    def fail(*args, **kwargs):
        raise error

    monkeypatch.setattr(dd.subprocess, "run", fail)
    with pytest.raises(PinsError, match="Could not run data-dict"):
        dd._run(["render"])


def test_render_write_failure_cleans_temporary_yaml(tmp_path, monkeypatch):
    temporary_files = []

    def fail_write(path, *args, **kwargs):
        temporary_files.append(path)
        raise OSError("disk full")

    monkeypatch.setattr(Path, "write_text", fail_write)
    with pytest.raises(OSError, match="disk full"):
        dd.render(DICTIONARY, tmp_path)

    assert len(temporary_files) == 1
    assert not temporary_files[0].exists()
    assert not (tmp_path / "index.html").exists()


def test_render_failure_cleans_temporary_yaml_and_leaves_index_absent(
    tmp_path, monkeypatch
):
    def fail(args):
        Path(args[-1]).write_text("partial render", encoding="utf-8")
        raise PinsError("renderer failed")

    monkeypatch.setattr(dd, "_run", fail)
    with pytest.raises(PinsError, match="renderer failed"):
        dd.render(DICTIONARY, tmp_path)

    assert not list(tmp_path.glob("*.yaml"))
    assert not (tmp_path / "index.html").exists()


@pytest.mark.parametrize(
    ("files", "dictionary", "expected_source"),
    [
        (["one.parquet", "two.parquet"], DICTIONARY, None),
        (["one.parquet"], MULTI_TABLE_DICTIONARY, None),
        (["DATA.PARQUET"], DICTIONARY, {"parquet": "DATA.PARQUET"}),
        (["one.csv"], DICTIONARY, None),
        (["one.parquet", "data-dict.yaml"], DICTIONARY, {"parquet": "one.parquet"}),
    ],
)
def test_render_profiles_only_one_parquet_table(
    tmp_path, monkeypatch, files, dictionary, expected_source
):
    rendered = {}

    def render_cli(args):
        rendered["document"] = yaml.safe_load(Path(args[1]).read_text(encoding="utf-8"))
        Path(args[3]).write_text(
            "<html><head></head><body>rendered</body></html>", encoding="utf-8"
        )

    monkeypatch.setattr(dd, "_run", render_cli)
    dd.render(dictionary, tmp_path, files)

    tables = rendered["document"]["tables"]
    if expected_source is None:
        assert all("source" not in table for table in tables)
    else:
        assert tables[0]["source"] == expected_source
    assert (tmp_path / "index.html").is_file()


def test_render_preserves_existing_dangling_symlink(tmp_path):
    index = tmp_path / "dictionary.html"
    try:
        index.symlink_to(tmp_path / "missing.html")
    except OSError:
        pytest.skip("Symlinks are unavailable on this filesystem")
    with pytest.raises(PinsError, match="overwrite"):
        dd.render(
            "tables: [{name: data, columns: []}]", tmp_path, filename="dictionary.html"
        )
    assert index.is_symlink()


OPT_OUT = "To publish without a data dictionary, use `data_dict=None`."


class _Model:
    def __init__(self):
        self.coef_ = [1.0]


@pytest.mark.parametrize(
    "x, type",
    [(_Model(), "joblib"), ({"a": 1}, "json"), ([1, 2], "json")],
    ids=["joblib", "json-dict", "json-list"],
)
@pytest.mark.parametrize("sidecar", [DICTIONARY, "tables: []"], ids=["valid", "invalid"])
def test_working_directory_sidecar_is_ignored_for_other_objects(
    tmp_path, monkeypatch, x, type, sidecar
):
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr(dd, "_cli", lambda: pytest.fail("Unexpected CLI lookup"))
    (tmp_path / "data-dict.yaml").write_text(sidecar, encoding="utf-8")
    board = board_folder(tmp_path / "board", allow_pickle_read=True)

    meta = board.pin_write(x, "thing", type=type)

    assert "data_dict" not in meta.user
    assert "data_dict" not in board.pin_meta("thing").user


def test_working_directory_sidecar_still_attaches_for_data_frames(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    (tmp_path / "data-dict.yaml").write_text(DICTIONARY, encoding="utf-8")
    board = board_folder(tmp_path / "board")

    meta = board.pin_write(pd.DataFrame({"id": [1]}), "frame", type="csv")

    assert meta.user["data_dict"] == DICTIONARY


def test_explicit_path_attaches_to_other_objects(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    path = tmp_path / "elsewhere.yaml"
    path.write_text(DICTIONARY, encoding="utf-8")
    board = board_folder(tmp_path / "board", allow_pickle_read=True)

    meta = board.pin_write(_Model(), "model", type="joblib", data_dict=path)

    assert meta.user["data_dict"] == DICTIONARY
    assert board.pin_meta("model").user["data_dict"] == DICTIONARY


def test_invalid_explicit_path_raises_with_opt_out(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    path = tmp_path / "bad.yaml"
    path.write_text("tables: []", encoding="utf-8")
    board = board_folder(tmp_path / "board", allow_pickle_read=True)

    with pytest.raises(PinsError, match="table mapping") as error:
        board.pin_write(_Model(), "model", type="joblib", data_dict=path)

    assert str(error.value).endswith(OPT_OUT)
    assert not board.pin_exists("model")


AUTHORED = "Remove `metadata['data_dict']` or fix its YAML."
SOURCE_YAML = "tables: [{name: t, source: {parquet: p}}]"


@pytest.mark.parametrize(
    "call, hint",
    [
        (lambda: dd.prepare_metadata(None, True, None), OPT_OUT),
        (lambda: dd.prepare_metadata(None, Path("missing.yaml"), None), OPT_OUT),
        (lambda: dd.prepare_metadata({"data_dict": "[broken"}, None, None), AUTHORED),
        (lambda: dd.prepare_metadata({"data_dict": "tables: []"}, None, None), AUTHORED),
        (lambda: dd.prepare_metadata({"data_dict": SOURCE_YAML}, None, None), AUTHORED),
        (lambda: dd.prepare_metadata({"data_dict": 5}, None, None), AUTHORED),
        (lambda: dd.prepare_metadata({"data_dict": DICTIONARY}, "x.yaml", None), None),
    ],
    ids=["option", "unreadable", "yaml", "tables", "source", "type", "both"],
)
def test_every_dictionary_error_ends_with_the_right_hint(call, hint):
    with pytest.raises(PinsError) as error:
        call()
    message = str(error.value)
    if hint is None:
        assert "\n" not in message
        assert "not both" in message
    else:
        body, last_line = message.rsplit("\n", 1)
        assert last_line == hint
        assert OPT_OUT not in body and AUTHORED not in body


@pytest.mark.parametrize("text", ["[broken", "tables: []"])
def test_parse_errors_chain_the_original_error(tmp_path, text):
    path = tmp_path / "bad.yaml"
    path.write_text(text, encoding="utf-8")
    with pytest.raises(PinsError) as error:
        dd.prepare_metadata(None, path, None)
    chained = error.value.__cause__
    assert isinstance(chained, PinsError)
    # The inner error is the plain validation error, without a path or hint.
    assert OPT_OUT not in str(chained) and str(path) not in str(chained)
    if text == "[broken":
        assert isinstance(chained.__cause__, yaml.YAMLError)


def test_file_errors_name_the_source_file(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    (tmp_path / "data-dict.yaml").write_text("tables: []", encoding="utf-8")
    board = board_folder(tmp_path / "board")
    with pytest.raises(PinsError) as error:
        board.pin_write(pd.DataFrame({"id": [1]}), "frame", type="csv")
    first = str(error.value).split("\n")[0]
    assert first.startswith(f"{tmp_path / 'data-dict.yaml'}: ")
    assert first.endswith("table mapping.")


def test_invalid_upload_sidecar_error_ends_with_the_opt_out(tmp_path):
    file = tmp_path / "a.csv"
    file.write_text("id\n1\n")
    (tmp_path / "data-dict.yaml").write_text("tables: []", encoding="utf-8")
    board = board_folder(tmp_path / "board")

    with pytest.raises(PinsError) as error:
        board.pin_upload(file, "invalid")

    assert str(error.value).endswith(OPT_OUT)
