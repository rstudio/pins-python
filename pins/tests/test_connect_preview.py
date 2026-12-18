import dataclasses
import json
import re
from datetime import datetime
from html.parser import HTMLParser
from urllib.parse import quote

import pandas as pd
import pytest

from pins import board_connect
from pins import data_dict as dd
from pins.errors import PinsError


class Preview(HTMLParser):
    def __init__(self, html):
        super().__init__()
        self.links = []
        self.codes = {}
        self.preview = ""
        self._code = None
        self._preview = False
        self.panels = {}
        self._panel = None
        self._sections = 0
        self.feed(html)

    def handle_starttag(self, tag, attrs):
        attrs = dict(attrs)
        if tag == "section":
            if "data-pin-panel" in attrs:
                self._panel = attrs["id"]
                self.panels[self._panel] = ""
            if self._panel:
                self._sections += 1
        if tag == "a":
            self.links.append(attrs.get("href"))
        if tag == "code":
            self._code = attrs.get("id")
            self.codes[self._code] = ""
        if tag == "script" and "data-pagedtable-source" in attrs:
            self._preview = True

    def handle_endtag(self, tag):
        if tag == "section" and self._panel:
            self._sections -= 1
            if not self._sections:
                self._panel = None
        if tag == "code":
            self._code = None
        if tag == "script":
            self._preview = False

    def handle_data(self, text):
        if self._panel:
            self.panels[self._panel] += text
        if self._code:
            self.codes[self._code] += text
        if self._preview:
            self.preview += text


REMOVED_TEXT = [
    "Data preview",
    "Pin API",
    "Published from",
    "Shared data",
    "Open data dictionary",
    "Open full page",
    "Explore column definitions",
    "Files from this published version",
    'class="badge"',
]


def assert_stylesheet_urls_resolve(bundle):
    """Every url(...) in the bundled pin.css must be a non-empty file in the bundle."""
    css = (bundle / "pin.css").read_text(encoding="utf-8")
    urls = re.findall(r"""url\(\s*["']?([^"')]+?)["']?\s*\)""", css)
    assert {"fonts/open-sans-latin.woff2", "fonts/source-code-pro-latin.woff2"} <= set(
        urls
    )
    for url in urls:
        assert (bundle / url).is_file() and (bundle / url).stat().st_size > 0, url
    assert (bundle / "fonts" / "OFL.txt").stat().st_size > 0


def test_standard_preview_preserves_data_and_escapes_content(tmp_path, monkeypatch):
    monkeypatch.setattr(dd, "_cli", lambda: pytest.fail("Unexpected CLI lookup"))
    attack = '</script><script>alert("unexpected")</script>'
    name = "owner/data&'s dataset"
    frame = pd.DataFrame({"value": [attack]})
    connect = board_connect(
        server_url="https://connect.example.com", api_key="offline", cache=None
    )
    page_title = "owner/data&amp;&#39;s dataset · Posit Connect Pin"
    meta = connect.prepare_pin_version(
        tmp_path,
        frame,
        name,
        type="csv",
        title="Sample & important pin",
        description="Publisher's & shared description",
    )
    html = (tmp_path / "index.html").read_text(encoding="utf-8")
    page = Preview(html)
    assert f"<title>{page_title}</title>" in html
    assert "#metadata" in page.links
    assert "Download metadata" in page.panels["metadata"]
    assert "Download metadata" not in page.panels["overview"]
    assert attack not in html
    assert "<h2>Preview</h2>" in html and "Download metadata" in html
    assert '<span class="brand-name">Posit Connect Pin</span>' in html
    assert "Data pin" not in html
    assert "Use this data" not in html
    assert_stylesheet_urls_resolve(tmp_path)
    for removed in REMOVED_TEXT:
        assert removed not in html
    assert "<details" not in html
    assert "Sample &amp; important pin" in html
    assert "Publisher&#39;s &amp; shared description" in html
    assert "data.txt" in page.links
    assert "data%26%27s%20dataset.csv" in page.links
    assert page.codes["pin-python"].endswith(f"board.pin_read({json.dumps(name)})")
    assert page.codes["pin-r"].endswith(f"pin_read(board, {json.dumps(name)})")
    assert json.loads(page.preview)["data"][0]["value"] == attack
    assert not (tmp_path / "dictionary.html").exists()
    assert (tmp_path / "pin.css").is_file() and (tmp_path / "pin.js").is_file()
    pd.testing.assert_frame_equal(pd.read_csv(tmp_path / meta.file), frame)


@pytest.mark.parametrize(
    "filename",
    [
        "index.html",
        "INDEX.HTML",
        "pin.css",
        "data.txt",
        "manifest.json",
        "pagedtable-1.1",
        "dictionary.html",
    ],
)
def test_preview_rejects_payload_collisions(tmp_path, monkeypatch, filename):
    monkeypatch.setattr(dd, "_cli", lambda: pytest.fail("Unexpected CLI lookup"))
    source = tmp_path / filename
    source.write_text("original payload")
    output = tmp_path / "bundle"
    output.mkdir()
    metadata = (
        {"data_dict": "tables: [{name: data, columns: []}]"}
        if filename == "dictionary.html"
        else None
    )
    connect = board_connect(
        server_url="https://connect.example.com", api_key="offline", cache=None
    )
    with pytest.raises(PinsError, match="would overwrite"):
        connect.prepare_pin_version(
            output,
            [source],
            "owner/file",
            type="file",
            metadata=metadata,
            object_name=[source.name],
        )
    assert source.read_text(encoding="utf-8") == "original payload"


def test_dictionary_tab_embeds_the_frame_without_a_toolbar(tmp_path):
    connect = board_connect(
        server_url="https://connect.example.com", api_key="offline", cache=None
    )
    output = tmp_path / "bundle"
    output.mkdir()
    dictionary = "tables: [{name: data, columns: []}]"
    with pytest.MonkeyPatch.context() as patch:
        patch.setattr(dd, "render", lambda *args, **kwargs: None)
        connect.prepare_pin_version(
            output,
            pd.DataFrame({"id": [1]}),
            "owner/data",
            type="csv",
            metadata={"data_dict": dictionary},
        )
    html = (output / "index.html").read_text(encoding="utf-8")
    panel = re.search(r'<section id="dictionary"[^>]*>(.*?)</section>', html, re.S)[1]
    assert panel.strip() == (
        '<iframe class="dictionary-frame" src="dictionary.html" '
        'title="Data dictionary" loading="lazy"></iframe>'
    )
    assert "Data dictionary</a>" in html
    for removed in REMOVED_TEXT:
        assert removed not in html


# Non-dataset pins ------------------------------------------------------------

PICKLE_COMMENT = "# joblib pins can run code when loaded. Read only pins you trust."
OPT_OUT = "To publish without a data dictionary, use `data_dict=None`."


class FittedModel:
    """A picklable stand-in for a fitted scikit-learn estimator."""

    def __init__(self):
        self.coef_ = [0.5, 1.5]


def _connect():
    return board_connect(
        server_url="https://connect.example.com", api_key="offline", cache=None
    )


def _render(tmp_path, monkeypatch, x, type, name="owner/thing", **kwargs):
    monkeypatch.setattr(dd, "_cli", lambda: pytest.fail("Unexpected CLI lookup"))
    out = tmp_path / "bundle"
    out.mkdir()
    meta = _connect().prepare_pin_version(out, x, name, type=type, **kwargs)
    html = (out / "index.html").read_text(encoding="utf-8")
    return meta, html, Preview(html)


def _file(tmp_path, name, content=b"payload"):
    path = tmp_path / "src" / name
    path.parent.mkdir(exist_ok=True)
    path.write_bytes(content)
    return path


def _assert_no_table_preview(html, page):
    assert "<h2>Preview</h2>" not in html
    assert "data-pagedtable" not in html
    assert "pagedtable" not in page.preview
    assert page.preview == ""
    assert "Up to 100 rows" not in html
    assert 'id="dictionary"' not in html
    assert 'data-pin-view="dictionary"' not in html


@pytest.mark.parametrize(
    "x, type",
    [
        (FittedModel(), "joblib"),
        ({"a": 1, "b": [1, 2]}, "json"),
        ([1, 2, {"k": "v"}], "json"),
    ],
    ids=["joblib", "json-dict", "json-list"],
)
def test_object_pins_render_without_preview(tmp_path, monkeypatch, x, type):
    meta, html, page = _render(tmp_path, monkeypatch, x, type)
    _assert_no_table_preview(html, page)
    assert 'id="use-pin">Use this pin</h2>' in html
    assert meta.file in page.links  # the single data file is downloadable
    assert "Download metadata" in page.panels["metadata"]
    assert page.codes["pin-python"].endswith('board.pin_read("owner/thing")')


@pytest.mark.parametrize(
    "filename, content",
    [
        ("model.pkl", b"\x80\x04\x95\x00\x00"),
        ("archive.csv.gz", b"\x1f\x8b\x08\x00binary"),
        ("data.csv", b"id,value\n1,2\n"),
    ],
)
def test_single_file_pins_render_without_preview(
    tmp_path, monkeypatch, filename, content
):
    path = _file(tmp_path, filename, content)
    _, html, page = _render(
        tmp_path, monkeypatch, [path], "file", object_name=[path.name]
    )
    _assert_no_table_preview(html, page)
    assert quote(filename, safe="") in page.links
    assert "<h2>Download files</h2>" in html
    assert page.codes["pin-python"].endswith('board.pin_download("owner/thing")')
    assert page.codes["pin-r"].endswith('pin_download(board, "owner/thing")')
    assert "allow_pickle_read" not in html


def test_multi_file_pin_lists_every_file(tmp_path, monkeypatch):
    names = ["a.pkl", "b.bin", "c with space.txt"]
    paths = [_file(tmp_path, name) for name in names]
    _, html, page = _render(
        tmp_path, monkeypatch, paths, "file", object_name=[p.name for p in paths]
    )
    _assert_no_table_preview(html, page)
    for name in names:
        assert f'href="{quote(name, safe="")}" download' in html
        assert f"<span>{name}</span>" in html
    assert html.count('class="file-link"') == len(names)


def test_pandas_csv_pin_keeps_preview(tmp_path, monkeypatch):
    _, html, page = _render(tmp_path, monkeypatch, pd.DataFrame({"v": [1, 2]}), "csv")
    assert "<h2>Preview</h2>" in html
    assert [row["v"] for row in json.loads(page.preview)["data"]] == [1, 2]


def test_joblib_snippet_always_allows_pickle_and_warns(tmp_path, monkeypatch):
    _, html, page = _render(tmp_path, monkeypatch, FittedModel(), "joblib")
    python = page.codes["pin-python"]
    assert "allow_pickle_read=True" in python
    assert python.count(PICKLE_COMMENT) == 1
    # The comment sits directly before the read line.
    assert python.endswith(f'{PICKLE_COMMENT}\nboard.pin_read("owner/thing")')
    assert "pin-r" not in page.codes


def test_joblib_snippet_overrides_a_board_that_denies_pickles(tmp_path, monkeypatch):
    monkeypatch.setattr(dd, "_cli", lambda: pytest.fail("Unexpected CLI lookup"))
    out = tmp_path / "bundle"
    out.mkdir()
    connect = board_connect(
        server_url="https://connect.example.com",
        api_key="offline",
        cache=None,
        allow_pickle_read=False,
    )
    connect.prepare_pin_version(out, FittedModel(), "owner/m", type="joblib")
    html = (out / "index.html").read_text(encoding="utf-8")
    assert "allow_pickle_read=True" in html
    assert "allow_pickle_read=False" not in html


def test_non_joblib_snippets_keep_the_board_pickle_setting(tmp_path, monkeypatch):
    _, html, page = _render(tmp_path, monkeypatch, pd.DataFrame({"v": [1]}), "csv")
    assert "allow_pickle_read" not in html
    assert PICKLE_COMMENT not in html
    assert 'board_connect(auth = "envvar")' in page.codes["pin-r"]
    assert page.codes["pin-r"].endswith('pin_read(board, "owner/thing")')


@pytest.mark.parametrize("description", [None, ""])
def test_missing_description_renders_nothing(tmp_path, monkeypatch, description):
    _, html, _ = _render(tmp_path, monkeypatch, {"a": 1}, "json", description=description)
    assert "None" not in html
    assert 'class="description"' not in html


def test_description_renders_when_present(tmp_path, monkeypatch):
    _, html, _ = _render(
        tmp_path, monkeypatch, {"a": 1}, "json", description="About this pin"
    )
    assert '<p class="description">About this pin</p>' in html


def test_page_copy_names_a_pin_not_data(tmp_path, monkeypatch):
    _, html, _ = _render(tmp_path, monkeypatch, {"a": 1}, "json", name="owner/thing")
    assert "<title>owner/thing · Posit Connect Pin</title>" in html
    assert "Use this pin" in html
    assert "Files and metadata stay together in this pin." in html
    for old in ("Use this data", "Data pin", "Data and metadata stay together"):
        assert old not in html


def _facts(html):
    """The (label, value) pairs of the metadata rows, in page order."""
    return re.findall(r"<dt>(.*?)</dt><dd>(.*?)</dd>", html)


def test_metadata_rows_are_format_updated_hash_in_order(tmp_path, monkeypatch):
    created = datetime(2020, 1, 13, 23, 58, 59)
    meta, html, _ = _render(tmp_path, monkeypatch, {"a": 1}, "json", created=created)
    assert re.fullmatch(r"[0-9a-f]{16}", meta.pin_hash)
    assert _facts(html) == [
        ("Format", "json"),
        ("Last updated", "2020-01-13 23:58:59 UTC"),
        ("Content hash", meta.pin_hash),
    ]
    assert "Version" not in html


@pytest.mark.parametrize("missing", [None, ""])
def test_missing_hash_renders_no_hash_row(tmp_path, monkeypatch, missing):
    meta, _, _ = _render(tmp_path, monkeypatch, {"a": 1}, "json")
    meta = dataclasses.replace(meta, pin_hash=missing)
    out = tmp_path / "second"
    out.mkdir()
    _connect()._finalize_pin_version(out, {"a": 1}, "owner/thing", meta, True)
    html = (out / "index.html").read_text(encoding="utf-8")
    assert [label for label, _ in _facts(html)] == ["Format", "Last updated"]
    assert "Content hash" not in html
    assert "None" not in html
