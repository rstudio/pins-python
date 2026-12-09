from __future__ import annotations

from pathlib import Path

import fsspec
import pandas as pd
import polars as pl
import pytest

from pins._adaptors import create_adaptor
from pins.config import PINS_ENV_DF_LIBRARY, PINS_ENV_INSECURE_READ
from pins.drivers import default_title, load_data, load_path, save_data
from pins.errors import PinsInsecureReadError
from pins.meta import MetaRaw
from pins.tests.helpers import rm_env


@pytest.fixture
def some_joblib(tmp_path: Path):
    import joblib

    p_obj = tmp_path / "some.joblib"
    joblib.dump({"a": 1}, p_obj)

    return p_obj


# default title ---------------------------------------------------------------


class ExC:
    class D:
        pass


@pytest.mark.parametrize(
    "obj, dst_title",
    [
        (pd.DataFrame({"x": [1, 2]}), "somename: a pinned 2 x 1 DataFrame"),
        (pd.DataFrame({"x": [1], "y": [2]}), "somename: a pinned 1 x 2 DataFrame"),
        (pl.DataFrame({"x": [1, 2]}), "somename: a pinned 2 x 1 DataFrame"),
        (ExC(), "somename: a pinned ExC object"),
        (ExC().D(), "somename: a pinned ExC.D object"),
        ([1, 2, 3], "somename: a pinned list object"),
    ],
)
def test_default_title(obj, dst_title):
    res = default_title(obj, "somename")
    assert res == dst_title


@pytest.mark.parametrize(
    "type_",
    [
        "csv",
        "arrow",
        "parquet",
        "joblib",
    ],
)
def test_driver_roundtrip(tmp_path: Path, type_):
    # TODO: I think this test highlights the challenge of getting the flow
    # between metadata, drivers, and the metafactory right.
    # There is the name of the data (relative to the pin directory), and the full
    # name of data in its temporary directory.
    import pandas as pd

    df = pd.DataFrame({"x": [1, 2, 3]})

    fname = "some_df"
    full_file = f"{fname}.{type_}"

    p_obj = tmp_path / fname
    res_fname = save_data(df, p_obj, type_)

    assert Path(res_fname).name == full_file

    meta = MetaRaw(full_file, type_, "my_pin")
    obj = load_data(meta, fsspec.filesystem("file"), tmp_path, allow_pickle_read=True)

    assert df.equals(obj)


@pytest.mark.parametrize("type_", ["csv", "arrow", "parquet"])
def test_driver_polars_roundtrip(tmp_path: Path, type_):
    df = pl.DataFrame({"x": [1, 2, 3], "y": ["a", None, "c"]})

    p_obj = tmp_path / "some_df"
    res_fname = save_data(df, p_obj, type_)

    meta = MetaRaw(Path(res_fname).name, type_, "my_pin")
    obj = load_data(meta, fsspec.filesystem("file"), tmp_path, df_library="polars")

    assert isinstance(obj, pl.DataFrame)
    assert df.equals(obj)


@pytest.mark.parametrize("type_", ["csv", "arrow", "parquet"])
def test_driver_df_library_env_var(tmp_path: Path, type_, monkeypatch):
    df = pd.DataFrame({"x": [1, 2, 3]})
    res_fname = save_data(df, tmp_path / "some_df", type_)
    meta = MetaRaw(Path(res_fname).name, type_, "my_pin")
    fs = fsspec.filesystem("file")

    monkeypatch.setenv(PINS_ENV_DF_LIBRARY, "polars")
    assert isinstance(load_data(meta, fs, tmp_path), pl.DataFrame)

    # an explicit value takes precedence over the env var
    assert isinstance(load_data(meta, fs, tmp_path, df_library="pandas"), pd.DataFrame)


def test_driver_df_library_invalid(tmp_path: Path):
    res_fname = save_data(pd.DataFrame({"x": [1]}), tmp_path / "some_df", "csv")
    meta = MetaRaw(Path(res_fname).name, "csv", "my_pin")

    with pytest.raises(ValueError, match="df_library must be one of"):
        load_data(meta, fsspec.filesystem("file"), tmp_path, df_library="spark")


def test_driver_polars_not_installed(tmp_path: Path, monkeypatch):
    import sys

    res_fname = save_data(pd.DataFrame({"x": [1]}), tmp_path / "some_df", "csv")
    meta = MetaRaw(Path(res_fname).name, "csv", "my_pin")

    monkeypatch.setitem(sys.modules, "polars", None)

    with pytest.raises(ModuleNotFoundError, match="pins\\[polars\\]"):
        load_data(meta, fsspec.filesystem("file"), tmp_path, df_library="polars")


@pytest.mark.parametrize("type_", ["csv", "arrow", "parquet"])
@pytest.mark.parametrize("src, dst", [("pandas", "polars"), ("polars", "pandas")])
def test_driver_cross_library_roundtrip(tmp_path: Path, type_, src, dst):
    import datetime as dt

    expected = pl.DataFrame(
        {
            "i": [1, 2, 3],
            "f": [1.5, None, 3.0],
            "s": ["a", None, "c"],
            "t": [dt.datetime(2024, 1, 1, 12), None, dt.datetime(2024, 1, 3)],
        }
    )
    if type_ == "csv":
        # csv does not store types, so datetimes come back as strings
        expected = expected.drop("t")

    obj = expected if src == "polars" else expected.to_pandas()
    res_fname = save_data(obj, tmp_path / "some_df", type_)

    meta = MetaRaw(Path(res_fname).name, type_, "my_pin")
    res = load_data(meta, fsspec.filesystem("file"), tmp_path, df_library=dst)

    if dst == "pandas":
        assert isinstance(res, pd.DataFrame)
        res = pl.from_pandas(res)
    else:
        assert isinstance(res, pl.DataFrame)

    assert res.equals(expected)


def test_polars_data_preview_matches_pandas():
    data = {"x": [1.5, 2.5, None], "y": ["a", "b", "c"]}
    pd_preview = create_adaptor(pd.DataFrame(data)).data_preview
    pl_preview = create_adaptor(pl.DataFrame(data)).data_preview

    assert pl_preview == pd_preview


@pytest.mark.parametrize(
    "type_",
    [
        "json",
    ],
)
def test_driver_roundtrip_json(tmp_path: Path, type_):
    df = {"x": [1, 2, 3]}

    fname = "some_df"
    full_file = f"{fname}.{type_}"

    p_obj = tmp_path / fname
    res_fname = save_data(df, p_obj, type_)

    assert Path(res_fname).name == full_file

    meta = MetaRaw(full_file, type_, "my_pin")
    obj = load_data(meta, fsspec.filesystem("file"), tmp_path, allow_pickle_read=True)

    assert df == obj


def test_driver_feather_write_error(tmp_path: Path):
    import pandas as pd

    df = pd.DataFrame({"x": [1, 2, 3]})

    fname = "some_df"

    p_obj = tmp_path / fname

    with pytest.raises(NotImplementedError) as exc_info:
        save_data(df, p_obj, "feather")

    assert '"feather" no longer supported.' in exc_info.value.args[0]


def test_driver_feather_read_backwards_compat(tmp_path: Path):
    import pandas as pd

    df = pd.DataFrame({"x": [1, 2, 3]})

    fname = "some_df"
    full_file = f"{fname}.feather"

    df.to_feather(tmp_path / full_file)

    obj = load_data(
        MetaRaw(full_file, "feather", "my_pin"), fsspec.filesystem("file"), tmp_path
    )

    assert df.equals(obj)


def test_driver_pickle_read_fail_explicit(some_joblib):
    meta = MetaRaw(some_joblib.name, "joblib", "my_pin")
    with pytest.raises(PinsInsecureReadError):
        load_data(
            meta, fsspec.filesystem("file"), some_joblib.parent, allow_pickle_read=False
        )


def test_driver_pickle_read_fail_default(some_joblib):
    meta = MetaRaw(some_joblib.name, "joblib", "my_pin")
    with rm_env(PINS_ENV_INSECURE_READ), pytest.raises(PinsInsecureReadError):
        load_data(
            meta, fsspec.filesystem("file"), some_joblib.parent, allow_pickle_read=False
        )


def test_driver_apply_suffix_false(tmp_path: Path):
    import pandas as pd

    df = pd.DataFrame({"x": [1, 2, 3]})

    fname = "some_df"
    type_ = "csv"

    p_obj = tmp_path / fname
    res_fname = save_data(df, p_obj, type_, apply_suffix=False)

    assert Path(res_fname).name == "some_df"


class TestSaveData:
    def test_accepts_pandas_df(self, tmp_path: Path):
        import pandas as pd

        df = pd.DataFrame({"x": [1, 2, 3]})
        result = save_data(df, tmp_path / "some_df", "csv")
        assert Path(result) == tmp_path / "some_df.csv"

    def test_accepts_adaptor(self, tmp_path: Path):
        import pandas as pd

        df = pd.DataFrame({"x": [1, 2, 3]})
        adaptor = create_adaptor(df)
        result = save_data(adaptor, tmp_path / "some_df", "csv")
        assert Path(result) == tmp_path / "some_df.csv"


class TestLoadFile:
    def test_str_file(self):
        class _MockMetaStrFile:
            file: str = "a"
            type: str = "csv"

        assert load_path(_MockMetaStrFile().file, None, _MockMetaStrFile().type) == "a"

    def test_table(self):
        class _MockMetaTable:
            file: str = "a"
            type: str = "table"

        assert load_path(_MockMetaTable().file, None, _MockMetaTable().type) == "data.csv"

    def test_version(self):
        class _MockMetaTable:
            file: str = "a"
            type: str = "csv"

        assert load_path(_MockMetaTable().file, "v1", _MockMetaTable().type) == "v1/a"
