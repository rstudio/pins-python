from __future__ import annotations

import json
from abc import abstractmethod
from typing import TYPE_CHECKING, Any, ClassVar, overload

from databackend import AbstractBackend
from typing_extensions import TypeAlias

if TYPE_CHECKING:
    import pandas as pd
    import polars as pl

    PandasDataFrame: TypeAlias = pd.DataFrame
    PolarsDataFrame: TypeAlias = pl.DataFrame
    DataFrame: TypeAlias = "PandasDataFrame | PolarsDataFrame"


class AbstractPandasFrame(AbstractBackend):
    _backends = [("pandas", "DataFrame")]


class AbstractPolarsFrame(AbstractBackend):
    _backends = [("polars", "DataFrame")]


AbstractDF: TypeAlias = "AbstractPandasFrame | AbstractPolarsFrame"


class Adaptor:
    def __init__(self, data: Any) -> None:
        self._d = data

    def write_json(self, file: str) -> None:
        with open(file, "w") as f:
            f.write(self.to_json())

    def to_json(self) -> str:
        import json

        return json.dumps(self._d)

    def write_joblib(self, file: str) -> None:
        import joblib

        joblib.dump(self._d, file)

    def write_csv(self, file: str) -> None:
        msg = f"Writing to CSV is not supported for {type(self._d)}"
        raise NotImplementedError(msg)

    def write_parquet(self, file: str) -> None:
        msg = f"Writing to Parquet is not supported for {type(self._d)}"
        raise NotImplementedError(msg)

    def write_feather(self, file: str) -> None:
        msg = f"Writing to Feather is not supported for {type(self._d)}"
        raise NotImplementedError(msg)

    @property
    def data_preview(self) -> str:
        # note that the R library uses jsonlite::toJSON
        import json

        # TODO(compat): set display none in index.html
        return json.dumps({})

    def default_title(self, name: str) -> str:
        # TODO(compat): title says CSV rather than data.frame
        # see https://github.com/machow/pins-python/issues/5
        return f"{name}: a pinned {self._obj_name}"

    @property
    def _obj_name(self) -> str:
        return f"{type(self._d).__qualname__} object"


class DFAdaptor(Adaptor):
    def __init__(self, data: DataFrame) -> None:
        super().__init__(data)

    @property
    def df_type(self) -> str:
        # Consider over-riding this for specialized dataframes
        return "DataFrame"

    @property
    @abstractmethod
    def columns(self) -> list[Any]: ...

    @property
    @abstractmethod
    def shape(self) -> tuple[int, int]: ...

    @abstractmethod
    def head(self, n: int) -> DFAdaptor: ...

    @property
    def data_preview(self) -> str:
        # TODO(compat) is 100 hard-coded?
        # Note that we go df -> json -> dict, to take advantage of type conversions in the dataframe library
        data: list[dict[Any, Any]] = json.loads(self.head(100).to_json())
        columns = [
            {"name": [col], "label": [col], "align": ["left"], "type": [""]}
            for col in self.columns
        ]

        # this reproduces R pins behavior, by omitting entries that would be null
        data_no_nulls = [{k: v for k, v in row.items() if v is not None} for row in data]

        return json.dumps({"data": data_no_nulls, "columns": columns})

    @property
    def _obj_name(self) -> str:
        row, col = self.shape
        return f"{row} x {col} {self.df_type}"


class PandasAdaptor(DFAdaptor):
    _d: ClassVar[PandasDataFrame]

    def __init__(self, data: AbstractPandasFrame) -> None:
        super().__init__(data)

    @property
    def columns(self) -> list[Any]:
        return self._d.columns.tolist()

    @property
    def shape(self) -> tuple[int, int]:
        return self._d.shape

    def head(self, n: int) -> PandasAdaptor:
        return PandasAdaptor(self._d.head(n))

    def to_json(self) -> str:
        return self._d.to_json(orient="records")

    def write_csv(self, file: str) -> None:
        self._d.to_csv(file, index=False)

    def write_parquet(self, file: str) -> None:
        self._d.to_parquet(file)

    def write_feather(self, file: str) -> None:
        self._d.to_feather(file)


class PolarsAdaptor(DFAdaptor):
    _d: ClassVar[PolarsDataFrame]

    def __init__(self, data: AbstractPolarsFrame) -> None:
        super().__init__(data)

    @property
    def columns(self) -> list[Any]:
        return self._d.columns

    @property
    def shape(self) -> tuple[int, int]:
        return self._d.shape

    def head(self, n: int) -> PolarsAdaptor:
        return PolarsAdaptor(self._d.head(n))

    def to_json(self) -> str:
        return self._d.write_json()

    def write_csv(self, file: str) -> None:
        self._d.write_csv(file)

    def write_parquet(self, file: str) -> None:
        self._d.write_parquet(file)

    def write_feather(self, file: str) -> None:
        # uses Arrow string_view, so readers need pyarrow>=16 or a recent R arrow
        self._d.write_ipc(file)


@overload
def create_adaptor(obj: DataFrame) -> DFAdaptor: ...
@overload
def create_adaptor(obj: Any) -> Adaptor: ...
def create_adaptor(obj: Any | DataFrame) -> Adaptor | DFAdaptor:
    if isinstance(obj, AbstractPandasFrame):
        return PandasAdaptor(obj)
    elif isinstance(obj, AbstractPolarsFrame):
        return PolarsAdaptor(obj)
    elif isinstance(obj, Adaptor):
        return obj
    else:
        return Adaptor(obj)
