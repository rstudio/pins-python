from importlib.resources import files as _files

sources = {
    "mtcars": _files("pins") / "data/mtcars.csv",
}


def __dir__():
    return list(sources)


def __getattr__(k):
    if k not in sources:
        raise AttributeError(f"module {__name__!r} has no attribute {k!r}")

    import pandas as pd

    return pd.read_csv(sources[k])
