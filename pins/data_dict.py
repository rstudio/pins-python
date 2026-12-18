"""Data dictionary discovery and Connect rendering."""

from __future__ import annotations

import base64
import hashlib
import os
import re
import shutil
import subprocess
import tempfile
from enum import Enum
from importlib.metadata import PackageNotFoundError, distribution
from pathlib import Path

import yaml

from pins._adaptors import DFAdaptor, create_adaptor
from pins.errors import PinsError

OPT_OUT = "To publish without a data dictionary, use `data_dict=None`."
AUTHORED_HINT = "Remove `metadata['data_dict']` or fix its YAML."


class DictionaryDiscovery(Enum):
    AUTO = "auto"


def _cli():
    bundled = None
    try:
        package = distribution("data-dict-yaml")
        for file in package.files or []:
            if file.name in ("data-dict", "data-dict.exe"):
                binary = package.locate_file(file)
                if binary.is_file():
                    bundled = binary
                    if os.access(binary, os.X_OK):
                        return str(binary)
                    break
    except PackageNotFoundError:
        pass

    repair_error = None
    if bundled is not None and os.name == "posix":
        try:
            bundled.chmod(bundled.stat().st_mode | 0o100)
        except OSError as error:
            repair_error = error
        if os.access(bundled, os.X_OK):
            return str(bundled)

    binary = shutil.which("data-dict")
    if binary:
        return binary

    if repair_error is not None:
        raise PinsError(
            f"The bundled data-dict CLI is not executable and its user "
            f"execute permission could not be added: {repair_error}. "
            "Install a working data-dict CLI on PATH."
        ) from repair_error
    if bundled is not None:
        raise PinsError(
            "The bundled data-dict CLI is not executable. "
            "Install a working data-dict CLI on PATH."
        )
    raise PinsError(
        "Data dictionary support requires the data-dict CLI. "
        "Install data-dict-yaml 0.0.3 or put data-dict on PATH."
    )


def _run(args):
    cli = _cli()
    try:
        version = (
            subprocess.run(
                [cli, "--version"],
                check=True,
                capture_output=True,
                text=True,
                timeout=5,
            )
            .stdout.strip()
            .split()
        )
        version = version[-1] if version else ""
        if version != "0.0.3":
            raise PinsError(
                f"Unsupported data-dict version {version or 'unknown'}; "
                "pins requires data-dict 0.0.3."
            )
        subprocess.run(
            [cli, *map(str, args)],
            check=True,
            capture_output=True,
            text=True,
            timeout=300,
        )
    except subprocess.CalledProcessError as error:
        raise PinsError(f"data-dict failed: {error.stderr.strip()}") from error
    except (OSError, subprocess.TimeoutExpired) as error:
        raise PinsError(f"Could not run data-dict: {error}") from error


def _parse(text):
    if not isinstance(text, str):
        raise PinsError("metadata['data_dict'] must contain YAML text.")
    try:
        document = yaml.safe_load(text)
    except yaml.YAMLError as error:
        raise PinsError(f"Invalid data dictionary YAML: {error}") from error
    if not isinstance(document, dict) or not isinstance(document.get("tables"), list):
        raise PinsError("A data dictionary must contain a tables list.")
    if not document["tables"] or any(
        not isinstance(table, dict) for table in document["tables"]
    ):
        raise PinsError("A data dictionary must contain at least one table mapping.")
    return document


def _parse_portable(text):
    document = _parse(text)
    if any("source" in table for table in document["tables"]):
        raise PinsError("Pin data dictionaries must omit table source fields.")
    return document


def _find_dictionary(x, *, upload):
    if upload:
        files = x if isinstance(x, (list, tuple)) else [x]
        folders = {Path(file).parent.resolve() for file in files}
        if len(folders) != 1:
            return None
        directory = folders.pop()
    else:
        # Only data frames discover the working-directory sidecar.
        if not isinstance(create_adaptor(x), DFAdaptor):
            return None
        directory = Path.cwd()
    path = directory / "data-dict.yaml"
    return path if path.is_file() else None


def _abort(message, hint=None, cause=None):
    """Raise a PinsError whose last line tells the user how to proceed."""
    raise PinsError(message if hint is None else f"{message}\n{hint}") from cause


def _validate(text, *, path, hint):
    """Parse portable YAML. Name the source file in the error, if there is one."""
    try:
        return _parse_portable(text)
    except PinsError as error:
        where = "" if path is None else f"{path}: "
        _abort(f"{where}{error}", hint, error)


def prepare_metadata(metadata, data_dict, x, *, upload=False):
    """Attach portable YAML without changing the caller's metadata.

    An error for a dictionary from a file ends with the OPT_OUT hint. An error
    for authored metadata["data_dict"] ends with AUTHORED_HINT.
    """
    authored = metadata is not None and "data_dict" in metadata
    if data_dict is DictionaryDiscovery.AUTO:
        data_dict = None if authored else _find_dictionary(x, upload=upload)
    if data_dict is None and not authored:
        return metadata
    if data_dict is not None and authored:
        _abort("Supply data_dict or metadata['data_dict'], not both.")
    result = dict(metadata or {})
    path = None
    if isinstance(data_dict, (str, Path)):
        path = Path(data_dict)
        try:
            result["data_dict"] = path.read_text(encoding="utf-8")
        except (OSError, UnicodeDecodeError) as error:
            _abort(f"Could not read data dictionary file {path}: {error}", OPT_OUT, error)
    elif data_dict is not None:
        _abort("data_dict must be None or a YAML file path.", OPT_OUT)
    hint = AUTHORED_HINT if path is None else OPT_OUT
    _validate(result["data_dict"], path=path, hint=hint)
    return result


def _secure_html(html, *, theme=False):
    head = re.search(r"<head\b[^>]*>", html, re.I)
    if head is None or "</head>" not in html:
        raise PinsError("data-dict produced HTML without a complete head element.")
    security = (Path(__file__).parent / "rsconnect/html/dictionary.js").read_text(
        encoding="utf-8"
    )
    integration = f"<script>{security}</script>"
    if theme:
        integration += (
            '<script src="theme.js"></script><style>#theme-toggle{display:none}</style>'
        )
    html = html.replace("</head>", integration + "</head>", 1)
    hashes = [
        "'sha256-"
        + base64.b64encode(hashlib.sha256(script.encode("utf-8")).digest()).decode(
            "ascii"
        )
        + "'"
        for script in re.findall(r"<script\b[^>]*>(.*?)</script\s*>", html, re.I | re.S)
    ]
    policy = (
        "script-src 'self' " + " ".join(hashes) + "; object-src 'none'; base-uri 'none'"
    )
    meta = '<meta http-equiv="Content-Security-Policy" content="' + policy + '">'
    return html[: head.end()] + meta + html[head.end() :]


def render(text, directory, files=(), *, filename="index.html"):
    """Render a self-contained index without bundling temporary YAML."""
    document = _parse_portable(text)
    index = Path(directory) / filename
    if index.exists() or index.is_symlink():
        raise PinsError(f"Generating a data dictionary would overwrite {filename}.")
    files = [files] if isinstance(files, str) else list(files)
    files = [file for file in files if Path(file).name != "data-dict.yaml"]
    if (
        len(files) == 1
        and Path(files[0]).suffix.lower() == ".parquet"
        and len(document["tables"]) == 1
    ):
        document["tables"][0]["source"] = {"parquet": files[0]}
        text = yaml.safe_dump(document, sort_keys=False)
    with tempfile.NamedTemporaryFile(
        mode="w", encoding="utf-8", suffix=".yaml", dir=directory, delete=False
    ) as temporary:
        dictionary = Path(temporary.name)
    try:
        dictionary.write_text(text, encoding="utf-8")
        _run(["render", dictionary, "-o", index])
        if not index.is_file():
            raise PinsError(f"data-dict did not produce {filename}.")
        html = _secure_html(
            index.read_text(encoding="utf-8"), theme=filename == "dictionary.html"
        )
        index.write_text(html, encoding="utf-8")
    except Exception:
        index.unlink(missing_ok=True)
        raise
    finally:
        dictionary.unlink(missing_ok=True)
