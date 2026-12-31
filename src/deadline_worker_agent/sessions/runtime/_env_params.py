# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.

"""ENV_PARAMS (OpenJD RFC 0010) values carried in a resolved symbol table.

The service sends the effective environment parameter values that a Step
supplies to a Job Environment inside that environment entity's
``resolvedSymbolTable``: ``Env.RawParam.<name>`` for every value and
``Env.Param.<name>`` for every value that is not a PATH or LIST[PATH] (PATH
values unmapped). openjd-sessions takes them from that symbol table itself and
binds ``Env.Param.<name>`` of a PATH value path-mapped, so the Rust runtime
passes the symbol table to it unchanged. This module only detects the entries.

Pure Python on purpose: the Python session runtime uses it to detect (and
refuse) ENV_PARAMS environments, and must not load the native extension at
import time (see test_import_purity.py).
"""

from __future__ import annotations

import json
from typing import Any

__all__ = [
    "ENV_PARAM_PREFIX",
    "ENV_RAW_PARAM_PREFIX",
    "RUST_RUNTIME_REMEDY",
    "has_env_params",
]

ENV_PARAM_PREFIX = "Env.Param."
ENV_RAW_PARAM_PREFIX = "Env.RawParam."

RUST_RUNTIME_REMEDY = (
    'Set session_runtime = "rust" in the [worker] section of worker.toml, '
    "or run the worker with --session-runtime rust."
)
"""What an operator does when the Python session runtime refuses an ENV_PARAMS job."""


def _entries(json_str: str | None) -> list[dict[str, Any]] | None:
    """Return the symbol table's entries, or None if the text is not a well-formed entry list.

    A malformed symbol table is not reported here. The caller passes it through
    unchanged, so the existing resolvedSymbolTable parse reports it the same way
    as for any other job.
    """
    if json_str is None:
        return None
    try:
        data = json.loads(json_str)
    except ValueError:
        return None
    if not isinstance(data, list) or not all(
        isinstance(entry, dict) and isinstance(entry.get("name"), str) for entry in data
    ):
        return None
    return data


def has_env_params(json_str: str | None) -> bool:
    """True when the symbol table carries an ``Env.Param.*`` or ``Env.RawParam.*`` entry."""
    entries = _entries(json_str)
    return entries is not None and any(
        entry["name"].startswith((ENV_PARAM_PREFIX, ENV_RAW_PARAM_PREFIX)) for entry in entries
    )
