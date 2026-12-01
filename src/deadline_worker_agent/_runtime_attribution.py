# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.

"""Attribution of exceptions to the session runtime they escaped from.

A leaf module (no package-internal imports) so both the runtime adapters
that tag exceptions and the agent entrypoint that reads the tag can import
it without joining the sessions/scheduler import cycle.
"""

from __future__ import annotations

from typing import NamedTuple, Optional

__all__ = ["RuntimeAttribution", "attribute_to_runtime", "runtime_attribution"]


class RuntimeAttribution(NamedTuple):
    """The session runtime an exception escaped from."""

    runtime_kind: str
    session_id: str


# Attribute set on exceptions that escape a runtime adapter method. Namespaced
# so it cannot collide with an exception class's own attributes.
_ATTRIBUTION_ATTR = "_deadline_runtime_attribution"


def attribute_to_runtime(exc: BaseException, *, runtime_kind: str, session_id: str) -> None:
    """Tags exc with the runtime kind and session it escaped from."""
    setattr(exc, _ATTRIBUTION_ATTR, RuntimeAttribution(runtime_kind, session_id))


def runtime_attribution(exc: BaseException) -> Optional[RuntimeAttribution]:
    """Returns the runtime attribution of exc, if it (or an exception it was
    raised from) escaped a runtime adapter method; None otherwise.

    Follows the same cause/context chain a traceback prints, so an exception
    that wraps a runtime error stays attributable to the runtime.
    """
    seen: set[int] = set()
    current: Optional[BaseException] = exc
    while current is not None and id(current) not in seen:
        seen.add(id(current))
        attribution = getattr(current, _ATTRIBUTION_ATTR, None)
        if isinstance(attribution, RuntimeAttribution):
            return attribution
        if current.__cause__ is not None:
            current = current.__cause__
        elif not current.__suppress_context__:
            current = current.__context__
        else:
            current = None
    return None
