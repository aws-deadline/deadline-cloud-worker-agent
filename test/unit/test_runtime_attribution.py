# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.

from __future__ import annotations

from deadline_worker_agent._runtime_attribution import (
    RuntimeAttribution,
    attribute_to_runtime,
    runtime_attribution,
)


def _tagged(exc: BaseException) -> BaseException:
    attribute_to_runtime(exc, runtime_kind="rust", session_id="session-1")
    return exc


class TestRuntimeAttribution:
    def test_tagged_exception_is_attributed(self) -> None:
        exc = _tagged(RuntimeError("native error"))

        assert runtime_attribution(exc) == RuntimeAttribution("rust", "session-1")

    def test_untagged_exception_is_not_attributed(self) -> None:
        assert runtime_attribution(RuntimeError("agent error")) is None

    def test_attribution_follows_explicit_cause(self) -> None:
        """An exception raised from a tagged one stays attributable."""
        try:
            try:
                raise _tagged(RuntimeError("native error"))
            except RuntimeError as inner:
                raise ValueError("wrapped") from inner
        except ValueError as outer:
            assert runtime_attribution(outer) == RuntimeAttribution("rust", "session-1")

    def test_attribution_follows_implicit_context(self) -> None:
        """An exception raised while handling a tagged one stays attributable."""
        try:
            try:
                raise _tagged(RuntimeError("native error"))
            except RuntimeError:
                raise ValueError("raised during handling")
        except ValueError as outer:
            assert runtime_attribution(outer) == RuntimeAttribution("rust", "session-1")

    def test_attribution_stops_at_suppressed_context(self) -> None:
        """``raise ... from None`` disowns the tagged exception, as in a traceback."""
        try:
            try:
                raise _tagged(RuntimeError("native error"))
            except RuntimeError:
                raise ValueError("unrelated") from None
        except ValueError as outer:
            assert runtime_attribution(outer) is None

    def test_nearest_attribution_wins(self) -> None:
        try:
            try:
                raise _tagged(RuntimeError("inner"))
            except RuntimeError as inner:
                outer = ValueError("outer")
                attribute_to_runtime(outer, runtime_kind="python", session_id="session-2")
                raise outer from inner
        except ValueError as caught:
            assert runtime_attribution(caught) == RuntimeAttribution("python", "session-2")

    def test_cyclic_cause_chain_terminates(self) -> None:
        first = RuntimeError("first")
        second = RuntimeError("second")
        first.__cause__ = second
        second.__cause__ = first

        assert runtime_attribution(first) is None
