# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.

from __future__ import annotations

from dataclasses import replace
from typing import Any

import pytest

from deadline_worker_agent._runtime_attribution import RuntimeAttribution, runtime_attribution
from deadline_worker_agent._session_runtime_kind import SessionRuntimeKind
from deadline_worker_agent.sessions.runtime import SessionRuntime, SessionRuntimeConfig
from deadline_worker_agent.sessions.runtime._abc import (
    SessionRuntimeCrashError,
    convert_runtime_crashes,
)


class TestSessionRuntimeABC:
    def test_session_runtime_is_abstract(self) -> None:
        with pytest.raises(TypeError, match="abstract"):
            SessionRuntime()  # type: ignore[abstract]

    @pytest.mark.parametrize(
        "missing_method",
        [
            "enter_environment",
            "exit_environment",
            "run_task",
            "_run_task_without_session_env",
            "cancel_action",
            "cleanup",
            "working_directory",
            "action_status",
        ],
    )
    def test_session_runtime_subclass_must_implement_all_methods(
        self, missing_method: str, stub_runtime_cls: type[SessionRuntime]
    ) -> None:
        """A subclass missing any single abstract cannot be instantiated."""
        namespace: dict[str, Any] = {
            k: v
            for k, v in stub_runtime_cls.__dict__.items()
            if k != missing_method and not k.startswith("__")
        }
        incomplete_cls = type("Incomplete", (SessionRuntime,), namespace)

        with pytest.raises(TypeError, match="abstract"):
            incomplete_cls()  # type: ignore[abstract]

    def test_session_runtime_complete_subclass_can_be_instantiated(
        self,
        runtime_config: SessionRuntimeConfig,
        stub_runtime_cls: type[SessionRuntime],
    ) -> None:
        instance = stub_runtime_cls(runtime_config)  # type: ignore[call-arg]
        assert isinstance(instance, SessionRuntime)


class _FakePanic(BaseException):
    """Stand-in for pyo3_runtime.PanicException (a BaseException subclass)."""


class TestConvertRuntimeCrashes:
    """Tests for the convert_runtime_crashes adapter-boundary decorator."""

    def test_converts_base_exception_to_crash_error(self) -> None:
        """A BaseException (e.g. a Rust panic) is converted, with the original
        preserved as the cause."""

        @convert_runtime_crashes
        def method() -> None:
            raise _FakePanic("panicked at 'index out of bounds'")

        with pytest.raises(SessionRuntimeCrashError, match="_FakePanic") as exc_info:
            method()
        assert isinstance(exc_info.value.__cause__, _FakePanic)

    @pytest.mark.parametrize(
        "exc",
        [
            pytest.param(ValueError("regular error"), id="exception"),
            pytest.param(KeyboardInterrupt(), id="keyboard_interrupt"),
            pytest.param(SystemExit(1), id="system_exit"),
        ],
    )
    def test_other_exceptions_propagate_unchanged(self, exc: BaseException) -> None:
        """Regular Exceptions and interpreter control-flow exceptions are untouched."""

        @convert_runtime_crashes
        def method() -> None:
            raise exc

        with pytest.raises(type(exc)) as exc_info:
            method()
        assert exc_info.value is exc

    def test_return_value_passes_through(self) -> None:
        @convert_runtime_crashes
        def method() -> str:
            return "ok"

        assert method() == "ok"

    def test_plain_function_escapes_are_not_attributed(self) -> None:
        """Without an adapter instance there is nothing to attribute to."""

        @convert_runtime_crashes
        def method() -> None:
            raise ValueError("regular error")

        with pytest.raises(ValueError) as exc_info:
            method()
        assert runtime_attribution(exc_info.value) is None


class TestRuntimeErrorAttribution:
    """Exceptions escaping a decorated adapter method carry the adapter's
    runtime kind and session id."""

    @pytest.fixture
    def adapter_cls(self, stub_runtime_cls: type[SessionRuntime]) -> type[SessionRuntime]:
        class _Adapter(stub_runtime_cls):  # type: ignore[valid-type,misc]
            kind = SessionRuntimeKind.RUST

            @convert_runtime_crashes
            def __init__(self, config: SessionRuntimeConfig) -> None:
                self.session_id = config.session_id
                if config.spec_revision != "2023-09":
                    raise ValueError("unsupported revision")

            @convert_runtime_crashes
            def cancel_action(self, **kwargs: Any) -> None:
                raise RuntimeError("cannot cancel")

            @convert_runtime_crashes
            def cleanup(self) -> None:
                raise _FakePanic("panicked in cleanup")

        return _Adapter

    def test_exception_is_attributed_to_adapter(
        self, adapter_cls: type[SessionRuntime], runtime_config: SessionRuntimeConfig
    ) -> None:
        adapter = adapter_cls(runtime_config)  # type: ignore[call-arg]

        with pytest.raises(RuntimeError) as exc_info:
            adapter.cancel_action()

        assert runtime_attribution(exc_info.value) == RuntimeAttribution("rust", "session-1")

    def test_converted_crash_is_attributed_to_adapter(
        self, adapter_cls: type[SessionRuntime], runtime_config: SessionRuntimeConfig
    ) -> None:
        adapter = adapter_cls(runtime_config)  # type: ignore[call-arg]

        with pytest.raises(SessionRuntimeCrashError) as exc_info:
            adapter.cleanup()

        assert runtime_attribution(exc_info.value) == RuntimeAttribution("rust", "session-1")

    def test_construction_failure_is_attributed_to_adapter(
        self, adapter_cls: type[SessionRuntime], runtime_config: SessionRuntimeConfig
    ) -> None:
        """session_id is set before anything in __init__ can fail, so even a
        construction failure names its session."""
        config = replace(runtime_config, spec_revision="9999-99")

        with pytest.raises(ValueError) as exc_info:
            adapter_cls(config)  # type: ignore[call-arg]

        assert runtime_attribution(exc_info.value) == RuntimeAttribution("rust", "session-1")

    def test_adapter_without_identity_is_not_attributed(
        self, stub_runtime_cls: type[SessionRuntime], runtime_config: SessionRuntimeConfig
    ) -> None:
        """An adapter that never set kind/session_id raises unchanged, untagged."""

        class _Anonymous(stub_runtime_cls):  # type: ignore[valid-type,misc]
            @convert_runtime_crashes
            def cleanup(self) -> None:
                raise RuntimeError("boom")

        with pytest.raises(RuntimeError) as exc_info:
            _Anonymous(runtime_config).cleanup()  # type: ignore[call-arg]

        assert runtime_attribution(exc_info.value) is None
