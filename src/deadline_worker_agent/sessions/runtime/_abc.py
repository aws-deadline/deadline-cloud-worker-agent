# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.

from __future__ import annotations

from abc import ABC, abstractmethod
from datetime import timedelta
from functools import wraps
from pathlib import Path
from typing import TYPE_CHECKING, Any, Callable, ClassVar, Optional, TypeVar

from ..._runtime_attribution import attribute_to_runtime

if TYPE_CHECKING:
    from openjd.sessions import (
        ActionStatus,
        EnvironmentIdentifier,
        EnvironmentModel,
        PathMappingRule,
        StepScriptModel,
    )

    from ..._session_runtime_kind import SessionRuntimeKind

_F = TypeVar("_F", bound=Callable[..., Any])

RawEnvironment = dict[str, Any]
"""An Environment kept in its OpenJD wire form instead of a v2023_09 pydantic model.

Environment entities of jobs that declare the ENV_PARAMS extension arrive in this
form: the legacy pydantic model does not implement ENV_PARAMS, so the worker does
not parse them with it. Only the Rust session runtime accepts it.
"""


class SessionRuntimeCrashError(Exception):
    """A non-Exception error from a session runtime (e.g. a Rust panic crossing
    the PyO3 boundary as a BaseException) converted to a regular exception so
    the session's existing failure handling engages (report FAILED + cleanup)
    instead of the session thread dying silently."""


class ResolvedSymbolTableError(Exception):
    """The service served a resolvedSymbolTable this worker cannot parse.

    Raised rather than degrading to None because the resolved table is the only
    channel for step-scope EXPR `let` values: proceeding without it runs the
    action with those symbols simply undefined, and the operator sees a
    downstream "undefined symbol" failure that names the symbol rather than the
    malformed table. Raising fails the action at start with the real cause,
    through the same path as any other start-time exception.

    Deliberately not a SessionRuntimeCrashError: that class is reserved for
    BaseException escapes (e.g. a Rust panic) and emits a runtime-crash
    telemetry event, which would misattribute a bad service payload.

    The message must stay free of payload contents -- it is reported to the
    service as the action's fail message. Full detail goes to the agent log.
    """


class MissingResolvedSymbolTableError(ResolvedSymbolTableError):
    """The service sent a Step or Environment entity without a resolvedSymbolTable,
    and the Rust session runtime needs one for that action.

    openjd-sessions takes the full symbol table of every Environment it enters and
    every Task it runs, and builds no job-scope symbol (``Job.Name``, ``Param.*``,
    ``RawParam.*``) of its own but the path-mapped ``Param.*`` of a PATH or
    LIST[PATH] Job Parameter. The service sends one for every Step and
    Environment entity, so a missing one is a service fault, most likely a job
    created before it did. The message names the entity and carries no payload.
    """


def _attribute_to_adapter(exc: BaseException, adapter: Any) -> None:
    """Tags exc with the kind and session of the adapter it escaped from, if known."""
    if not isinstance(adapter, SessionRuntime):
        return
    kind = getattr(adapter, "kind", None)
    session_id = getattr(adapter, "session_id", None)
    if kind is None or session_id is None:
        return
    attribute_to_runtime(exc, runtime_kind=kind.value, session_id=session_id)


class EnvironmentParametersUnsupportedError(Exception):
    """The selected session runtime cannot enter an ENV_PARAMS environment.

    ENV_PARAMS (OpenJD RFC 0010) is implemented only by openjd-rs, so only the
    Rust session runtime can bind ``Env.Param.*`` / ``Env.RawParam.*`` values.
    On the Python runtime, the worker's Session raises this when asked to enter any
    Environment of a job that declares ENV_PARAMS, and the Python runtime
    raises it for an ENV_PARAMS Environment, before anything runs. The enter
    action fails with a clear cause instead of an "undefined symbol" error from
    the template.
    """


def convert_runtime_crashes(method: _F) -> _F:
    """Marks a runtime adapter method as the boundary between the agent and a
    session runtime.

    BaseException escapes are converted into SessionRuntimeCrashError. Regular
    Exceptions and interpreter control-flow exceptions (KeyboardInterrupt,
    SystemExit) propagate unchanged. Every escaping Exception, converted or
    not, is tagged with the adapter's runtime kind and session id (see
    ``_runtime_attribution.runtime_attribution``) so a crash that reaches the
    agent's top level can be attributed to the runtime and session it came
    from."""

    @wraps(method)
    def wrapper(*args: Any, **kwargs: Any) -> Any:
        try:
            return method(*args, **kwargs)
        except (KeyboardInterrupt, SystemExit):
            raise
        except Exception as e:
            _attribute_to_adapter(e, args[0] if args else None)
            raise
        except BaseException as e:
            crash = SessionRuntimeCrashError(f"session runtime crashed: {type(e).__name__}")
            _attribute_to_adapter(crash, args[0] if args else None)
            raise crash from e

    return wrapper  # type: ignore[return-value]


class SessionRuntime(ABC):
    """Abstract surface every session backend implements.

    Mirrors ``openjd.sessions.Session``'s public surface 1:1.
    """

    kind: ClassVar[SessionRuntimeKind]
    """The runtime this adapter implements. Set by each concrete adapter."""

    session_id: str
    """The session this runtime instance serves. Adapters set it first thing in
    ``__init__`` so a construction failure is attributable too."""

    @abstractmethod
    def enter_environment(
        self,
        *,
        environment: EnvironmentModel | RawEnvironment,
        identifier: Optional[EnvironmentIdentifier] = None,
        os_env_vars: Optional[dict[str, str]] = None,
        resolved_symbol_table_json: str | None = None,
        step_name: str | None = None,
        step_let_declarations: list[str] | None = None,
    ) -> EnvironmentIdentifier:
        """Enter an environment; returns its identifier.

        ``step_let_declarations`` carries the declaring step's template-scope
        ``let`` declarations for a step-scoped environment (None for job-scoped
        environments). A runtime that lifts the environment into a standalone
        document and re-decodes it uses them so references to those names
        resolve; a runtime that never lifts ignores them.

        ``environment`` is a ``RawEnvironment`` for jobs that declare ENV_PARAMS.
        Such an environment's effective parameter values arrive in
        ``resolved_symbol_table_json``, as ``Env.RawParam.<name>`` for every value
        and ``Env.Param.<name>`` for every value that is not a PATH or LIST[PATH].
        A runtime that cannot bind them raises EnvironmentParametersUnsupportedError.

        The Rust runtime requires ``resolved_symbol_table_json`` and raises
        MissingResolvedSymbolTableError, naming ``identifier`` (the Environment
        entity's ID), without it.
        """
        ...

    @abstractmethod
    def exit_environment(
        self,
        *,
        identifier: EnvironmentIdentifier,
        os_env_vars: Optional[dict[str, str]] = None,
        keep_session_running: bool = False,
        resolved_symbol_table_json: str | None = None,
    ) -> None:
        """Exit a previously entered environment."""
        ...

    @abstractmethod
    def run_task(
        self,
        *,
        step_script: StepScriptModel,
        task_parameter_values: dict[str, Any],
        os_env_vars: Optional[dict[str, str]] = None,
        log_task_banner: bool = True,
        step_name: str | None = None,
        resolved_symbol_table_json: str | None = None,
        step_id: str | None = None,
    ) -> None:
        """Run a task within the session's active environment(s).

        ``resolved_symbol_table_json`` is the authoritative source of
        step-scope EXPR ``let`` values (``StepTemplate.let``, RFC 0005 §3.6):
        the service resolves that scope and serves it in the table, which both
        runtimes seed as the base of their per-action symbol table. The Rust
        runtime requires it and raises MissingResolvedSymbolTableError, naming
        ``step_id``, the Step entity the table came from, without it.
        """
        ...

    @abstractmethod
    def _run_task_without_session_env(
        self,
        *,
        step_script: StepScriptModel,
        task_parameter_values: dict[str, Any],
        os_env_vars: Optional[dict[str, str]] = None,
        log_task_banner: bool = True,
        step_name: str | None = None,
    ) -> None:
        """Run a task without entering a session environment (attachment-sync path)."""
        ...

    @abstractmethod
    def extend_path_mapping_rules(self, rules: list[PathMappingRule]) -> None:
        """Add path mapping rules to the session mid-flight.

        The Rust runtime (v1) exposes this as a public API. The Python runtime
        (v0) lacks it, so the adapter encapsulates the direct attribute access.
        """
        ...

    @abstractmethod
    def cancel_action(
        self,
        *,
        time_limit: Optional[timedelta] = None,
        mark_action_failed: bool = False,
    ) -> None:
        """Cancel the currently running action (env enter/exit, run_task, etc.)."""
        ...

    @abstractmethod
    def cleanup(self) -> None:
        """Tear down the runtime and release any external resources."""
        ...

    @property
    @abstractmethod
    def working_directory(self) -> Path:
        """The session's working directory on disk."""
        ...

    @property
    @abstractmethod
    def action_status(self) -> Optional[ActionStatus]:
        """Status of the most recent action; ``None`` if no action has run yet."""
        ...
