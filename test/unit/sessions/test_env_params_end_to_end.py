# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.

"""End-to-end coverage for ENV_PARAMS (OpenJD RFC 0010) environments.

This drives the worker's real chain for entering and exiting a parameterized
Job Environment --

    BatchGetJobEntity payload (per-Step environment entity)
      -> EnvironmentDetails.from_boto     (real; keeps the wire-form dict)
      -> EnterEnvironmentAction.start     (real action)
      -> Session.enter_environment        (stood in for; see _EnvOnlySession)
      -> RustSessionRuntime               (real adapter)
      -> openjd.sessions._v1.Session      (real Rust session, real subprocess)

-- and asserts on the files the environment's actions wrote. The payload carries
the Step's effective values in the entity's ``resolvedSymbolTable``:
``Env.RawParam.<name>`` for every value and ``Env.Param.<name>`` for every
value that is not a PATH or LIST[PATH]. The worker passes the symbol table to
the session unchanged, and the session binds ``Env.Param.<name>`` of a PATH value
path-mapped.
"""

from __future__ import annotations

import dataclasses
import json
import os
import shlex
import time
import uuid
from pathlib import Path
from typing import Any, cast
from unittest.mock import Mock

import pytest
from openjd.model import ParameterValue, ParameterValueType
from openjd.sessions import ActionState, PathFormat, PathMappingRule
from openjd.sessions._v1 import SessionRuntimeError

from deadline_worker_agent.api_models import EnvironmentDetailsData
from deadline_worker_agent.sessions.actions.enter_env import EnterEnvironmentAction
from deadline_worker_agent.sessions.actions.exit_env import ExitEnvironmentAction
from deadline_worker_agent.sessions.actions.run_step_task import RunStepTaskAction
from deadline_worker_agent.sessions.job_entities.environment_details import EnvironmentDetails
from deadline_worker_agent.sessions.job_entities.step_details import StepDetails
from deadline_worker_agent.sessions.runtime import (
    EnvironmentParametersUnsupportedError,
    MissingResolvedSymbolTableError,
    SessionRuntime,
    SessionRuntimeConfig,
)
from deadline_worker_agent.sessions.runtime.python import PythonSessionRuntime
from deadline_worker_agent.sessions.runtime.rust import RustSessionRuntime

pytestmark = pytest.mark.skipif(os.name != "posix", reason="the actions run bash")

_ACTION_TIMEOUT = 30.0
_JOB_ID = "job-" + "1" * 32
_STEP_ID = "step-" + "2" * 32
# The forms the service sends for an Environment with parameters: one entity per
# Step, whether a Job Template's own Environment or a Queue Environment.
_ENV_ID = f"JOB:{_JOB_ID}:job@{_STEP_ID}:Tool"
_QUEUE_ENV_ID = f"JOB:{_JOB_ID}:queueenv-{'3' * 32}@{_STEP_ID}:Tool"


class _EnvOnlySession:
    """Stands in for ``deadline_worker_agent.sessions.Session``.

    Its enter/exit methods forward to the runtime (pinned separately by
    test_session.py), so this reproduces that one hop and lets the real runtime
    and the real openjd session do the work.
    """

    def __init__(self, runtime: SessionRuntime, *, exit_table: str | None = None) -> None:
        self._runtime = runtime
        self._session_env_id: str | None = None
        self._enter_table: str | None = None
        self._exit_table = exit_table

    def enter_environment(
        self, *, job_env_id: str, resolved_symbol_table_json: str | None = None, **kwargs: Any
    ) -> None:
        self._session_env_id = self._runtime.enter_environment(
            identifier=job_env_id, resolved_symbol_table_json=resolved_symbol_table_json, **kwargs
        )
        self._enter_table = resolved_symbol_table_json

    def exit_environment(
        self, *, job_env_id: str, resolved_symbol_table_json: str | None = None, **kwargs: Any
    ) -> None:
        # As Session.exit_environment: the exit action's own symbol table, else
        # the enter-time one. ``exit_table`` stands in for the exit action's
        # symbol table.
        assert self._session_env_id is not None
        table = self._exit_table or resolved_symbol_table_json or self._enter_table
        self._runtime.exit_environment(
            identifier=self._session_env_id, resolved_symbol_table_json=table, **kwargs
        )


def _write(path: Path, text: str) -> dict[str, Any]:
    return {
        "command": "bash",
        "args": ["-c", f"printf %s {shlex.quote(text)} > {shlex.quote(str(path))}"],
    }


def _details(
    out: Path,
    *,
    table: list[dict[str, Any]],
    env_id: str = _ENV_ID,
    with_definitions: bool = True,
) -> EnvironmentDetails:
    """The per-Step environment entity for Environment ``Tool``.

    The service strips ``envParameterDefinitions`` (and the other keys only job
    creation reads) from the entity body; ``with_definitions=False`` sends it so.
    """
    template = {
        "name": "Tool",
        "envParameterDefinitions": [
            {"name": "Flavor", "type": "STRING"},
            {"name": "Count", "type": "INT"},
            {"name": "Dir", "type": "PATH"},
            {"name": "Dirs", "type": "LIST[PATH]"},
        ],
        "variables": {"TOOL_FLAVOR": "{{Env.Param.Flavor}}", "TOOL_COUNT": "{{Env.Param.Count}}"},
        "script": {
            "actions": {
                "onEnter": _write(
                    out / "enter.txt",
                    "{{Env.Param.Flavor}}:{{Env.Param.Count}}:{{Env.Param.Dir}}:"
                    '{{Env.RawParam.Dir}}:{{Job.Name}}:{{Env.Param.Dirs.join(",")}}:'
                    '{{Env.RawParam.Dirs.join(",")}}:{{Env.RawParam.Count}}',
                ),
                "onExit": _write(out / "exit.txt", "{{Env.Param.Flavor}}:{{Env.Param.Count}}"),
            }
        },
    }
    if not with_definitions:
        del template["envParameterDefinitions"]
    payload: EnvironmentDetailsData = {
        "jobId": _JOB_ID,
        "environmentId": env_id,
        "schemaVersion": "jobtemplate-2023-09",
        "template": template,
        "extensions": ["ENV_PARAMS", "EXPR"],
        "resolvedSymbolTable": json.dumps(table),
    }
    return EnvironmentDetails.from_boto(payload)


# The form the service sends, which openjd-model's
# EnvironmentParameterValues.environment_symbol_table also writes: Env.RawParam
# for every value, Env.Param for every value but a PATH or LIST[PATH], which is
# a string or list[string] under Env.RawParam only.
_TABLE: list[dict[str, Any]] = [
    {"name": "Env.Param.Count", "type": "int", "value": "2"},
    {"name": "Env.Param.Flavor", "type": "string", "value": "red"},
    {"name": "Env.RawParam.Count", "type": "int", "value": "2"},
    {"name": "Env.RawParam.Dir", "type": "string", "value": "/mnt/src/tools"},
    {"name": "Env.RawParam.Dirs", "type": "list[string]", "value": ["/mnt/src/a", "/other/b"]},
    {"name": "Env.RawParam.Flavor", "type": "string", "value": "red"},
    {"name": "Job.Name", "type": "string", "value": "env_params_check"},
]
_ENTERED = (
    "red:2:/local/dst/tools:/mnt/src/tools:env_params_check:/local/dst/a,/other/b:"
    "/mnt/src/a,/other/b:2"
)


def _config(session_root: Path, extensions: tuple[str, ...]) -> SessionRuntimeConfig:
    session_root.mkdir(parents=True, exist_ok=True)
    return SessionRuntimeConfig(
        session_id=f"session-{uuid.uuid4().hex}",
        job_parameter_values={},
        path_mapping_rules=[
            PathMappingRule(
                source_path_format=PathFormat.POSIX,
                source_path=Path("/mnt/src"),
                destination_path=Path("/local/dst"),
            )
        ],
        retain_working_dir=False,
        user=None,
        action_callback=lambda session_id, status: None,
        os_env_vars=None,
        session_root_directory=session_root,
        supported_extensions=extensions,
    )


def _wait(runtime: SessionRuntime) -> ActionState:
    deadline = time.monotonic() + _ACTION_TIMEOUT
    while True:
        status = runtime.action_status
        if status is not None and status.state != ActionState.RUNNING:
            return status.state
        if time.monotonic() > deadline:
            pytest.fail(f"action did not finish within {_ACTION_TIMEOUT}s (last status: {status})")
        time.sleep(0.05)


class TestEnvParamsEndToEnd:
    @pytest.mark.parametrize(
        ("env_id", "with_definitions"),
        [
            pytest.param(_ENV_ID, True, id="job-environment"),
            pytest.param(_ENV_ID, False, id="job-environment-as-served"),
            pytest.param(_QUEUE_ENV_ID, False, id="queue-environment-as-served"),
        ],
    )
    def test_rust_runtime_binds_env_params_on_enter_and_exit(
        self, tmp_path: Path, env_id: str, with_definitions: bool
    ) -> None:
        """Env.Param.* resolves from the served symbol table in onEnter (PATH and each
        LIST[PATH] element mapped, RawParam unmapped) and again in onExit,
        without the exit action carrying the values: the session keeps them
        from enter. A Queue Environment's
        values arrive the same way, and the body the service sends, without
        its parameter definitions, enters the same."""
        out = tmp_path / "out"
        out.mkdir()
        details = _details(out, table=_TABLE, env_id=env_id, with_definitions=with_definitions)
        assert isinstance(details.environment, dict)

        runtime = RustSessionRuntime(_config(tmp_path / "sessions", ("ENV_PARAMS", "EXPR")))
        # Typed as Any: it stands in for the real Session (see _EnvOnlySession).
        session: Any = _EnvOnlySession(runtime)
        try:
            EnterEnvironmentAction(id="sessionaction-1", job_env_id=env_id, details=details).start(
                session=session,
                executor=Mock(),  # type: ignore[arg-type]
            )
            assert _wait(runtime) == ActionState.SUCCESS
            assert (out / "enter.txt").read_text() == _ENTERED

            ExitEnvironmentAction(id="sessionaction-2", environment_id=env_id).start(
                session=session,
                executor=Mock(),  # type: ignore[arg-type]
            )
            assert _wait(runtime) == ActionState.SUCCESS
            assert (out / "exit.txt").read_text() == "red:2"
        finally:
            runtime.cleanup()

    @pytest.mark.parametrize(
        "exit_entries",
        [
            pytest.param(None, id="enter-symbol-table"),
            pytest.param([_TABLE[-1]], id="no-env-params"),
            pytest.param(
                [
                    {"name": "Env.Param.Flavor", "type": "string", "value": "blue"},
                    {"name": "Env.RawParam.Flavor", "type": "string", "value": "blue"},
                    _TABLE[-1],
                ],
                id="other-values",
            ),
            # An exit symbol table the worker can't parse falls back to the enter
            # symbol table.
            pytest.param("{not json", id="unparseable"),
        ],
    )
    def test_exit_binds_the_values_from_enter(
        self, tmp_path: Path, exit_entries: list[dict[str, Any]] | str | None
    ) -> None:
        """onExit sees the values given on enter, whatever the exit symbol table carries."""
        out = tmp_path / "out"
        out.mkdir()
        runtime = RustSessionRuntime(_config(tmp_path / "sessions", ("ENV_PARAMS", "EXPR")))
        session: Any = _EnvOnlySession(
            runtime,
            exit_table=(
                exit_entries
                if exit_entries is None or isinstance(exit_entries, str)
                else json.dumps(exit_entries)
            ),
        )
        try:
            EnterEnvironmentAction(
                id="sessionaction-1", job_env_id=_ENV_ID, details=_details(out, table=_TABLE)
            ).start(session=session, executor=Mock())  # type: ignore[arg-type]
            assert _wait(runtime) == ActionState.SUCCESS
            ExitEnvironmentAction(id="sessionaction-2", environment_id=_ENV_ID).start(
                session=session,
                executor=Mock(),  # type: ignore[arg-type]
            )
            assert _wait(runtime) == ActionState.SUCCESS
            assert (out / "exit.txt").read_text() == "red:2"
        finally:
            runtime.cleanup()

    @pytest.mark.parametrize(
        ("removed", "added", "message"),
        [
            pytest.param(
                {"Env.Param.Count", "Env.RawParam.Count"},
                [
                    {"name": "Env.Param.Count", "type": "int", "value": "two"},
                    {"name": "Env.RawParam.Count", "type": "int", "value": "two"},
                ],
                "'Env.RawParam.Count': Cannot convert 'two' to int: invalid digit found in string.",
                id="value-not-of-its-type",
            ),
            pytest.param(
                # The form an earlier service sent: a PATH value as Env.Param typed
                # path, which only the session may map.
                set(),
                [{"name": "Env.Param.Dir", "type": "path", "value": "/mnt/src/tools"}],
                "'Env.Param.Dir' has type 'path'; a PATH or LIST[PATH] value is sent only as "
                "'Env.RawParam.Dir', a string or a list[string], and the Session path-maps it.",
                id="param-typed-path",
            ),
            pytest.param(
                set(),
                [{"name": "Env.Param.Dirs", "type": "list[path]", "value": ["/mnt/src/a"]}],
                "'Env.Param.Dirs' has type 'list[path]'; a PATH or LIST[PATH] value is sent "
                "only as 'Env.RawParam.Dirs', a string or a list[string], and the Session "
                "path-maps it.",
                id="param-typed-list-path",
            ),
            pytest.param(
                {"Env.Param.Count"},
                [],
                "'Env.RawParam.Count' has type 'int' and there is no 'Env.Param.Count'; only a "
                "PATH value (a string) or a LIST[PATH] value (a list[string]) is sent without "
                "its Env.Param name.",
                id="non-path-raw-only",
            ),
            pytest.param(
                # The form an earlier service sent: Env.Param only.
                {"Env.RawParam.Count"},
                [],
                "'Env.Param.Count' has no 'Env.RawParam.Count'.",
                id="param-without-raw",
            ),
        ],
    )
    def test_rust_runtime_refuses_values_the_session_cannot_bind(
        self, tmp_path: Path, removed: set[str], added: list[dict[str, Any]], message: str
    ) -> None:
        """A value the session cannot bind fails the enter with the session's message
        before anything runs."""
        out = tmp_path / "out"
        out.mkdir()
        table = [entry for entry in _TABLE if entry["name"] not in removed] + added
        runtime = RustSessionRuntime(_config(tmp_path / "sessions", ("ENV_PARAMS", "EXPR")))
        try:
            with pytest.raises(SessionRuntimeError) as excinfo:
                EnterEnvironmentAction(
                    id="sessionaction-1", job_env_id=_ENV_ID, details=_details(out, table=table)
                ).start(
                    session=cast(Any, _EnvOnlySession(runtime)),
                    executor=Mock(),  # type: ignore[arg-type]
                )
            assert str(excinfo.value) == (
                "Environment 'Tool': invalid Environment parameter values: " + message
            )
            assert not (out / "enter.txt").exists()
        finally:
            runtime.cleanup()

    def test_python_runtime_refuses_env_params_environment(self, tmp_path: Path) -> None:
        """The legacy runtime has no ENV_PARAMS; it fails before running anything."""
        out = tmp_path / "out"
        out.mkdir()
        details = _details(out, table=_TABLE)

        runtime = PythonSessionRuntime(_config(tmp_path / "sessions", ("ENV_PARAMS", "EXPR")))
        try:
            with pytest.raises(
                EnvironmentParametersUnsupportedError,
                match="Environment 'Tool' belongs to a job that uses the ENV_PARAMS extension",
            ):
                EnterEnvironmentAction(
                    id="sessionaction-1", job_env_id=_ENV_ID, details=details
                ).start(
                    session=cast(Any, _EnvOnlySession(runtime)),
                    executor=Mock(),  # type: ignore[arg-type]
                )
            assert not (out / "enter.txt").exists()
        finally:
            runtime.cleanup()


def _config_with_rules(
    session_root: Path, rules: list[PathMappingRule], callback: Any = None
) -> SessionRuntimeConfig:
    config = _config(session_root, ("ENV_PARAMS", "EXPR"))
    changes: dict[str, Any] = {"path_mapping_rules": rules}
    if callback is not None:
        changes["action_callback"] = callback
    return dataclasses.replace(config, **changes)


def _rule(source: str, destination: str) -> PathMappingRule:
    return PathMappingRule(
        source_path_format=PathFormat.POSIX,
        source_path=Path(source),
        destination_path=Path(destination),
    )


class TestRustRuntimePathMappingRules:
    """Path mapping rules the Rust session validates and orders, as the worker sees them."""

    def test_invalid_rule_at_construction_is_refused(self, tmp_path: Path) -> None:
        """The session refuses a relative source path; the scheduler fails that
        session's actions with the message."""
        with pytest.raises(SessionRuntimeError, match="must be an absolute POSIX path"):
            RustSessionRuntime(
                _config_with_rules(tmp_path / "sessions", [_rule("relative/src", "/local/dst")])
            )

    def test_invalid_added_rule_is_refused_and_keeps_the_rules(self, tmp_path: Path) -> None:
        """A bad job attachment rule fails the action with the message, and the
        session keeps mapping with the rules it had."""
        out = tmp_path / "out"
        out.mkdir()
        runtime = RustSessionRuntime(
            _config_with_rules(tmp_path / "sessions", [_rule("/mnt/src", "/local/dst")])
        )
        session: Any = _EnvOnlySession(runtime)
        try:
            with pytest.raises(
                SessionRuntimeError, match="path mapping rule 1: source_path 'relative'"
            ):
                runtime.extend_path_mapping_rules([_rule("relative", "/local/ja")])
            EnterEnvironmentAction(
                id="sessionaction-1", job_env_id=_ENV_ID, details=_details(out, table=_TABLE)
            ).start(session=session, executor=Mock())  # type: ignore[arg-type]
            assert _wait(runtime) == ActionState.SUCCESS
            assert (out / "enter.txt").read_text().split(":")[2] == "/local/dst/tools"
        finally:
            runtime.cleanup()

    def test_added_rule_for_the_same_location_wins(self, tmp_path: Path) -> None:
        """Between rules for the same source path the last one given applies, so a
        job attachment rule added after the storage profile rules overrides them.
        A PATH environment parameter shows it."""
        out = tmp_path / "out"
        out.mkdir()
        runtime = RustSessionRuntime(
            _config_with_rules(tmp_path / "sessions", [_rule("/mnt/src", "/local/storage")])
        )
        session: Any = _EnvOnlySession(runtime)
        try:
            runtime.extend_path_mapping_rules([_rule("/mnt/src", "/local/attachments")])
            EnterEnvironmentAction(
                id="sessionaction-1", job_env_id=_ENV_ID, details=_details(out, table=_TABLE)
            ).start(session=session, executor=Mock())  # type: ignore[arg-type]
            assert _wait(runtime) == ActionState.SUCCESS
            assert (out / "enter.txt").read_text().split(":")[2:4] == [
                "/local/attachments/tools",
                "/mnt/src/tools",
            ]
        finally:
            runtime.cleanup()

    def test_create_job_only_keys_in_the_entity_body_are_ignored(self, tmp_path: Path) -> None:
        """activation and exclusiveGroup only matter when a job is created. If
        they arrive in the per-Step entity body, the worker's decode ignores
        them and the Environment is entered as usual."""
        out = tmp_path / "out"
        out.mkdir()
        details = _details(out, table=_TABLE)
        assert isinstance(details.environment, dict)
        details.environment["exclusiveGroup"] = "SoftwareProvider"
        details.environment["activation"] = "BY_DEFAULT"

        runtime = RustSessionRuntime(
            _config_with_rules(tmp_path / "sessions", [_rule("/mnt/src", "/local/dst")])
        )
        session: Any = _EnvOnlySession(runtime)
        try:
            EnterEnvironmentAction(id="sessionaction-1", job_env_id=_ENV_ID, details=details).start(
                session=session,
                executor=Mock(),  # type: ignore[arg-type]
            )
            assert _wait(runtime) == ActionState.SUCCESS
            assert (out / "enter.txt").read_text() == _ENTERED
        finally:
            runtime.cleanup()


class _TaskSession(_EnvOnlySession):
    """``_EnvOnlySession`` that also runs Tasks, forwarding as Session.run_task does."""

    def run_task(self, **kwargs: Any) -> None:
        self._runtime.run_task(**kwargs)


def _plain_environment(out: Path, *, table: list[dict[str, Any]] | None) -> EnvironmentDetails:
    """A job-scope Environment entity of a job without EXPR, as the service sends it."""
    payload: Any = {
        "jobId": _JOB_ID,
        "environmentId": f"JOB:{_JOB_ID}:Plain",
        "schemaVersion": "jobtemplate-2023-09",
        "template": {
            "name": "Plain",
            "script": {"actions": {"onEnter": _write(out / "enter.txt", "{{Param.Frame}}")}},
        },
    }
    if table is not None:
        payload["resolvedSymbolTable"] = json.dumps(table)
    return EnvironmentDetails.from_boto(payload)


def _plain_step(out: Path, *, table: list[dict[str, Any]] | None) -> StepDetails:
    """A Step entity of a job without EXPR, as the service sends it."""
    payload: Any = {
        "jobId": _JOB_ID,
        "stepId": _STEP_ID,
        "schemaVersion": "jobtemplate-2023-09",
        "dependencies": [],
        "template": {
            "name": "S",
            "script": {
                "actions": {
                    "onRun": _write(
                        out / "task.txt", "{{Param.Frame}}:{{RawParam.Out}}:{{Param.Out}}"
                    )
                }
            },
        },
    }
    if table is not None:
        payload["resolvedSymbolTable"] = json.dumps(table)
    return StepDetails.from_boto(payload)


# The job-scope symbol table the service writes for a job without EXPR with an INT Frame
# of 7 and a PATH Out of /mnt/src/out: Job.Name, RawParam.X for both, Param.X but for PATH.
_PLAIN_JOB_TABLE: list[dict[str, Any]] = [
    {"name": "Job.Name", "type": "string", "value": "plain"},
    {"name": "Param.Frame", "type": "int", "value": "7"},
    {"name": "RawParam.Frame", "type": "int", "value": "7"},
    {"name": "RawParam.Out", "type": "string", "value": "/mnt/src/out"},
]


def _plain_config(session_root: Path) -> SessionRuntimeConfig:
    return dataclasses.replace(
        _config(session_root, ()),
        job_parameter_values={
            "Frame": ParameterValue(type=ParameterValueType.INT, value="7"),
            "Out": ParameterValue(type=ParameterValueType.PATH, value="/mnt/src/out"),
        },
    )


class TestRustRuntimeNeedsTheServiceSymbolTable:
    """openjd-sessions takes the full symbol table of every Environment it enters and
    every Task it runs, and builds only the path-mapped Param.* of a PATH parameter
    itself. The service sends one on every Step and Environment entity; the Rust
    runtime refuses an entity without one, naming it."""

    def test_a_job_without_expr_runs_on_the_service_symbol_table(self, tmp_path: Path) -> None:
        out = tmp_path / "out"
        out.mkdir()
        runtime = RustSessionRuntime(_plain_config(tmp_path / "sessions"))
        session = cast(Any, _TaskSession(runtime))
        try:
            EnterEnvironmentAction(
                id="sessionaction-1",
                job_env_id=f"JOB:{_JOB_ID}:Plain",
                details=_plain_environment(out, table=_PLAIN_JOB_TABLE),
            ).start(session=session, executor=Mock())  # type: ignore[arg-type]
            assert _wait(runtime) == ActionState.SUCCESS
            RunStepTaskAction(
                id="sessionaction-2",
                details=_plain_step(
                    out,
                    table=_PLAIN_JOB_TABLE
                    + [{"name": "Step.Name", "type": "string", "value": "S"}],
                ),
                task_parameter_values={},
            ).start(session=session, executor=Mock())  # type: ignore[arg-type]
            assert _wait(runtime) == ActionState.SUCCESS
            assert (out / "enter.txt").read_text() == "7"
            # Param.Out is the session's own, path-mapped; the rest is the service's.
            assert (out / "task.txt").read_text() == "7:/mnt/src/out:/local/dst/out"
        finally:
            runtime.cleanup()

    def test_job_scope_comes_only_from_the_symbol_table(self, tmp_path: Path) -> None:
        # Why the service writes job scope for a job without EXPR too: with an empty
        # symbol table the session does not build Param.Frame from its own values.
        out = tmp_path / "out"
        out.mkdir()
        runtime = RustSessionRuntime(_plain_config(tmp_path / "sessions"))
        try:
            EnterEnvironmentAction(
                id="sessionaction-1",
                job_env_id=f"JOB:{_JOB_ID}:Plain",
                details=_plain_environment(out, table=[]),
            ).start(session=cast(Any, _TaskSession(runtime)), executor=Mock())  # type: ignore[arg-type]
            assert _wait(runtime) == ActionState.FAILED
            status = runtime.action_status
            assert status is not None and "Undefined variable: 'Param.Frame'" in str(
                status.fail_message
            )
            assert not (out / "enter.txt").exists()
        finally:
            runtime.cleanup()

    def test_an_environment_entity_without_a_table_fails_naming_it(self, tmp_path: Path) -> None:
        out = tmp_path / "out"
        out.mkdir()
        runtime = RustSessionRuntime(_plain_config(tmp_path / "sessions"))
        try:
            with pytest.raises(MissingResolvedSymbolTableError) as excinfo:
                EnterEnvironmentAction(
                    id="sessionaction-1",
                    job_env_id=f"JOB:{_JOB_ID}:Plain",
                    details=_plain_environment(out, table=None),
                ).start(session=cast(Any, _TaskSession(runtime)), executor=Mock())  # type: ignore[arg-type]
            assert str(excinfo.value).startswith(
                f"The service sent Environment entity 'JOB:{_JOB_ID}:Plain' without a "
                "resolvedSymbolTable, "
            )
            assert not (out / "enter.txt").exists()
        finally:
            runtime.cleanup()

    def test_a_step_entity_without_a_table_fails_naming_it(self, tmp_path: Path) -> None:
        out = tmp_path / "out"
        out.mkdir()
        runtime = RustSessionRuntime(_plain_config(tmp_path / "sessions"))
        try:
            with pytest.raises(MissingResolvedSymbolTableError) as excinfo:
                RunStepTaskAction(
                    id="sessionaction-1",
                    details=_plain_step(out, table=None),
                    task_parameter_values={},
                ).start(session=cast(Any, _TaskSession(runtime)), executor=Mock())  # type: ignore[arg-type]
            assert str(excinfo.value).startswith(
                f"The service sent Step entity '{_STEP_ID}' without a resolvedSymbolTable, "
            )
            assert not (out / "task.txt").exists()
        finally:
            runtime.cleanup()

    def test_the_python_runtime_runs_without_one(self, tmp_path: Path) -> None:
        # Unchanged: the v0 session builds job scope from its own parameter values.
        out = tmp_path / "out"
        out.mkdir()
        runtime = PythonSessionRuntime(_plain_config(tmp_path / "sessions"))
        session = cast(Any, _TaskSession(runtime))
        try:
            EnterEnvironmentAction(
                id="sessionaction-1",
                job_env_id=f"JOB:{_JOB_ID}:Plain",
                details=_plain_environment(out, table=None),
            ).start(session=session, executor=Mock())  # type: ignore[arg-type]
            assert _wait(runtime) == ActionState.SUCCESS
            assert (out / "enter.txt").read_text() == "7"
        finally:
            runtime.cleanup()
