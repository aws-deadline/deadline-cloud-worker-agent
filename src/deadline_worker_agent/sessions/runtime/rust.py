# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.

from __future__ import annotations

import os
import re
import stat
import tempfile
from datetime import timedelta
from logging import getLogger
from pathlib import Path
from shutil import chown
from typing import TYPE_CHECKING, Any, Optional

from openjd._openjd_rs import deserialize_step
from openjd.expr import PathFormat, PathMappingRule as RustPathMappingRule, SerializedSymbolTable
from openjd.model._v1.types import (
    JobParameterType,
    JobParameterValue,
    ModelExtension,
    ModelProfile,
    SpecificationRevision,
    TaskParameterType,
    TaskParameterValue,
)
from openjd.sessions import (
    ActionState,
    ActionStatus,
    PathMappingRule,
    PosixSessionUser,
    WindowsSessionUser,
)
from openjd.sessions._v1 import (
    ActionState as RustActionState,
    ActionStatus as RustActionStatus,
    PosixSessionUser as RustPosixSessionUser,
    Session as OpenJDRustSession,
    WindowsSessionUser as RustWindowsSessionUser,
)

from deadline_worker_agent.file_system_operations import (
    FileSystemPermissionEnum,
    set_permissions,
)

from . import SessionRuntime, SessionRuntimeConfig
from ._abc import (
    MissingResolvedSymbolTableError,
    RawEnvironment,
    ResolvedSymbolTableError,
    convert_runtime_crashes,
)
from ..._session_runtime_kind import SessionRuntimeKind

if TYPE_CHECKING:
    from openjd.sessions import (
        EnvironmentIdentifier,
        EnvironmentModel,
        SessionUser,
        StepScriptModel,
    )

__all__ = ["RustSessionRuntime"]

logger = getLogger(__name__)


# Deliberate allowlist of the OpenJD specification revisions this adapter
# supports. Adding a revision is not just adding a map entry: the adapter
# hardcodes 2023-09 wire strings elsewhere (e.g. enter_environment's
# "environment-2023-09" envelope), which must be audited for a new revision.
_SPEC_REVISIONS: dict[str, SpecificationRevision] = {
    SpecificationRevision.v2023_09.value: SpecificationRevision.v2023_09,
}


# openjd.expr.PathFormat is a non-constructable Rust enum, so map the v0
# rule's format string to the member by its value.
_PATH_FORMATS: dict[str, PathFormat] = {
    "POSIX": PathFormat.POSIX,
    "WINDOWS": PathFormat.WINDOWS,
}


# The _v1 ActionState is a non-iterable pyo3 enum, so map each member to the
# v0 enum explicitly (same pattern as _SPEC_REVISIONS/_PATH_FORMATS). A state
# added on the Rust side must be mapped here deliberately — failing loud beats
# silently mis-reporting an action's state to the service.
_ACTION_STATES: dict[str, ActionState] = {
    str(RustActionState.RUNNING): ActionState.RUNNING,
    str(RustActionState.CANCELED): ActionState.CANCELED,
    str(RustActionState.TIMEOUT): ActionState.TIMEOUT,
    str(RustActionState.FAILED): ActionState.FAILED,
    str(RustActionState.SUCCESS): ActionState.SUCCESS,
}


def _to_v0_action_state(state: RustActionState) -> ActionState:
    """Convert a _v1 ActionState into the v0 enum member, failing loud on
    states this adapter does not recognize."""
    try:
        return _ACTION_STATES[str(state)]
    except KeyError:
        raise ValueError(f"Unrecognized _v1 ActionState: {state!r}") from None


def _to_rust_session_user(
    user: Optional[SessionUser],
) -> Optional[RustPosixSessionUser | RustWindowsSessionUser]:
    """Convert a worker (v0) SessionUser into the equivalent _v1 type.

    The worker builds v0 ``openjd.sessions`` user objects, but the Rust session
    only accepts its own ``openjd.sessions._v1`` user classes — structurally
    identical but distinct at the type level. None passes through unchanged
    (the session runs as the agent's own user in that case).
    """
    if user is None:
        return None
    if isinstance(user, PosixSessionUser):
        return RustPosixSessionUser(user.user, group=user.group)
    if isinstance(user, WindowsSessionUser):
        return RustWindowsSessionUser(
            user.user, password=user.password, logon_token=user.logon_token
        )
    raise TypeError(f"Unsupported SessionUser type: {type(user).__name__}")


def _to_rust_parameter_values(
    values: dict[str, Any],
    *,
    value_cls: type,
    type_cls: type,
) -> dict[str, Any]:
    """Convert worker (v0) parameter values into native _v1 parameter values.

    The worker supplies ``openjd.model`` ParameterValue objects; the Rust
    session accepts the native pyo3 value types exported from
    ``openjd.model._v1.types``, which are constructable from Python. Values
    already in the ``{"type", "value"}`` dict form pass through unchanged.
    Parameter types the binding does not define fail loud rather than being
    silently re-encoded.
    """
    converted: dict[str, Any] = {}
    for name, value in values.items():
        if isinstance(value, dict):
            converted[name] = value
            continue
        # Resolve by enum member name, not value: bracketed type values like
        # "LIST[STRING]" and "CHUNK[INT]" are not valid attribute names, but
        # their members are spelled LIST_STRING / CHUNK_INT in the binding.
        native_type = getattr(type_cls, value.type.name, None)
        if native_type is None:
            raise ValueError(
                f"Parameter {name!r} has type {value.type.value!r}, which the "
                f"_v1 binding's {type_cls.__name__} does not define."
            )
        converted[name] = value_cls(type=native_type, value=value.value)
    return converted


def _to_rust_job_parameter_values(values: dict[str, Any]) -> dict[str, Any]:
    """Convert worker (v0) job parameter values into native _v1 JobParameterValues."""
    return _to_rust_parameter_values(values, value_cls=JobParameterValue, type_cls=JobParameterType)


def _to_rust_task_parameter_values(values: dict[str, Any]) -> dict[str, Any]:
    """Convert worker (v0) task parameter values into native _v1 TaskParameterValues."""
    return _to_rust_parameter_values(
        values, value_cls=TaskParameterValue, type_cls=TaskParameterType
    )


def _to_rust_path_mapping_rule(rule: PathMappingRule) -> RustPathMappingRule:
    """Convert one worker (v0) PathMappingRule into the _v1 (openjd.expr) type.

    The worker builds ``openjd.sessions`` path-mapping rules, but the Rust
    session only accepts ``openjd.expr.PathMappingRule`` — a distinct class with
    the same shape. Paths are coerced to strings, which the _v1 rule stores.
    """
    return RustPathMappingRule(
        source_path_format=_PATH_FORMATS[rule.source_path_format.value],
        source_path=str(rule.source_path),
        destination_path=str(rule.destination_path),
    )


def _to_rust_path_mapping_rules(
    rules: Optional[list[PathMappingRule]],
) -> Optional[list[RustPathMappingRule]]:
    """Convert worker (v0) PathMappingRule lists into the _v1 type, passing None through."""
    if rules is None:
        return None
    return [_to_rust_path_mapping_rule(rule) for rule in rules]


def _to_v0_action_status(status: RustActionStatus) -> ActionStatus:
    """Convert a _v1 ActionStatus back into the v0 type the worker consumes.

    The Rust session reports status with its own ``openjd.sessions._v1``
    ActionStatus/ActionState, but the worker's scheduler compares against the v0
    ActionState enum. The state is remapped through the explicit _ACTION_STATES
    table and the remaining fields are copied across.
    """
    return ActionStatus(
        state=_to_v0_action_state(status.state),
        progress=status.progress,
        status_message=status.status_message,
        fail_message=status.fail_message,
        exit_code=status.exit_code,
    )


def _to_rust_model_extensions(
    names: tuple[str, ...] | list[str],
    *,
    warn_on_unsupported: bool = False,
) -> tuple[list[ModelExtension], list[str]]:
    """Convert extension name strings to Rust ModelExtension enums.

    Returns a pair: (converted enums, the names that converted successfully).
    Names that the Rust crate does not recognize are skipped. When
    *warn_on_unsupported* is True, a warning is logged for each skipped name
    so the operator knows their configured extension will not take effect.
    """
    extensions: list[ModelExtension] = []
    converted_names: list[str] = []
    for name in names:
        extension = ModelExtension.from_str(name)
        if extension is None:
            if warn_on_unsupported:
                logger.warning(
                    "OpenJD model extension %r is not supported by the Rust session runtime; ignoring it.",
                    name,
                )
            continue
        extensions.append(extension)
        converted_names.append(name)
    return extensions, converted_names


def _parse_resolved_symtab(json_str: str | None) -> Any:
    """Parse a resolved symbol table JSON string into a SerializedSymbolTable.

    Returns None only when the input is None, which only exit_environment
    accepts: the session then uses the table the Environment was entered with.
    Enter and run require a table (_require_resolved_symtab). A table that is
    present but unparseable raises
    ResolvedSymbolTableError rather than degrading to None; see the Python
    adapter's copy for the reasoning. Kept in lockstep with it deliberately: the
    same malformed payload must fail the same way whichever runtime is selected.
    """
    if json_str is None:
        return None
    try:
        return SerializedSymbolTable.from_json_str(json_str)
    except Exception as e:
        # Full detail to the agent log; the raised message reaches the service
        # as the action's fail message, so it must not echo payload contents.
        logger.error("Failed to parse resolvedSymbolTable: %s", e)
        raise ResolvedSymbolTableError(
            "The service served a resolvedSymbolTable this worker could not parse "
            f"({type(e).__name__}); step-scope `let` values cannot be resolved"
        ) from e


def _require_resolved_symtab(json_str: str | None, *, entity: str) -> Any:
    """Parse the entity's resolved symbol table, which the Rust session requires.

    openjd-sessions takes the full symbol table of every Environment it enters and
    every Task it runs: it builds no Job.Name, Param.* or RawParam.* of its own,
    only the path-mapped Param.* of a PATH or LIST[PATH] Job Parameter. The
    service sends a table for every Step and Environment entity, so a missing one
    fails the action here, naming ``entity``, rather than as the binding's
    TypeError or an undefined symbol later.
    """
    if json_str is None:
        raise MissingResolvedSymbolTableError(
            f"The service sent {entity} without a resolvedSymbolTable, which the Rust "
            "session runtime needs to run it. A job created before the service sent one "
            "for every Step and Environment must be submitted again."
        )
    return _parse_resolved_symtab(json_str)


class RustSessionRuntime(SessionRuntime):
    """SessionRuntime backed by openjd.sessions._v1 (Rust implementation)."""

    kind = SessionRuntimeKind.RUST

    _session: OpenJDRustSession
    _user: Optional[SessionUser]
    _supported_extensions: tuple[str, ...]

    @convert_runtime_crashes
    def __init__(self, config: SessionRuntimeConfig) -> None:
        self.session_id = config.session_id
        try:
            revision = _SPEC_REVISIONS[config.spec_revision]
        except KeyError:
            raise ValueError(
                f"Unsupported OpenJD specification revision: {config.spec_revision!r}"
            ) from None

        # The extensions to enable are supplied by the config as strings
        # (sourced from the OpenJD model library). The v1 API needs native
        # ModelExtension enums, so convert each name to its enum member.
        #
        # The Python openjd.model library may know extensions the Rust crate
        # doesn't yet (e.g. WRAP_ACTIONS). Skip those rather than fail: a job
        # template that actually requires a skipped extension is rejected at
        # decode time with a clear error, matching how the v0 session
        # tolerates extension names it doesn't recognize.
        extensions, supported_extension_names = _to_rust_model_extensions(
            config.supported_extensions, warn_on_unsupported=True
        )
        self._supported_extensions: tuple[str, ...] = tuple(supported_extension_names)

        # Kept for the attachment-sync path: on POSIX it grants the files it
        # writes group-read access for the session user's group, so the job
        # (which runs as that user) can read them.
        self._user = config.user

        # The _v1 session reports status with _v1 ActionStatus/ActionState, but
        # the worker's callback expects the v0 types, so translate on the way out.
        v0_callback = config.action_callback

        def _rust_action_callback(session_id: str, status: RustActionStatus) -> None:
            v0_callback(session_id, _to_v0_action_status(status))

        self._session = OpenJDRustSession(
            session_id=config.session_id,
            job_parameter_values=_to_rust_job_parameter_values(config.job_parameter_values),
            path_mapping_rules=_to_rust_path_mapping_rules(config.path_mapping_rules),
            retain_working_dir=config.retain_working_dir,
            user=_to_rust_session_user(config.user),
            callback=_rust_action_callback,
            os_env_vars=config.os_env_vars,
            session_root_directory=config.session_root_directory,
            profile=ModelProfile(revision=revision, extensions=extensions),
        )

    @convert_runtime_crashes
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
        # step_let_declarations is intentionally accepted-and-ignored: the
        # job-side deserializer below does not perform template-scope reference
        # validation, so an environment referencing its declaring step's
        # template-scope `let` names deserializes without the declarations being
        # re-injected. Step-scope `let` values reach the session through
        # resolved_symtab instead. The parameter exists only to keep the runtime
        # interface uniform with the Python adapter.
        #
        # The shared action layer hands a pydantic v2023_09 environment, but the
        # Rust session needs a native _v1 environment. Wrap the dumped
        # environment as the sole entry of a synthetic step's stepEnvironments
        # and take the deserialized Environment back. deserialize_step is the
        # job-side deserializer (the same one run_task uses with a "Placeholder"
        # wrapper); unlike decode_environment_template it does not reject
        # references to names that are resolved later from resolved_symtab, which
        # is what lets a variables-only environment referencing step-scope `let`
        # enter. exclude_none=True is required, not cosmetic: the Rust decoder
        # rejects explicit nulls (OpenJD treats absent and null as equivalent).
        #
        # An ENV_PARAMS job's environment arrives already in wire form (a
        # RawEnvironment): the pydantic model does not implement ENV_PARAMS, so
        # EnvironmentDetails skips it and only this native decode runs.
        environment_dict = (
            environment
            if isinstance(environment, dict)
            else environment.model_dump(mode="json", by_alias=True, exclude_none=True)
        )
        # The entity's resolved symbol table, which the session requires; checked
        # before the decode, as in run_task, so a missing one is reported as such.
        # ENV_PARAMS: the service sends the Step's effective values for this
        # environment in this symbol table, as Env.RawParam.<name> for every value
        # and Env.Param.<name> for every value that isn't a PATH or LIST[PATH].
        # The session takes them from the symbol table and path-maps
        # Env.Param.<name> of a PATH value itself, so the symbol table goes to
        # it unchanged.
        resolved_symtab = _require_resolved_symtab(
            resolved_symbol_table_json,
            entity=(
                f"Environment entity {identifier!r}"
                if identifier is not None
                else f"Environment {environment_dict.get('name')!r}"
            ),
        )

        # openjd-model requires a JSON array resolvedSymTab on a Step and each
        # of its Step Environments. The session takes the Environment's symbol
        # table from the enter call, not from the Environment, so an empty one
        # stands in for each here, replacing any the body carries.
        try:
            native_environment = deserialize_step(
                {
                    "name": "Placeholder",
                    "script": {"actions": {"onRun": {"command": "true"}}},
                    "stepEnvironments": [{**environment_dict, "resolvedSymTab": []}],
                    "resolvedSymTab": [],
                }
            ).step_environments[0]
        except ValueError as e:
            # The decoder's message names the synthetic Step above and a column in
            # its JSON, neither of which the user wrote, so name the Environment.
            raise ValueError(
                f"The service sent Environment {environment_dict.get('name')!r} in a form "
                f"this worker could not decode: {e}"
            ) from e

        # step_name is a Python-session input; the Rust session receives
        # equivalent step context via resolved_symtab.
        return self._session.enter_environment(
            environment=native_environment,
            identifier=identifier,
            os_env_vars=os_env_vars,
            resolved_symtab=resolved_symtab,
        )

    @convert_runtime_crashes
    def exit_environment(
        self,
        *,
        identifier: EnvironmentIdentifier,
        os_env_vars: Optional[dict[str, str]] = None,
        keep_session_running: bool = False,
        resolved_symbol_table_json: str | None = None,
    ) -> None:
        # An unparseable table must not fail the exit: raising would leave the
        # environment on Session._active_envs and Session._cleanup would retry
        # with the same stored table and swallow the same failure, so onExit
        # would never run. See the Python adapter's copy for the full reasoning;
        # the two are kept in lockstep on purpose.
        #
        # The session binds the ENV_PARAMS values the environment was entered
        # with for onExit, and ignores the symbol table's Env.* entries.
        try:
            resolved_symtab = _parse_resolved_symtab(resolved_symbol_table_json)
        except ResolvedSymbolTableError:
            resolved_symtab = None

        self._session.exit_environment(
            identifier=identifier,
            os_env_vars=os_env_vars,
            keep_session_running=keep_session_running,
            resolved_symtab=resolved_symtab,
        )

    @convert_runtime_crashes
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
        # step_name: forwarded to the _v1 session so RFC 0008's WrappedStep.Name
        # resolves correctly inside onWrapTaskRun hooks. step_id names the Step
        # entity when its symbol table is missing.
        #
        # The shared action layer hands a pydantic v2023_09 StepScript, but the
        # Rust session needs a native _v1 step. Serialize to the OpenJD wire
        # shape and rebuild it natively. deserialize_step requires a named step
        # and the binding has no bare step-script deserializer (tracked in
        # OpenJobDescription/openjd-sessions-for-python#334), so wrap the script
        # as ``{"name": ..., "script": ...}`` and unwrap it after decoding.
        # exclude_none=True is required, not cosmetic: the Rust decoder rejects
        # explicit nulls (OpenJD treats absent and null as equivalent).
        # Checked before decoding the script, so a missing table is reported as
        # such. The session takes the Task's symbol table from this call, so the
        # Step's resolvedSymTab, which openjd-model requires, is an empty one.
        resolved_symtab = _require_resolved_symtab(
            resolved_symbol_table_json,
            entity=(
                f"Step entity {step_id!r}"
                if step_id is not None
                else f"Step {step_name or 'Placeholder'!r}"
            ),
        )
        native_step_script = deserialize_step(
            {
                "name": step_name or "Placeholder",
                "script": step_script.model_dump(mode="json", by_alias=True, exclude_none=True),
                "resolvedSymTab": [],
            }
        ).script

        self._session.run_task(
            step_script=native_step_script,
            task_parameter_values=_to_rust_task_parameter_values(task_parameter_values),
            os_env_vars=os_env_vars,
            log_task_banner=log_task_banner,
            step_name=step_name,
            resolved_symtab=resolved_symtab,
        )

    @convert_runtime_crashes
    def _run_task_without_session_env(
        self,
        *,
        step_script: StepScriptModel,
        task_parameter_values: dict[str, Any],
        os_env_vars: Optional[dict[str, str]] = None,
        log_task_banner: bool = True,
        step_name: str | None = None,
    ) -> None:
        # Attachment-sync path: the native run_task's embedded-file handling is
        # unavailable here, so materialize the script's embedded files to the
        # session's files directory ourselves, resolve ``Task.File.*`` argument
        # references to those paths, and run the command as a bare subprocess.
        #
        # STOPGAP — tracked in OpenJobDescription/openjd-sessions-for-python#332.
        # Remove this block and delegate once the _v1 wrapper exposes a
        # ``run_task(..., use_session_env_vars=False)``-style API (which would
        # also restore the library's cross-platform file permission handling).
        file_paths: dict[str, str] = {}
        if step_script.embeddedFiles:
            for embedded_file in step_script.embeddedFiles:
                if embedded_file.data is None:
                    continue
                fd, path = tempfile.mkstemp(
                    dir=str(self._session.files_directory),
                    prefix=f"{embedded_file.name}_",
                )
                # UTF-8 explicitly: the platform default (e.g. cp1252 on
                # Windows) can corrupt or reject non-ASCII paths in the
                # manifest JSON, which the reader script decodes as UTF-8.
                with os.fdopen(fd, "w", encoding="utf-8") as f:
                    f.write(str(embedded_file.data))
                # Owner read/write. On POSIX, grant the session user's group read
                # access so the job user can read the materialized file. On Windows,
                # set an explicit ACL (agent=full control, job user=read) rather than
                # relying on NTFS inheritance which may be absent or misconfigured.
                mode = stat.S_IRUSR | stat.S_IWUSR
                if self._user is not None and os.name == "posix":
                    group = getattr(self._user, "group", None)
                    if group is not None:
                        chown(path, group=group)
                        mode |= stat.S_IRGRP
                    os.chmod(path, mode)
                elif self._user is not None and os.name == "nt":
                    set_permissions(
                        file_path=Path(path),
                        agent_user_permission=FileSystemPermissionEnum.READ_WRITE,
                        user_permission=FileSystemPermissionEnum.READ,
                        permitted_user=self._user,
                    )
                else:
                    os.chmod(path, mode)
                file_paths[embedded_file.name] = path

        command = str(step_script.actions.onRun.command)
        args: list[str] = []
        if step_script.actions.onRun.args:
            for arg in step_script.actions.onRun.args:
                # Resolve {{ Task.File.<name> }} references with any interior
                # whitespace, matching the format-string parser's tolerance.
                # References to files that were not materialized (unknown name
                # or no data) are left untouched.
                resolved = re.sub(
                    r"\{\{\s*Task\.File\.(\w+)\s*\}\}",
                    lambda m: file_paths.get(m.group(1), m.group(0)),
                    str(arg),
                )
                args.append(resolved)

        # use_session_env_vars=False bypasses the session environment (e.g. a
        # conda env) so attachment-sync scripts run in a clean environment.
        subprocess_env = {"PYTHONUNBUFFERED": "1", **(os_env_vars or {})}
        self._session.run_subprocess(
            command=command,
            args=args,
            os_env_vars=subprocess_env,
            use_session_env_vars=False,
            log_banner_message="Running Task" if log_task_banner else None,
        )

    @convert_runtime_crashes
    def extend_path_mapping_rules(self, rules: list[PathMappingRule]) -> None:
        # The Rust session keeps the rules in the order given. The matching rule
        # whose source path has the most path names applies, and between rules
        # for the same location the one given last wins. So a job attachment
        # rule added here overrides a storage profile rule from the session's
        # construction for the same source path (the legacy Python session
        # keeps the first one instead). That matches where the attachment
        # files are: the download writes them under the session directory.
        #
        # A rule the session rejects (a relative source path, or one over the
        # size limits) raises SessionRuntimeError and leaves the rules
        # unchanged; the action that added it fails with the message.
        self._session.extend_path_mapping_rules(
            [_to_rust_path_mapping_rule(rule) for rule in rules]
        )

    @convert_runtime_crashes
    def cancel_action(
        self,
        *,
        time_limit: Optional[timedelta] = None,
        mark_action_failed: bool = False,
    ) -> None:
        self._session.cancel_action(time_limit=time_limit, mark_action_failed=mark_action_failed)

    @convert_runtime_crashes
    def cleanup(self) -> None:
        self._session.cleanup()

    @property
    @convert_runtime_crashes
    def working_directory(self) -> Path:
        return self._session.working_directory

    @property
    @convert_runtime_crashes
    def action_status(self) -> Optional[ActionStatus]:
        status = self._session.action_status
        return _to_v0_action_status(status) if status is not None else None
