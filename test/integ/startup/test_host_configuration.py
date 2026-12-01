# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.

"""Tests for the Host Configuration Script Runner"""

import os
import shutil
import subprocess
import sys
import tempfile
from contextlib import contextmanager
from enum import Enum
from logging import INFO, Handler, Logger, LogRecord, getLogger
from botocore.credentials import Credentials
from botocore.utils import JSONFileCache
from pathlib import Path
import random
import string
from typing import Any, Callable, Dict, Iterator, List, Optional
import pytest

from typing import Generator
from unittest.mock import MagicMock, patch


from logging.handlers import QueueHandler
from queue import Empty, SimpleQueue

from deadline_worker_agent.config.cli_args import ParsedCommandLineArguments
from deadline_worker_agent.config.config import Configuration
from deadline_worker_agent.startup.host_configuration_script import (
    HostConfigurationScriptRunner,
    _HostConfigTimer,
)
from deadline_worker_agent.log_messages import (
    LogRecordStringTranslationFilter,
    StringLogEvent,
    WorkerHostConfigurationLogEvent,
    WorkerHostConfigurationOutputLogEvent,
)


@pytest.fixture(scope="function")
def message_queue() -> SimpleQueue:
    return SimpleQueue()


@pytest.fixture(scope="function")
def queue_handler(message_queue: SimpleQueue) -> QueueHandler:
    return QueueHandler(message_queue)


@pytest.fixture(scope="function", autouse=True)
def config_file_mock() -> Generator[MagicMock, None, None]:
    """Fixture that mocks deadline_worker_agent.config.config_file.ConfigFile.load() to raise a
    FileNotFound error.

    This can be used to avoid tests being impacted by the contents of a worker agent config file
    present in the development environment.
    """
    with patch(
        "deadline_worker_agent.config.config_file.ConfigFile.load",
        side_effect=FileNotFoundError(),
    ) as mock_config_file_load:
        yield mock_config_file_load


FLEET_CREDENTIALS_JSON = (
    '{"Version": 1, "AccessKeyId": "fleet_access_key_id", "SecretAccessKey": "fleet_secret",'
    ' "SessionToken": "fleet_token", "Expiration": "2099-01-01T00:00:00Z"}'
)


def _config(
    tmp_dir: Path,
) -> Configuration:
    cli_args = ParsedCommandLineArguments()
    cli_args.farm_id = "farm-00000000000000000000000000000000"
    cli_args.fleet_id = "fleet-00000000000000000000000000000000"
    cli_args.run_jobs_as_agent_user = False
    cli_args.posix_job_user = "some-user:some-group"
    cli_args.no_shutdown = True
    cli_args.profile = None
    cli_args.verbose = None
    cli_args.disallow_instance_profile = False
    # Direct the logs and persistence state into a temporary directory
    cli_args.logs_dir = tmp_dir / "temp-logs-dir"
    cli_args.persistence_dir = tmp_dir / "temp-persist-dir"
    config = Configuration(parsed_cli_args=cli_args)

    # These directories need to exist
    cli_args.logs_dir.mkdir()
    cli_args.persistence_dir.mkdir()

    return config


class RecordCapturingHandler(Handler):
    """Keeps the LogRecords themselves, rather than their rendered text.

    QueueHandler cannot be used to inspect record.msg: its prepare() overwrites msg
    with the formatted string, so the log event object is gone by the time the record
    is read back off the queue.
    """

    def __init__(self) -> None:
        super().__init__()
        self.records: list[LogRecord] = []

    def emit(self, record: LogRecord) -> None:
        self.records.append(record)


def build_logger(handler: Handler) -> Logger:
    charset = string.ascii_letters + string.digits + string.punctuation
    name_suffix = "".join(random.choices(charset, k=32))
    log = getLogger(".".join((__name__, name_suffix)))
    log.setLevel(INFO)
    log.addHandler(handler)

    string_translation_filter = LogRecordStringTranslationFilter()
    log.addFilter(string_translation_filter)
    return log


def collect_queue_messages(queue: SimpleQueue) -> list[str]:
    """Extract the text of messages from a SimpleQueue containing LogRecords"""
    messages: list[Any] = []
    try:
        while True:
            messages.append(queue.get_nowait().getMessage())
    except Empty:
        pass

    str_messages = [message for message in messages if isinstance(message, str)]
    structure_messages = [
        structured_message.msg
        for structured_message in messages
        if isinstance(structured_message, WorkerHostConfigurationLogEvent)
    ]
    all_messages = str_messages + structure_messages
    # On linux, ' is escaped, this is just a way to make the logs consistent with OSX.
    return [msg.replace("'", "") for msg in all_messages]


class TestOS(Enum):
    LINUX = 1
    WIN32 = 2
    ALL = 3


class TestHostConfigurationScriptRunner:
    """Tests for the Host Configuration Script Runner"""

    def _create_host_configuration_script_runner(
        self,
        script: str,
        timeout: int,
        tmp: Path,
        queue_handler: Handler,
        prepare_credentials_dir: Optional[Callable[[Path], None]] = None,
    ) -> HostConfigurationScriptRunner:
        """Create a Host Configuration Script Runner. prepare_credentials_dir, if given, is called
        with the credentials directory before the cached credentials and the credential process
        script are written to it."""

        configuration = _config(tmp)
        configuration.worker_credentials_dir.mkdir(parents=True, exist_ok=True)
        if prepare_credentials_dir is not None:
            prepare_credentials_dir(configuration.worker_credentials_dir)
        credentials_file_path = configuration.worker_credentials_dir / "worker-credentials.json"
        credentials_file_path.write_text(FLEET_CREDENTIALS_JSON)

        mock_boto = MagicMock()
        mock_boto.get_credentials.return_value = Credentials(
            access_key="access_key_id",
            secret_key="secret_access_key",
            token="session_token",
        )
        mock_boto.credentials_file_path = credentials_file_path

        runner = HostConfigurationScriptRunner(
            logger=build_logger(queue_handler),
            configuration=configuration,
            worker_id="worker-00000000000000000000000000000000",
            session_directory=tmp,
            worker_boto3_session=mock_boto,
            host_configuration_script=script,
            host_configuration_timeout_seconds=timeout,
            runas_user=None,  # We cannot use root for tests.
        )
        return runner

    @pytest.mark.parametrize(
        ("script", "timeout", "success", "expected_logs", "test_os"),
        (
            pytest.param(
                None,
                300,
                True,
                [],
                TestOS.ALL,
                id="None Config Script. Should be no-op",
            ),
            pytest.param(
                "echo Hello\nexit 0",
                300,
                True,
                ["Hello"],
                TestOS.LINUX,
                id="Hello successful test case",
            ),
            pytest.param(
                "echo Sleep\nsleep 2\nexit 0",
                5,
                True,
                ["Sleep"],
                TestOS.LINUX,
                id="Timed out test case",
            ),
            pytest.param(
                "echo Error\nexit 1",
                300,
                False,
                ["Error"],
                TestOS.LINUX,
                id="Script exit non-zero test case",
            ),
            pytest.param(
                "set\nexit 0",
                300,
                True,
                [
                    "DEADLINE_FARM_ID=farm-00000000000000000000000000000000",
                    "DEADLINE_FLEET_ID=fleet-00000000000000000000000000000000",
                    "DEADLINE_WORKER_ID=worker-00000000000000000000000000000000",
                    "HOST_CONFIG_TIMEOUT_SECONDS=300",
                    "AWS_ACCESS_KEY_ID=access_key_id",
                    "AWS_SECRET_ACCESS_KEY=secret_access_key",
                    "AWS_SESSION_TOKEN=session_token",
                    "DEADLINE_FLEET_ROLE_CREDENTIAL_PROCESS=",
                    "get_fleet_aws_credentials.",
                ],
                TestOS.LINUX,
                id="Environment Variables are set test case",
            ),
            pytest.param(
                '"$DEADLINE_FLEET_ROLE_CREDENTIAL_PROCESS"\nexit 0',
                300,
                True,
                ['"AccessKeyId": "fleet_access_key_id"'],
                TestOS.LINUX,
                id="Fleet credential process prints the cached Fleet Role credentials",
            ),
            pytest.param(
                """echo Hello
                exit 0""",
                300,
                True,
                ["Hello"],
                TestOS.WIN32,
                id="Hello successful windows test case",
            ),
            pytest.param(
                "echo Sleep\nsleep 2\necho DoneSleeping\nexit 0",
                5,
                True,
                ["Sleep", "DoneSleeping"],
                TestOS.WIN32,
                id="Timed out windows test case",
            ),
            pytest.param(
                "echo Error\nexit 1",
                300,
                False,
                ["Error"],
                TestOS.WIN32,
                id="Script exit non-zero windows test case",
            ),
            pytest.param(
                r"""
ls env:
Get-ChildItem env: | ForEach-Object { "$($_.Name)=$($_.Value)" }
                """,
                300,
                True,
                [
                    "DEADLINE_FARM_ID=farm-00000000000000000000000000000000",
                    "DEADLINE_FLEET_ID=fleet-00000000000000000000000000000000",
                    "DEADLINE_WORKER_ID=worker-00000000000000000000000000000000",
                    "HOST_CONFIG_TIMEOUT_SECONDS=300",
                    "AWS_ACCESS_KEY_ID=access_key_id",
                    "AWS_SECRET_ACCESS_KEY=secret_access_key",
                    "AWS_SESSION_TOKEN=session_token",
                    "DEADLINE_FLEET_ROLE_CREDENTIAL_PROCESS=",
                    "get_fleet_aws_credentials.",
                ],
                TestOS.WIN32,
                id="Environment Variables are set test case",
            ),
            pytest.param(
                "& $env:DEADLINE_FLEET_ROLE_CREDENTIAL_PROCESS\nexit 0",
                300,
                True,
                ['"AccessKeyId": "fleet_access_key_id"'],
                TestOS.WIN32,
                id="Fleet credential process prints the cached Fleet Role credentials windows",
            ),
        ),
    )
    def test_host_configuration_script_runner(
        self,
        script: str,
        timeout: int,
        success: bool,
        expected_logs: List[str],
        test_os: TestOS,
        message_queue: SimpleQueue,
        queue_handler: QueueHandler,
        tmp_path: Path,
    ):
        """Test the Host Configuration Script Runner basic happy path"""

        if sys.platform == "win32" and test_os == TestOS.LINUX:
            # Skip when a linux test case runs on windows.
            return
        elif sys.platform != "win32" and test_os == TestOS.WIN32:
            # Skip when a windows test case runs on linux.
            return

        # Given
        runner = self._create_host_configuration_script_runner(
            script=script,
            timeout=timeout,
            tmp=tmp_path,
            queue_handler=queue_handler,
        )

        # When
        exit_code = runner.run()
        run_success = exit_code == 0

        # Then
        assert success == run_success
        messages = collect_queue_messages(message_queue)

        for log in expected_logs:
            assert any(log in m for m in messages)

    @pytest.mark.skipif(sys.platform == "win32", reason="Uses a POSIX shell script")
    def test_fleet_credential_process_not_set_when_script_cannot_be_written(
        self,
        message_queue: SimpleQueue,
        queue_handler: QueueHandler,
        tmp_path: Path,
    ):
        """The host configuration script still runs, without the variable, if the agent can't
        write the credential process script."""

        # GIVEN
        with patch(
            "deadline_worker_agent.startup.host_configuration_script.write_credential_process_script",
            side_effect=PermissionError("denied"),
        ):
            runner = self._create_host_configuration_script_runner(
                script='echo "fleet=${DEADLINE_FLEET_ROLE_CREDENTIAL_PROCESS:-unset}"\nexit 0',
                timeout=300,
                tmp=tmp_path,
                queue_handler=queue_handler,
            )

        # WHEN
        exit_code = runner.run()

        # THEN
        assert exit_code == 0
        messages = collect_queue_messages(message_queue)
        assert any("fleet=unset" in m for m in messages)
        assert any(
            "Could not write the Fleet Role credential process script" in m for m in messages
        )

    @pytest.mark.skipif(sys.platform == "win32", reason="Runs commands as another POSIX user")
    def test_other_users_cannot_read_fleet_credentials_posix(self, queue_handler: QueueHandler):
        """Another user can't read or run the credential process script, or read the credentials
        file as botocore writes it, even in a directory that doesn't stop them."""

        # GIVEN
        other_user = "nobody"
        _require_or_skip(
            _can_sudo_as(other_user), f"passwordless sudo to run commands as {other_user}"
        )
        # pytest's tmp_path is under a directory only the current user can enter, and so is the
        # macOS default temporary directory. Use a directory other users can enter, so that only
        # the files' own permissions protect them.
        base_dir = Path(tempfile.mkdtemp(prefix="deadline-fleet-credentials-", dir="/tmp"))
        try:
            base_dir.chmod(0o755)

            def let_other_users_in(credentials_dir: Path) -> None:
                directory = credentials_dir
                while directory != base_dir:
                    directory.chmod(0o755)
                    directory = directory.parent

            runner = self._create_host_configuration_script_runner(
                script="exit 0",
                timeout=300,
                tmp=base_dir,
                queue_handler=queue_handler,
                prepare_credentials_dir=let_other_users_in,
            )
            script_path = runner._fleet_credential_process_path
            assert script_path is not None
            credentials_dir = script_path.parent
            JSONFileCache(working_dir=str(credentials_dir))["botocore-cache"] = {"Version": 1}
            cache_file_path = credentials_dir / "botocore-cache.json"
            readable_path = credentials_dir / "readable.txt"
            readable_path.write_text("readable")
            readable_path.chmod(0o644)

            # WHEN
            readable = _run_as(other_user, ["cat", str(readable_path)])
            denied = {
                "read the script": _run_as(other_user, ["cat", str(script_path)]),
                "run the script": _run_as(other_user, [str(script_path)]),
                "read the cached credentials": _run_as(other_user, ["cat", str(cache_file_path)]),
            }

            # THEN the other user can read an unprotected file in the directory, so the
            # directory isn't what stops them
            assert readable.returncode == 0, readable.stdout
            for action, result in denied.items():
                assert result.returncode != 0, f"{other_user} could {action}: {result.stdout}"
                assert "permission denied" in result.stdout.lower(), (
                    f"expected permission denied when {other_user} tried to {action}, "
                    f"got: {result.stdout}"
                )
        finally:
            shutil.rmtree(base_dir)

    @pytest.mark.skipif(sys.platform != "win32", reason="Uses Windows users and ACLs")
    def test_other_users_cannot_read_fleet_credentials_windows(
        self, queue_handler: QueueHandler, tmp_path: Path
    ):
        """A standard user can't read the credential process script, even when the files in its
        directory inherit read access for standard users."""
        from deadline_worker_agent.file_system_operations import (
            FileSystemPermissionEnum,
            _set_windows_permissions,
        )

        # GIVEN
        def let_users_read(credentials_dir: Path) -> None:
            _set_windows_permissions(
                path=credentials_dir,
                agent_user_permission=FileSystemPermissionEnum.FULL_CONTROL,
                users_group_permission=FileSystemPermissionEnum.READ,
            )

        runner = self._create_host_configuration_script_runner(
            script="exit 0",
            timeout=300,
            tmp=tmp_path,
            queue_handler=queue_handler,
            prepare_credentials_dir=let_users_read,
        )
        script_path = runner._fleet_credential_process_path
        assert script_path is not None
        readable_path = script_path.parent / "readable.txt"
        readable_path.write_text("readable")

        # WHEN
        with _temporary_windows_user() as (username, password):
            results = _read_as_windows_user(username, password, [readable_path, script_path])

        # THEN the user can read a file that inherits the directory's permissions, so the
        # directory isn't what stops them
        assert results[readable_path] is None, results[readable_path]
        assert isinstance(results[script_path], PermissionError), (
            f"expected PermissionError when a standard user read {script_path}, "
            f"got: {results[script_path]!r}"
        )

    def test_script_output_is_typed(
        self,
        tmp_path: Path,
    ):
        """Script output must be emitted as typed Worker/HostConfiguration events.

        Previously these lines reached the logger as plain strings, so
        LogRecordStringTranslationFilter wrapped them in untyped StringLogEvents that
        carried no type, subtype, or resource ids. The output was then impossible to
        filter or to attribute to the worker that produced it.
        """

        # GIVEN a script whose output is unmistakable in the log
        marker = "TYPED-OUTPUT-MARKER"
        if sys.platform == "win32":
            script = f"Write-Output {marker}\r\nexit 0"
        else:
            script = f"echo {marker}\nexit 0"

        handler = RecordCapturingHandler()
        runner = self._create_host_configuration_script_runner(
            script=script,
            timeout=300,
            tmp=tmp_path,
            queue_handler=handler,
        )

        # WHEN
        exit_code = runner.run()

        # THEN
        assert exit_code == 0

        marker_records = [r for r in handler.records if marker in r.getMessage()]
        assert marker_records, f"no log record carried {marker}"

        # Every record carrying the script's output is typed, and none fell through to
        # an untyped StringLogEvent.
        for record in marker_records:
            assert isinstance(record.msg, WorkerHostConfigurationOutputLogEvent), (
                f"expected a typed output event, got {type(record.msg).__name__}"
            )
            assert not isinstance(record.msg, StringLogEvent)

            dd = record.msg.asdict()
            assert dd["type"] == "Worker"
            assert dd["subtype"] == "HostConfiguration"
            assert dd["farm_id"] == "farm-00000000000000000000000000000000"
            assert dd["fleet_id"] == "fleet-00000000000000000000000000000000"
            assert dd["worker_id"] == "worker-00000000000000000000000000000000"

            # The plain-text form stays the bare line, without the
            # "[farm/fleet/worker]" suffix the lifecycle events append.
            assert record.getMessage().strip() == marker

    @pytest.mark.skipif(
        sys.platform != "win32",
        reason="Windows specific test",
    )
    def test_windows_log_file_already_exists(
        self, message_queue: SimpleQueue, queue_handler: QueueHandler, tmp_path: Path
    ):
        # Given
        script = "echo HelloWorld\r\nexit 0"
        expected_logs = ["HelloWorld"]
        timeout = 300

        runner = self._create_host_configuration_script_runner(
            script=script,
            timeout=timeout,
            tmp=tmp_path,
            queue_handler=queue_handler,
        )

        # Pre-create the log file
        log_content = "FOO_BAR_QUX"
        log_path = os.path.join(tmp_path, "host_configuration.log")
        with open(log_path, "w+") as fp:
            fp.write(log_content)

        # When
        exit_code = runner.run()
        run_success = exit_code == 0

        # Then
        assert run_success
        messages = collect_queue_messages(message_queue)

        for log in expected_logs:
            assert any(log in m for m in messages)

        # Make sure the pre-created log content is not found.
        assert not any(log_content in m for m in messages)

    def test_script_and_log_file_access(self, queue_handler: QueueHandler, tmp_path: Path):
        """
        Tests the script file is only accessible by worker agent user.
        On Windows, also check the log file is only accessible by worker agent user.
        """

        # Given
        runner = self._create_host_configuration_script_runner(
            script="echo Hello",
            timeout=300,
            tmp=tmp_path,
            queue_handler=queue_handler,
        )

        # When
        script_file = runner._write_script_file()

        # Then
        if sys.platform != "win32":
            assert os.path.exists(script_file)

            # Verify no read/write/execute access by other users.
            mode = os.stat(script_file).st_mode
            assert not mode & 0o004
            assert not mode & 0o002
            assert not mode & 0o001
        else:
            from deadline_worker_agent.windows.win_admin_runner import _WindowsScriptRunner

            # Need to prepare the file permissions on Windows
            win32_runner = _WindowsScriptRunner(
                script_path=script_file,
                working_directory=runner._session_files_directory,
                logger=runner._log,
            )
            win32_runner._prepare_file_permissions()

            # Test the script file
            _windows_file_permissions_test(script_file)
            # Test the log file
            _windows_file_permissions_test(win32_runner._logfile)

    @pytest.mark.skipif(
        sys.platform == "win32",
        reason="Posix-only test — uses sleep shell command",
    )
    def test_timer_ticker_logs_appear_during_script_execution(
        self,
        message_queue: SimpleQueue,
        queue_handler: QueueHandler,
        tmp_path: Path,
    ) -> None:
        """Verifies that the _HostConfigTimer emits 'Host Config Time' progress logs
        to CloudWatch while the host configuration script is running.

        Uses patched short intervals so the test completes quickly while still
        exercising the real HostConfigurationScriptRunner.run() code path end-to-end.
        """
        # A script that sleeps long enough for at least one ticker interval to fire.
        # With the patched interval of 0.3s and a 1s sleep, we expect multiple ticks.
        script = "sleep 1\nexit 0"
        timeout = 300

        runner = self._create_host_configuration_script_runner(
            script=script,
            timeout=timeout,
            tmp=tmp_path,
            queue_handler=queue_handler,
        )

        with (
            patch.object(_HostConfigTimer, "_NORMAL_INTERVAL_S", 0.3),
            patch.object(_HostConfigTimer, "_ACCELERATED_INTERVAL_S", 0.1),
        ):
            exit_code = runner.run()

        assert exit_code == 0

        messages = collect_queue_messages(message_queue)

        # The timer should have emitted at least one "Host Config Time" progress message
        ticker_messages = [m for m in messages if "Host Config Time" in m]
        assert len(ticker_messages) >= 1, (
            f"Expected at least one ticker message containing 'Host Config Time', "
            f"but found none. All messages: {messages}"
        )

        # Verify the ticker message contains the expected elapsed/remaining format
        for msg in ticker_messages:
            assert "Elapsed:" in msg
            assert "Remaining:" in msg

    @pytest.mark.skipif(
        sys.platform == "win32",
        reason="Posix-only test — uses sleep shell command",
    )
    def test_timer_timeout_expiration_log_appears(
        self,
        message_queue: SimpleQueue,
        queue_handler: QueueHandler,
        tmp_path: Path,
    ) -> None:
        """Verifies that when the host configuration timeout expires while the script
        is still running, the _HostConfigTimer emits a timeout warning log.

        Uses a very short timeout (1s) with a script that sleeps longer (3s) so the
        timer reaches zero and logs the expiration message before the script finishes.
        """
        # Script runs longer than the timeout so the timer hits zero
        script = "sleep 3\nexit 0"
        timeout = 1

        runner = self._create_host_configuration_script_runner(
            script=script,
            timeout=timeout,
            tmp=tmp_path,
            queue_handler=queue_handler,
        )

        with (
            patch.object(_HostConfigTimer, "_NORMAL_INTERVAL_S", 0.3),
            patch.object(_HostConfigTimer, "_ACCELERATED_INTERVAL_S", 0.2),
            patch.object(_HostConfigTimer, "_ACCELERATE_THRESHOLD_S", 60),
        ):
            runner.run()

        messages = collect_queue_messages(message_queue)

        # The timer should have emitted the timeout expiration warning
        timeout_messages = [m for m in messages if "timeout expired" in m.lower()]
        assert len(timeout_messages) >= 1, (
            f"Expected a timeout expiration message containing 'timeout expired', "
            f"but found none. All messages: {messages}"
        )

        # Verify the warning contains the expected details
        timeout_msg = timeout_messages[0]
        assert "Worker may be terminated by the service" in timeout_msg


def _require_or_skip(available: bool, requirement: str) -> None:
    """Skips the test when a requirement isn't available, except on GitHub Actions, where the
    runners provide it and a skipped test would hide a failure."""
    if available:
        return
    if os.environ.get("GITHUB_ACTIONS") == "true":
        pytest.fail(f"This test needs {requirement}, which GitHub Actions runners provide.")
    pytest.skip(f"Needs {requirement}")


def _can_sudo_as(user: str) -> bool:
    try:
        result = subprocess.run(["sudo", "-n", "-u", user, "true"], capture_output=True)
    except FileNotFoundError:
        return False
    return result.returncode == 0


def _run_as(user: str, args: List[str]) -> subprocess.CompletedProcess:
    """Runs args as user, with stderr merged into stdout."""
    return subprocess.run(
        ["sudo", "-n", "-u", user, "--", *args],
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
        cwd="/",
    )


@contextmanager
def _temporary_windows_user() -> Iterator[tuple[str, str]]:
    """Creates a standard local user with a random password, and deletes it afterwards."""
    import pywintypes
    import secrets
    import win32net
    import win32netcon

    username = f"dwa{secrets.token_hex(4)}"
    password = f"Aa1!{secrets.token_urlsafe(24)}"
    try:
        win32net.NetUserAdd(
            None,
            1,
            {
                "name": username,
                "password": password,
                "priv": win32netcon.USER_PRIV_USER,
                "flags": win32netcon.UF_SCRIPT | win32netcon.UF_DONT_EXPIRE_PASSWD,
            },
        )
    except pywintypes.error as e:
        _require_or_skip(False, f"permission to create a local user ({e})")
    try:
        try:
            win32net.NetLocalGroupAddMembers(None, "Users", 3, [{"domainandname": username}])
        except pywintypes.error as e:
            ERROR_MEMBER_IN_ALIAS = 1378
            if e.winerror != ERROR_MEMBER_IN_ALIAS:
                raise
        yield username, password
    finally:
        win32net.NetUserDel(None, username)


def _read_as_windows_user(
    username: str, password: str, paths: List[Path]
) -> Dict[Path, Optional[OSError]]:
    """Reads each path while impersonating the user. Returns the error for each path, or None if
    the user could read it."""
    import win32con
    import win32security

    token = win32security.LogonUser(
        username,
        ".",
        password,
        win32con.LOGON32_LOGON_NETWORK,
        win32con.LOGON32_PROVIDER_DEFAULT,
    )
    results: Dict[Path, Optional[OSError]] = {}
    try:
        win32security.ImpersonateLoggedOnUser(token)
        try:
            for path in paths:
                try:
                    path.read_bytes()
                    results[path] = None
                except OSError as e:
                    results[path] = e
        finally:
            win32security.RevertToSelf()
    finally:
        token.Close()
    return results


def _windows_file_permissions_test(file_path: str) -> None:
    assert sys.platform == "win32"
    import getpass
    import win32con
    import win32security
    import ntsecuritycon

    # Get relevant SIDs
    current_user_sid, _, _ = win32security.LookupAccountName(None, getpass.getuser())
    administrators_sid, _, _ = win32security.LookupAccountName(None, "Administrators")
    users_group_sid, _, _ = win32security.LookupAccountName(None, "Users")

    # Get security descriptor
    sd = win32security.GetFileSecurity(
        str(file_path),
        win32con.DACL_SECURITY_INFORMATION | win32con.OWNER_SECURITY_INFORMATION,
    )
    dacl = sd.GetSecurityDescriptorDacl()

    if dacl is None:
        assert False, "No DACL found - all users have access to the file."

    # Track permissions for allowed entities
    current_user_permissions = 0
    admin_permissions = 0
    other_sids_found = []

    # Explicit check that Users group has no permissions at all
    for i in range(dacl.GetAceCount()):
        ace = dacl.GetAce(i)
        (ace_type, ace_flags), ace_mask, sid = ace

        assert ace_type == ntsecuritycon.ACCESS_ALLOWED_ACE_TYPE, (
            f"Unexpected ace type found for sid {sid}"
        )

        if sid == users_group_sid:
            assert False, (
                f"Users group should not have any permissions, but found ACE with mask: {ace_mask}"
            )

        if sid == current_user_sid:
            current_user_permissions |= ace_mask
        elif sid == administrators_sid:
            admin_permissions |= ace_mask
        else:  # We already checked Users group
            # Keep track of any other SIDs that have access
            other_sids_found.append((win32security.LookupAccountSid(None, sid)[0], ace_mask))

    # Check that no other SIDs have access
    assert not other_sids_found, f"Found unexpected SIDs with access: {other_sids_found}"

    # Define required permissions for current user and admin.
    # This is the scoped down set from checking the underlying application.
    required_permissions = (
        ntsecuritycon.FILE_READ_DATA  # 0x1
        | ntsecuritycon.FILE_WRITE_DATA  # 0x2
        | ntsecuritycon.FILE_APPEND_DATA  # 0x4
        | ntsecuritycon.FILE_READ_EA  # 0x8
        | ntsecuritycon.FILE_WRITE_EA  # 0x10
        | ntsecuritycon.FILE_EXECUTE  # 0x20
        | ntsecuritycon.FILE_DELETE_CHILD  # 0x40
        | ntsecuritycon.FILE_READ_ATTRIBUTES  # 0x80
        | ntsecuritycon.FILE_WRITE_ATTRIBUTES  # 0x100
        | ntsecuritycon.DELETE  # 0x10000
        | ntsecuritycon.READ_CONTROL  # 0x20000
        | ntsecuritycon.WRITE_DAC  # 0x40000
        | ntsecuritycon.WRITE_OWNER  # 0x80000
        | ntsecuritycon.SYNCHRONIZE  # 0x100000
    )

    # Check current user permissions
    assert current_user_permissions == required_permissions, (
        f"Current user does not have correct permissions. Has: {current_user_permissions}, "
        f"Needs: {required_permissions}"
    )

    # Check Administrator group has required permissions.
    assert admin_permissions == required_permissions, (
        f"Administrator does not have correct permissions. Has: {current_user_permissions}, "
        f"Needs: {required_permissions}"
    )

    # Check that inheritance is disabled
    control = sd.GetSecurityDescriptorControl()
    assert control[0] & win32security.SE_DACL_PROTECTED, "DACL should be protected from inheritance"
