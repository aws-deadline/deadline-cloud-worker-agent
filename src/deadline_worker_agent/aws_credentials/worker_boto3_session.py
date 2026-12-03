# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
from __future__ import annotations

import logging
import time
from pathlib import Path
from typing import Any, cast

from botocore.utils import JSONFileCache

from ..boto import DEADLINE_BOTOCORE_CONFIG, Session
from ..config import Configuration
from ..aws.deadline import (
    DeadlineRequestUnrecoverableError,
    assume_fleet_role_for_worker,
)
from .boto3_sessions import BaseBoto3Session, SettableCredentials
from .temporary_credentials import TemporaryCredentials
from ..log_messages import (
    FilesystemLogEvent,
    FilesystemLogEventOp,
    AwsCredentialsLogEvent,
    AwsCredentialsLogEventOp,
)

_logger = logging.getLogger(__name__)

_CACHE_WRITE_ATTEMPTS = 5
_CACHE_WRITE_RETRY_DELAY_SECONDS = 0.2


class WorkerBoto3Session(BaseBoto3Session):
    """A Boto3 Session that contains Fleet Role AWS Credentials for use by the Worker
    Agent when performing actions on its own behalf (e.g. querying for work, writing logs, etc).

    Calling WorkerBoto3Session.refresh_credentials() will cause a service call to AssumeFleetRoleForWorker
    and this Session's AWS Credentials will be updated with the result.
    """

    def __init__(
        self,
        *,
        bootstrap_session: Session,
        config: Configuration,
        worker_id: str,
    ) -> None:
        super().__init__()

        self._bootstrap_session = bootstrap_session
        self._file_cache = JSONFileCache(working_dir=config.worker_credentials_dir)
        self._creds_filename = f"{worker_id}"  # note: .json extension added by JSONFileCache
        self._worker_credentials_dir = config.worker_credentials_dir

        self._farm_id = config.farm_id
        self._fleet_id = config.fleet_id
        self._worker_id = worker_id

        # Worker Agent credentials may be retained on disk for resilience to unexpected
        # application exits (e.g. crashes). Load them if we have them; they may be expired
        # so check for expiry and force a refresh if they are.
        credentials_object = cast(SettableCredentials, self.get_credentials())
        if initial_credentials := TemporaryCredentials.from_cache(
            cache=self._file_cache, cache_key=self._creds_filename
        ):
            credentials_object.set_credentials(initial_credentials.to_deadline())

        if credentials_object.are_expired():
            # May raise an exception
            self.refresh_credentials()

    @property
    def credentials_file_path(self) -> Path:
        """The file where the Fleet Role AWS Credentials are cached, in the JSON format that an
        AWS profile's credential_process setting expects. Each refresh rewrites it."""
        return Path(self._worker_credentials_dir) / f"{self._creds_filename}.json"

    def refresh_credentials(self) -> None:
        """Attempt a refresh of the AWS Credentials stored in this Session by
        calling the AssumeFleetRoleForWorker API.

        If successful, then:
        1. Update the credentials stored in this Session; and
        2. Persist the retrieved credentials to disk.

        Raises:
           DeadlineRequestUnrecoverableError -- When we could not obtain new credentials
           for any reason.
        """

        credentials_object = cast(SettableCredentials, self.get_credentials())
        if credentials_object.are_expired():
            session = self._bootstrap_session
        else:
            session = self

        _logger.info(
            AwsCredentialsLogEvent(
                op=AwsCredentialsLogEventOp.QUERY,
                resource=self._worker_id,
                message="Requesting AWS Credentials",
            )
        )

        def _assume(boto_session: Session) -> Any:
            deadline_client = boto_session.client("deadline", config=DEADLINE_BOTOCORE_CONFIG)
            return assume_fleet_role_for_worker(
                deadline_client=deadline_client,
                farm_id=self._farm_id,
                fleet_id=self._fleet_id,
                worker_id=self._worker_id,
            )

        try:
            response = _assume(session)
        except DeadlineRequestUnrecoverableError as e:
            # If credentials expired during the call (e.g. machine hibernated/slept between
            # the are_expired() check and the API call), retry with bootstrap credentials.
            #
            # NOTE: are_expired() is a heuristic, not proof of the failure's cause. We can't tell
            # from the error alone whether it was caused by expiry, so we infer it from the clock.
            # A genuine AccessDeniedException (e.g. policy change, role deletion) that happens to
            # coincide with expiry will also be retried here rather than surfacing immediately.
            if credentials_object.are_expired() and session is not self._bootstrap_session:
                _logger.warning(
                    AwsCredentialsLogEvent(
                        op=AwsCredentialsLogEventOp.QUERY,
                        resource=self._worker_id,
                        message="Credentials expired during refresh (possible hibernate/sleep). Retrying with bootstrap credentials.",
                    )
                )
                response = _assume(self._bootstrap_session)
            else:
                # Re-raise to let the caller know, and handle the exception.
                raise e from None

        try:
            temporary_creds = TemporaryCredentials.from_deadline_assume_role_response(
                response=cast(dict[str, Any], response),
                credentials_required=True,
                api_name="AssumeFleetRoleForWorker",
            )
        except (KeyError, TypeError, ValueError) as e:
            # Something was bad with the response. That's unrecoverable.
            raise DeadlineRequestUnrecoverableError(e)

        assert temporary_creds is not None  # For type checker
        credentials_object.set_credentials(temporary_creds.to_deadline())

        _logger.info(
            AwsCredentialsLogEvent(
                op=AwsCredentialsLogEventOp.QUERY,
                resource=self._worker_id,
                message="Obtained temporary Worker AWS Credentials.",
                expiry=str(temporary_creds.expiry_time),
            )
        )
        self._cache_credentials(temporary_creds)

    def _cache_credentials(self, temporary_creds: TemporaryCredentials) -> None:
        """Writes the credentials to the cache file, retrying briefly if the write fails.

        Other processes read the cache file through the host configuration script's credential
        process. botocore versions that replace the file atomically fail the write on Windows
        while a reader holds it open; readers hold it only briefly, so a short retry gets the new
        credentials to them before the old ones expire. (Older botocore versions rewrite the file
        in place instead, so a reader can rarely see a partial file and must retry.) If every
        attempt fails, log rather than raise: the new credentials are already in memory, and
        raising would stop the refresh schedule.
        """
        for attempt in range(1, _CACHE_WRITE_ATTEMPTS + 1):
            temp_files_before = self._cache_temp_files()
            try:
                temporary_creds.cache(cache=self._file_cache, cache_key=self._creds_filename)
            except OSError as e:
                # botocore writes a temporary file and then replaces the cache file with it. When
                # the replace fails, the temporary file, which holds the new credentials, stays.
                self._remove_cache_temp_files(keep=temp_files_before)
                if attempt < _CACHE_WRITE_ATTEMPTS:
                    time.sleep(_CACHE_WRITE_RETRY_DELAY_SECONDS * attempt)
                    continue
                _logger.warning(
                    FilesystemLogEvent(
                        op=FilesystemLogEventOp.WRITE,
                        filepath=str(self.credentials_file_path),
                        message=(
                            f"Failed to cache Worker AWS Credentials after {attempt} attempts: {e}"
                        ),
                    )
                )
                return
            _logger.info(
                FilesystemLogEvent(
                    op=FilesystemLogEventOp.WRITE,
                    filepath=str(self.credentials_file_path),
                    message="Worker AWS Credentials cached.",
                )
            )
            return

    def _cache_temp_files(self) -> set[Path]:
        """Returns the temporary files that botocore's JSONFileCache has left in the cache
        directory."""
        try:
            return set(Path(self._worker_credentials_dir).glob("*.tmp"))
        except OSError:
            return set()

    def _remove_cache_temp_files(self, *, keep: set[Path]) -> None:
        """Removes temporary files in the cache directory, except those in keep."""
        for temp_file in self._cache_temp_files() - keep:
            try:
                temp_file.unlink()
            except OSError as e:
                _logger.warning(
                    FilesystemLogEvent(
                        op=FilesystemLogEventOp.DELETE,
                        filepath=str(temp_file),
                        message=f"Failed to remove a temporary Worker AWS Credentials file: {e}",
                    )
                )
