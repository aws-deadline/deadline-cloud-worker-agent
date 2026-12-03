# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
from __future__ import annotations

import logging
from datetime import datetime, timedelta, timezone
from typing import Any, cast

from botocore.utils import JSONFileCache

from ..boto import DEADLINE_BOTOCORE_CONFIG, Session
from ..config import Configuration
from ..aws.deadline import (
    DeadlineRequestUnrecoverableError,
    assume_fleet_role_for_worker,
)
from .boto3_sessions import BaseBoto3Session, SettableCredentials
from .credentials_refresher import AwsCredentialsRefresher
from .temporary_credentials import TemporaryCredentials
from ..log_messages import (
    FilesystemLogEvent,
    FilesystemLogEventOp,
    AwsCredentialsLogEvent,
    AwsCredentialsLogEventOp,
)

_logger = logging.getLogger(__name__)

STARTUP_MIN_CREDENTIALS_LIFETIME = AwsCredentialsRefresher.MIN_MANDATORY_REFRESH_TIMEOUT
"""Cached credentials loaded at startup are refreshed if they expire sooner than this.

A refresh that fails here is not fatal: the cached credentials are kept while they are valid.
In the AwsCredentialsRefresher, a refresh that fails is fatal, and so is one that succeeds but
leaves less than the mandatory refresh timeout. Refreshing here gives the worker one attempt
that is not fatal before the refresher's first scheduled refresh. The value equals the
refresher's mandatory refresh timeout.
"""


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
        else:
            # Cached credentials that are close to expiry must be refreshed now. Otherwise
            # the first API calls after startup can be signed with credentials that expire
            # before the AwsCredentialsRefresher's first scheduled refresh.
            self.ensure_credentials_valid_for(STARTUP_MIN_CREDENTIALS_LIFETIME)

    def time_until_expiry(self) -> timedelta:
        """Returns how long until this Session's credentials expire. Negative if they already have."""
        credentials_object = cast(SettableCredentials, self.get_credentials())
        return credentials_object.expiry - datetime.now(timezone.utc)

    def ensure_credentials_valid_for(self, min_lifetime: timedelta) -> bool:
        """Refresh this Session's credentials if they expire in less than min_lifetime.

        If the refresh fails while the current credentials are still valid, then a warning is
        logged and the current credentials are kept. The next attempt is the
        AwsCredentialsRefresher's next scheduled refresh, and it is the only one: if that
        refresh fails, the refresher invokes its failure callback and the worker stops.
        If the current credentials have already expired, then the failure is re-raised.

        Returns:
            bool -- True if the credentials expire in min_lifetime or later after this call.

        Raises:
            DeadlineRequestUnrecoverableError -- When the refresh failed and the current
            credentials have expired.
        """
        time_remaining = self.time_until_expiry()
        if time_remaining >= min_lifetime:
            return True

        _logger.info(
            AwsCredentialsLogEvent(
                op=AwsCredentialsLogEventOp.REFRESH,
                resource=self._worker_id,
                message=(
                    f"Worker AWS Credentials expire in {int(time_remaining.total_seconds())}s, "
                    f"less than the required {int(min_lifetime.total_seconds())}s. Refreshing them now."
                ),
            )
        )
        try:
            self.refresh_credentials()
        except DeadlineRequestUnrecoverableError as e:
            if cast(SettableCredentials, self.get_credentials()).are_expired():
                raise
            _logger.warning(
                AwsCredentialsLogEvent(
                    op=AwsCredentialsLogEventOp.REFRESH,
                    resource=self._worker_id,
                    message=f"Could not refresh Worker AWS Credentials; continuing with the current ones: {e}",
                )
            )

        return self.time_until_expiry() >= min_lifetime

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
        temporary_creds.cache(cache=self._file_cache, cache_key=self._creds_filename)
        credentials_object.set_credentials(temporary_creds.to_deadline())

        _logger.info(
            AwsCredentialsLogEvent(
                op=AwsCredentialsLogEventOp.QUERY,
                resource=self._worker_id,
                message="Obtained temporary Worker AWS Credentials.",
                expiry=str(temporary_creds.expiry_time),
            )
        )
        _logger.info(
            FilesystemLogEvent(
                op=FilesystemLogEventOp.WRITE,
                filepath=str(self._file_cache._convert_cache_key(self._creds_filename)),
                message="Worker AWS Credentials cached.",
            )
        )
