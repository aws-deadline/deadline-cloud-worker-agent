# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.

import threading

import pytest
from unittest.mock import MagicMock, patch
from datetime import timedelta, datetime, timezone

from deadline_worker_agent.aws_credentials.boto3_sessions import SettableCredentials
from deadline_worker_agent.aws_credentials.credentials_refresher import AwsCredentialsRefresher
import deadline_worker_agent.aws_credentials.credentials_refresher as refresher_mod
from deadline_worker_agent.aws.deadline import (
    DeadlineRequestInterrupted,
    DeadlineRequestConditionallyRecoverableError,
    DeadlineRequestUnrecoverableError,
    DeadlineRequestError,
)


class TestAwsCredentialRefresherInit:
    def test_success(self) -> None:
        # GIVEN
        session = MagicMock()
        callback = MagicMock()
        resource = dict(queue_id="queue-1234")
        # intentionally different from defaults
        advisory = timedelta(minutes=60)
        mandatory = timedelta(minutes=30)

        # WHEN
        refresher = AwsCredentialsRefresher(
            resource=resource,
            session=session,
            failure_callback=callback,
            advisory_refresh_timeout=advisory,
            mandatory_refresh_timeout=mandatory,
        )

        # THEN
        assert refresher._session is session
        assert refresher._resource == resource
        assert refresher._advisory_refresh_timeout == advisory
        assert refresher._mandatory_refresh_timeout == mandatory
        assert refresher._timer is None

    def test_time_to_expiry(self) -> None:
        # GIVEN
        session = MagicMock()
        callback = MagicMock()
        resource = dict(queue_id="queue-1234")
        refresher = AwsCredentialsRefresher(
            resource=resource,
            session=session,
            failure_callback=callback,
        )
        credentials = SettableCredentials()
        now_start = datetime.now(timezone.utc)
        credentials.expiry = now_start + timedelta(minutes=10)
        session.get_credentials.return_value = credentials

        # WHEN
        time_now, time_expired = refresher._credentials_time_to_expiry()

        # THEN
        assert time_now >= now_start
        # generous rounding for accuracy in this test...
        assert time_now <= (now_start + timedelta(minutes=1))
        assert time_expired == (credentials.expiry - time_now)

    @pytest.mark.parametrize(
        "time_remaining, expected_refresh_seconds",
        [
            # Note: advisory is 15 minutes by default
            pytest.param(timedelta(minutes=20), 5 * 60, id="outside advisory period"),
            pytest.param(timedelta(minutes=5), 60, id="inside advisory period"),
            pytest.param(timedelta(seconds=61), 60, id="just over one minute remaining"),
            pytest.param(timedelta(minutes=1), 0, id="one minute remaining"),
            pytest.param(timedelta(seconds=28), 0, id="expires before the next retry"),
            pytest.param(timedelta(seconds=-5), 0, id="already expired"),
        ],
    )
    def test_set_timer(self, time_remaining: timedelta, expected_refresh_seconds: int) -> None:
        # GIVEN
        session = MagicMock()
        callback = MagicMock()
        resource = dict(resource="queue-1234")
        refresher = AwsCredentialsRefresher(
            resource=resource,
            session=session,
            failure_callback=callback,
        )
        time_now = datetime.now(timezone.utc)
        mock_timer_initial = MagicMock()
        refresher._timer = mock_timer_initial

        with patch.object(refresher_mod, "Timer", MagicMock()) as mock_timer_cls:
            mock_timer = mock_timer_cls.return_value
            # WHEN
            refresher._set_timer(time_now, time_remaining)

            # THEN
            mock_timer_initial.cancel.assert_called_once()
            mock_timer_cls.assert_called_once_with(expected_refresh_seconds, refresher._refresh)
            mock_timer.start.assert_called_once()

    def test_enter(self) -> None:
        # Entering the context manager should setup a timer.

        # GIVEN
        session = MagicMock()
        callback = MagicMock()
        resource = dict(queue_id="queue-1234")
        with patch.object(AwsCredentialsRefresher, "_set_timer") as mock_set_timer:
            refresher = AwsCredentialsRefresher(
                resource=resource,
                session=session,
                failure_callback=callback,
            )

            # WHEN
            refresher.__enter__()

            # THEN
            mock_set_timer.assert_called_once()

    def test_exit(self) -> None:
        # Exiting the context manager should cancel any existing timer

        # GIVEN
        session = MagicMock()
        callback = MagicMock()
        resource = dict(queue_id="queue-1234")
        refresher = AwsCredentialsRefresher(
            resource=resource,
            session=session,
            failure_callback=callback,
        )
        mock_timer = MagicMock()
        refresher._timer = mock_timer
        refresher._context_count = 1

        # WHEN
        refresher.__exit__(MagicMock(), MagicMock(), MagicMock())

        # THEN
        mock_timer.cancel.assert_called_once()
        assert refresher._timer is None

    def test_refresh_success(self) -> None:
        # Test the happy-path of refresh -- we call refresh on the session, and
        # then set a new timer.

        # GIVEN
        session = MagicMock()
        callback = MagicMock()
        resource = dict(queue_id="queue-1234")
        time_now = datetime.now(timezone.utc)
        time_remaining = timedelta(minutes=60)

        with (
            patch.object(
                AwsCredentialsRefresher, "_credentials_time_to_expiry"
            ) as mock_time_to_expiry,
            patch.object(AwsCredentialsRefresher, "_set_timer") as mock_set_timer,
        ):
            mock_time_to_expiry.return_value = (time_now, time_remaining)

            refresher = AwsCredentialsRefresher(
                resource=resource,
                session=session,
                failure_callback=callback,
            )

            # The timer only runs while the context is entered.
            refresher._context_count = 1

            # WHEN
            refresher._refresh()

            # THEN
            mock_set_timer.assert_called_once_with(time_now, time_remaining)

    def test_refresh_remaining_less_than_mandatory(self) -> None:
        # Test that if we have less time remaining than the mandatory timeout period
        # that we invoke the callback with a TimeoutError

        # GIVEN
        session = MagicMock()
        callback = MagicMock()
        resource = dict(queue_id="queue-1234")
        time_now = datetime.now(timezone.utc)
        time_remaining = timedelta(minutes=5)  # Less than 10mins => mandatory timeout
        credentials = SettableCredentials()
        credentials.expiry = time_now + time_remaining
        session.get_credentials.return_value = credentials

        with (
            patch.object(
                AwsCredentialsRefresher, "_credentials_time_to_expiry"
            ) as mock_time_to_expiry,
            patch.object(AwsCredentialsRefresher, "_set_timer"),
        ):
            mock_time_to_expiry.return_value = (time_now, time_remaining)

            refresher = AwsCredentialsRefresher(
                resource=resource,
                session=session,
                failure_callback=callback,
            )

            # WHEN
            refresher._refresh()

            # THEN
            callback.assert_called_once()
            assert len(callback.call_args.args) == 1
            callback_first_call_arg = callback.call_args.args[0]
            assert isinstance(callback_first_call_arg, TimeoutError)
            assert callback_first_call_arg.args[0] == credentials.expiry

    @pytest.mark.parametrize(
        "exception, invokes_callback",
        [
            pytest.param(DeadlineRequestInterrupted(Exception("inner")), False, id="interrupted"),
            pytest.param(
                DeadlineRequestUnrecoverableError(Exception("inner")), True, id="unrecoverable"
            ),
            pytest.param(DeadlineRequestError(Exception("inner")), True, id="generic error"),
        ],
    )
    def test_terminal_exception(self, exception: Exception, invokes_callback: bool) -> None:
        # Test that when the session's refresh_credentials raises certain exceptions then
        # we cease trying to refresh, and sometimes invoke the callback

        # GIVEN
        session = MagicMock()
        callback = MagicMock()
        resource = dict(queue_id="queue-1234")
        time_now = datetime.now(timezone.utc)
        time_remaining = timedelta(minutes=60)

        with (
            patch.object(
                AwsCredentialsRefresher, "_credentials_time_to_expiry"
            ) as mock_time_to_expiry,
            patch.object(AwsCredentialsRefresher, "_set_timer") as mock_set_timer,
        ):
            mock_time_to_expiry.return_value = (time_now, time_remaining)

            refresher = AwsCredentialsRefresher(
                resource=resource,
                session=session,
                failure_callback=callback,
            )
            session.refresh_credentials.side_effect = exception

            # WHEN
            refresher._refresh()

            # THEN
            mock_time_to_expiry.assert_not_called()
            mock_set_timer.assert_not_called()
            if invokes_callback:
                callback.assert_called_once_with(exception)
            else:
                callback.assert_not_called()

    @pytest.mark.parametrize(
        "exception, invokes_callback",
        [
            pytest.param(
                DeadlineRequestConditionallyRecoverableError(Exception("inner")),
                False,
                id="conditional",
            ),
        ],
    )
    def test_conditional_exception(self, exception: Exception, invokes_callback: bool) -> None:
        # Test that when the session's refresh_credentials raises a conditionally recoverable error
        # that we invoke the callback, but still do the regular flow to retry continuing.

        # GIVEN
        session = MagicMock()
        callback = MagicMock()
        resource = dict(queue_id="queue-1234")
        time_now = datetime.now(timezone.utc)
        time_remaining = timedelta(minutes=60)

        with (
            patch.object(
                AwsCredentialsRefresher, "_credentials_time_to_expiry"
            ) as mock_time_to_expiry,
            patch.object(AwsCredentialsRefresher, "_set_timer") as mock_set_timer,
        ):
            mock_time_to_expiry.return_value = (time_now, time_remaining)

            refresher = AwsCredentialsRefresher(
                resource=resource,
                session=session,
                failure_callback=callback,
            )
            session.refresh_credentials.side_effect = exception

            # The timer only runs while the context is entered.
            refresher._context_count = 1

            # WHEN
            refresher._refresh()

            # THEN
            callback.assert_called_once_with(exception)

            mock_time_to_expiry.assert_called_once()
            mock_set_timer.assert_called_once()


class TestRefreshAfterExit:
    def test_exit_during_refresh_leaves_no_timer(self) -> None:
        # A refresh that is still in flight when the context is fully exited must not
        # arm a new timer: nothing would cancel it, and as a non-daemon thread it would
        # keep the process from exiting.

        # GIVEN credentials with 30 s left, so entering the context refreshes immediately,
        # and a refresh that blocks until the context has been exited.
        credentials = SettableCredentials()
        credentials.expiry = datetime.now(timezone.utc) + timedelta(seconds=30)
        session = MagicMock()
        session.get_credentials.return_value = credentials
        in_flight = threading.Event()
        exited = threading.Event()

        def slow_refresh() -> None:
            in_flight.set()
            assert exited.wait(timeout=5)
            credentials.expiry = datetime.now(timezone.utc) + timedelta(hours=1)

        session.refresh_credentials.side_effect = slow_refresh
        refresher = AwsCredentialsRefresher(
            resource={"resource": "worker-1234"},
            session=session,
            failure_callback=MagicMock(),
        )

        # WHEN the owner exits while the refresh is in flight
        with refresher:
            assert in_flight.wait(timeout=5)
            refresh_thread = refresher._timer
        exited.set()
        assert refresh_thread is not None
        refresh_thread.join(timeout=5)

        # THEN the refresh completed and nothing is left scheduled
        assert not refresh_thread.is_alive()
        session.refresh_credentials.assert_called_once()
        leaked = refresher._timer
        if leaked is not None:
            leaked.cancel()
        assert leaked is None

    def test_refresh_while_entered_reschedules(self) -> None:
        # GIVEN an entered refresher whose refresh succeeds
        credentials = SettableCredentials()
        credentials.expiry = datetime.now(timezone.utc) + timedelta(hours=1)
        session = MagicMock()
        session.get_credentials.return_value = credentials
        refresher = AwsCredentialsRefresher(
            resource={"resource": "worker-1234"},
            session=session,
            failure_callback=MagicMock(),
        )

        with patch.object(refresher_mod, "Timer", MagicMock()) as mock_timer_cls:
            with refresher:
                mock_timer_cls.reset_mock()

                # WHEN
                refresher._refresh()

                # THEN a new timer is armed for the start of the advisory period
                mock_timer_cls.assert_called_once()
                assert mock_timer_cls.call_args.args[0] == pytest.approx(45 * 60, abs=5)
