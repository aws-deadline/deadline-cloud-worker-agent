# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.

from __future__ import annotations
from concurrent.futures import Executor
from datetime import timedelta
from unittest.mock import Mock
from deadline_worker_agent.sessions import Session
import re

from openjd.sessions import ActionState, ActionStatus
import pytest

from deadline_worker_agent._runtime_attribution import (
    RuntimeAttribution,
    attribute_to_runtime,
    runtime_attribution,
)
from deadline_worker_agent.sessions.actions.openjd_action import OpenjdAction
from deadline_worker_agent.sessions.errors import CancelationError
from deadline_worker_agent.log_messages import SessionActionLogKind


class DerivedOpenjdAction(OpenjdAction):
    def __init__(self, *, id: str) -> None:
        super().__init__(id=id, action_log_kind=SessionActionLogKind.TASK_RUN)
        self.start_mock = Mock()

    def start(self, *, session: Session, executor: Executor) -> None:
        pass

    def human_readable(self) -> str:
        return "not important to test"


@pytest.fixture
def session() -> Mock:
    return Mock()


class TestCancel:
    """Tests for the OpenjdAction.cancel() method"""

    @pytest.fixture(
        params=(
            timedelta(minutes=1),
            timedelta(seconds=15),
            None,
        ),
        ids=(
            "timeout-1min",
            "timeout-15sec",
            "timeout-None",
        ),
    )
    def time_limit(self, request: pytest.FixtureRequest) -> timedelta | None:
        return request.param

    def test_calls_openjd_session_cancel_action(
        self,
        session: Mock,
        time_limit: timedelta | None,
    ) -> None:
        """Tests that when calling OpenjdAction.cancel(), the session's Open Job Description session action is
        canceled"""

        # GIVEN
        action = DerivedOpenjdAction(id="my-id")

        # WHEN
        action.cancel(session=session, time_limit=time_limit)

        # THEN
        session.runtime.cancel_action.assert_called_once_with(time_limit=time_limit)

    @pytest.mark.parametrize(
        argnames="action_status",
        argvalues=(
            ActionStatus(state=ActionState.FAILED),
            ActionStatus(state=ActionState.SUCCESS),
            None,
        ),
        ids=(
            "failed",
            "success",
            "not-run",
        ),
    )
    def test_handles_runtime_errors(
        self,
        session: Mock,
        time_limit: timedelta | None,
        action_status: ActionStatus | None,
    ) -> None:
        """Tests that when calling OpenjdAction.cancel(), the session's Open Job Description session action is
        canceled"""

        # GIVEN
        action = DerivedOpenjdAction(id="my-id")
        error_msg = "error msg"
        session.runtime.cancel_action.side_effect = RuntimeError(error_msg)
        session.runtime.action_status = action_status

        with pytest.raises(CancelationError) as raise_ctx:
            # WHEN
            action.cancel(session=session, time_limit=time_limit)

        # THEN
        session.runtime.cancel_action.assert_called_once()
        if action_status:
            raise_ctx.match(
                re.escape(
                    f"Could not cancel {action.id}. It completed as {action_status.state.name}"
                )
            )
        else:
            raise_ctx.match(re.escape(f"Could not cancel {action.id}. No action was run"))

    @pytest.mark.parametrize(
        argnames=("action_status", "expected_message"),
        argvalues=(
            pytest.param(
                ActionStatus(state=ActionState.FAILED),
                "Could not cancel my-id. It completed as FAILED",
                id="completed",
            ),
            pytest.param(None, "Could not cancel my-id. No action was run", id="not-run"),
        ),
    )
    def test_cancelation_error_keeps_runtime_attribution(
        self,
        session: Mock,
        action_status: ActionStatus | None,
        expected_message: str,
    ) -> None:
        """Tests that the CancelationError raised for a runtime error from cancel_action carries
        the runtime attribution of that error, while still suppressing the error's traceback"""

        # GIVEN
        action = DerivedOpenjdAction(id="my-id")
        # Tagged the same way convert_runtime_crashes tags errors escaping a runtime adapter
        runtime_error = RuntimeError("binding error")
        attribute_to_runtime(runtime_error, runtime_kind="rust", session_id="session-1234")
        session.runtime.cancel_action.side_effect = runtime_error
        session.runtime.action_status = action_status

        with pytest.raises(CancelationError, match=f"^{re.escape(expected_message)}$") as raise_ctx:
            # WHEN
            action.cancel(session=session)

        # THEN
        assert runtime_attribution(raise_ctx.value) == RuntimeAttribution(
            runtime_kind="rust", session_id="session-1234"
        )
        assert raise_ctx.value.__cause__ is None
        assert raise_ctx.value.__suppress_context__ is True
        assert action._current_action_cancel_sent is True

    def test_cancelation_error_without_runtime_attribution(self, session: Mock) -> None:
        """Tests that a runtime error without an attribution yields an unattributed
        CancelationError"""

        # GIVEN
        action = DerivedOpenjdAction(id="my-id")
        session.runtime.cancel_action.side_effect = RuntimeError("binding error")
        session.runtime.action_status = None

        with pytest.raises(
            CancelationError, match=r"^Could not cancel my-id\. No action was run$"
        ) as raise_ctx:
            # WHEN
            action.cancel(session=session)

        # THEN
        assert runtime_attribution(raise_ctx.value) is None
