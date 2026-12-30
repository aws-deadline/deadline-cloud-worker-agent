# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.

from __future__ import annotations
from datetime import timedelta

from ..._runtime_attribution import attribute_to_runtime, runtime_attribution
from ..session import Session
from .action_definition import SessionActionDefinition
from ..errors import CancelationError


class OpenjdAction(SessionActionDefinition):
    """Common base class for Open Job Description session actions"""

    _current_action_cancel_sent = False

    def cancel(self, *, session: Session, time_limit: timedelta | None = None) -> None:
        if self._current_action_cancel_sent:
            return

        try:
            session.runtime.cancel_action(time_limit=time_limit)
        except RuntimeError as e:
            err: CancelationError
            if action_status := session.runtime.action_status:
                action_state = action_status.state
                err = CancelationError(
                    f"Could not cancel {self.id}. It completed as {action_state.name}"
                )
            else:
                err = CancelationError(f"Could not cancel {self.id}. No action was run")
            # "from None" hides the chain that runtime_attribution() walks, so copy the
            # runtime attribution onto the new error directly.
            if (attribution := runtime_attribution(e)) is not None:
                attribute_to_runtime(
                    err, runtime_kind=attribution.runtime_kind, session_id=attribution.session_id
                )
            raise err from None
        finally:
            self._current_action_cancel_sent = True

    cancel.__doc__ = SessionActionDefinition.cancel.__doc__
