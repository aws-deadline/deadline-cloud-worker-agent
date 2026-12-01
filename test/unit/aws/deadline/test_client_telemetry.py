# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.


from unittest.mock import patch, MagicMock
import pytest
from dataclasses import asdict

import deadline_worker_agent.aws.deadline as deadline_mod
from deadline_worker_agent.aws.deadline import (
    record_success_fail_telemetry_event,
    record_worker_start_telemetry_event,
    record_sync_inputs_telemetry_event,
    record_sync_outputs_telemetry_event,
    record_uncaught_exception_telemetry_event,
    record_runtime_selection_telemetry_event,
    record_runtime_failure_telemetry_event,
    record_runtime_construction_telemetry_event,
    _get_deadline_telemetry_client,
)
from deadline_worker_agent.capabilities import Capabilities
from deadline.job_attachments.progress_tracker import SummaryStatistics


def test_record_worker_start_telemetry_event():
    """
    Tests that when record_worker_start_telemetry_event() is called, the correct
    event type and details are passed to the telemetry client's record_event() method.
    """
    mock_telemetry_client = MagicMock()

    with patch.object(deadline_mod, "_get_deadline_telemetry_client") as mock_get_telemetry_client:
        mock_get_telemetry_client.return_value = mock_telemetry_client

        # GIVEN
        caps = Capabilities(
            amounts={"amount.a": 2, "amount.b": 99},
            attributes={"attr.a": ["z"], "attr.b": ["c"]},
        )
        # WHEN
        record_worker_start_telemetry_event(caps)

    # THEN
    mock_telemetry_client.record_event.assert_called_with(
        event_type="com.amazon.rum.deadline.worker_agent.start",
        event_details={
            "amounts": {"amount.a": 2, "amount.b": 99},
            "attributes": {"attr.a": ["z"], "attr.b": ["c"]},
        },
    )


def test_record_sync_inputs_telemetry_event():
    """
    Tests that when record_sync_inputs_telemetry_event() is called, the correct
    event type and details are passed to the telemetry client's record_event() method.
    """
    mock_telemetry_client = MagicMock()

    with patch.object(deadline_mod, "_get_deadline_telemetry_client") as mock_get_telemetry_client:
        mock_get_telemetry_client.return_value = mock_telemetry_client
        # GIVEN
        summary_stats = SummaryStatistics(
            total_time=8,
            total_files=10,
            total_bytes=1000,
            processed_files=8,
            processed_bytes=800,
            skipped_files=2,
            skipped_bytes=200,
            transfer_rate=100,
        )
        # WHEN
        record_sync_inputs_telemetry_event(
            queue_id="queue-test",
            summary=summary_stats,
        )

    # THEN
    mock_telemetry_client.record_event.assert_called_with(
        event_type="com.amazon.rum.deadline.worker_agent.sync_inputs_summary",
        event_details={
            "total_time": 8,
            "total_files": 10,
            "total_bytes": 1000,
            "processed_files": 8,
            "processed_bytes": 800,
            "skipped_files": 2,
            "skipped_bytes": 200,
            "transfer_rate": 100.0,
            "queue_id": "queue-test",
        },
    )


def test_record_sync_outputs_telemetry_event():
    """
    Tests that when record_sync_outputs_telemetry_event() is called, the correct
    event type and details are passed to the telemetry client's record_event() method.
    """
    mock_telemetry_client = MagicMock()

    with patch.object(deadline_mod, "_get_deadline_telemetry_client") as mock_get_telemetry_client:
        mock_get_telemetry_client.return_value = mock_telemetry_client
        # GIVEN
        summary_stats = SummaryStatistics(
            total_time=8,
            total_files=10,
            total_bytes=1000,
            processed_files=8,
            processed_bytes=800,
            skipped_files=2,
            skipped_bytes=200,
            transfer_rate=100,
        )
        # WHEN
        record_sync_outputs_telemetry_event(
            queue_id="queue-test",
            summary=summary_stats,
        )

    # THEN
    mock_telemetry_client.record_event.assert_called_with(
        event_type="com.amazon.rum.deadline.worker_agent.sync_outputs_summary",
        event_details={
            "total_time": 8,
            "total_files": 10,
            "total_bytes": 1000,
            "processed_files": 8,
            "processed_bytes": 800,
            "skipped_files": 2,
            "skipped_bytes": 200,
            "transfer_rate": 100.0,
            "queue_id": "queue-test",
        },
    )


def test_record_attachment_upload_telemetry_event():
    """
    Tests that when record_attachment_upload_telemetry_event() is called, the correct
    event type and details are passed to the telemetry client's record_event() method.
    """
    mock_telemetry_client = MagicMock()

    with patch.object(deadline_mod, "_get_deadline_telemetry_client") as mock_get_telemetry_client:
        mock_get_telemetry_client.return_value = mock_telemetry_client
        # GIVEN
        summary_stats1 = SummaryStatistics(
            total_time=5,
            total_files=4,
            total_bytes=400,
            processed_files=3,
            processed_bytes=300,
            skipped_files=1,
            skipped_bytes=100,
            transfer_rate=60,
        )
        summary_stats2 = SummaryStatistics(
            total_time=3,
            total_files=3,
            total_bytes=300,
            processed_files=2,
            processed_bytes=200,
            skipped_files=1,
            skipped_bytes=100,
            transfer_rate=66.67,
        )
        upload_summaries = [summary_stats1, summary_stats2]

        # WHEN
        deadline_mod.record_attachment_upload_telemetry_event(
            queue_id="queue-test",
            upload_summaries=upload_summaries,
        )

    # THEN
    # Verify the aggregated summary is calculated correctly
    expected_aggregate = {
        "total_time": 8.0,  # 5 + 3
        "total_files": 7,  # 4 + 3
        "total_bytes": 700,  # 400 + 300
        "processed_files": 5,  # 3 + 2
        "processed_bytes": 500,  # 300 + 200
        "skipped_files": 2,  # 1 + 1
        "skipped_bytes": 200,  # 100 + 100
        "transfer_rate": 62.5,  # 500 / 8
    }

    mock_telemetry_client.record_event.assert_called_with(
        event_type="com.amazon.rum.deadline.worker_agent.attachment_upload_summary",
        event_details={
            "queue_id": "queue-test",
            "upload_summary": expected_aggregate,
            "upload_summaries": [asdict(summary_stats1), asdict(summary_stats2)],
        },
    )


def test_record_uncaught_exception_telemetry_event():
    """
    Tests that when record_uncaught_exception_telemetry_event() is called, the correct
    event type and details are passed to the telemetry client's record_event() method.
    """
    # GIVEN
    mock_telemetry_client = MagicMock()

    with patch.object(deadline_mod, "_get_deadline_telemetry_client") as mock_get_telemetry_client:
        mock_get_telemetry_client.return_value = mock_telemetry_client

        # WHEN
        error = ValueError()
        record_uncaught_exception_telemetry_event(str(type(error)))

    # THEN
    mock_telemetry_client.record_error.assert_called_with(
        exception_type="<class 'ValueError'>",
        event_details={"exception_scope": "uncaught", "runtime_kind": None, "session_id": None},
    )


def test_record_uncaught_exception_telemetry_event_with_runtime_attribution():
    """
    Tests that the runtime kind and session id of an exception attributed to a
    session runtime are passed through to the telemetry client's record_error() method.
    """
    # GIVEN
    mock_telemetry_client = MagicMock()

    with patch.object(deadline_mod, "_get_deadline_telemetry_client") as mock_get_telemetry_client:
        mock_get_telemetry_client.return_value = mock_telemetry_client

        # WHEN
        record_uncaught_exception_telemetry_event(
            "<class 'RuntimeError'>", runtime_kind="rust", session_id="session-abc123"
        )

    # THEN
    mock_telemetry_client.record_error.assert_called_with(
        exception_type="<class 'RuntimeError'>",
        event_details={
            "exception_scope": "uncaught",
            "runtime_kind": "rust",
            "session_id": "session-abc123",
        },
    )


def test_record_decorator_success():
    """Tests that recording a decorator successful metric"""
    mock_telemetry_client = MagicMock()

    with patch.object(deadline_mod, "_get_deadline_telemetry_client") as mock_get_telemetry_client:
        mock_get_telemetry_client.return_value = mock_telemetry_client

        # GIVEN
        @record_success_fail_telemetry_event()
        def successful():
            return

        # WHEN
        successful()  # type: ignore

        # THEN
        mock_telemetry_client.record_event.assert_called_with(
            event_type="com.amazon.rum.deadline.worker_agent.successful",
            event_details={
                "is_success": True,
            },
        )


def test_record_decorator_fails():
    """Tests that recording a decorator failed metric"""
    mock_telemetry_client = MagicMock()

    with patch.object(deadline_mod, "_get_deadline_telemetry_client") as mock_get_telemetry_client:
        mock_get_telemetry_client.return_value = mock_telemetry_client

        # GIVEN
        @record_success_fail_telemetry_event()
        def fails():
            raise RuntimeError("foobar")

        # WHEN
        with pytest.raises(RuntimeError):
            fails()  # type: ignore

        # THEN
        mock_telemetry_client.record_event.assert_called_with(
            event_type="com.amazon.rum.deadline.worker_agent.fails",
            event_details={
                "is_success": False,
            },
        )


def test_get_deadline_telemetry_client_sets_service_name():
    """
    Tests that _get_deadline_telemetry_client() creates a TelemetryClient with the correct
    service name by directly constructing the client.
    """
    # Clear the cached client to ensure fresh initialization
    deadline_mod._telemetry_client = None

    mock_telemetry_client = MagicMock()

    with patch("deadline_worker_agent.aws.deadline.TelemetryClient") as mock_telemetry_constructor:
        mock_telemetry_constructor.return_value = mock_telemetry_client

        # WHEN
        client = _get_deadline_telemetry_client()

        # THEN
        assert client is mock_telemetry_client
        mock_telemetry_constructor.assert_called_once_with(
            package_name="deadline-cloud-worker-agent",
            package_ver=".".join(deadline_mod.version.split(".")[:3]),
        )


def test_record_runtime_selection_telemetry_event():
    """
    Tests that when record_runtime_selection_telemetry_event() is called, the correct
    event type and details are passed to the telemetry client's record_event() method.
    """

    mock_telemetry_client = MagicMock()

    with patch.object(deadline_mod, "_get_deadline_telemetry_client") as mock_get_telemetry_client:
        mock_get_telemetry_client.return_value = mock_telemetry_client

        # WHEN
        record_runtime_selection_telemetry_event(
            runtime_kind="RUST",
            selection_reason="hint",
            session_runtime_config="SERVICE_SELECTED",
            runtime_hint="rust",
            session_id="session-abc123",
            queue_id="queue-xyz789",
            farm_id="farm-abc123",
            region="us-west-2",
        )

    # THEN
    mock_telemetry_client.record_event.assert_called_with(
        event_type="com.amazon.rum.deadline.worker_agent.runtime_selection",
        event_details={
            "runtime_kind": "RUST",
            "selection_reason": "hint",
            "session_runtime_config": "SERVICE_SELECTED",
            "runtime_hint": "rust",
            "session_id": "session-abc123",
            "queue_id": "queue-xyz789",
            "farm_id": "farm-abc123",
            "region": "us-west-2",
        },
    )


def test_record_runtime_failure_telemetry_event():
    """
    Tests that when record_runtime_failure_telemetry_event() is called, the correct
    event type and details are passed to the telemetry client's record_event() method.
    """

    mock_telemetry_client = MagicMock()

    with patch.object(deadline_mod, "_get_deadline_telemetry_client") as mock_get_telemetry_client:
        mock_get_telemetry_client.return_value = mock_telemetry_client

        # WHEN
        record_runtime_failure_telemetry_event(
            runtime_kind="unknown",
            failure_reason="No runtime named 'bogus'",
            exception_type="ValueError",
            runtime_hint="bogus",
            session_id="session-abc123",
            queue_id="queue-xyz789",
            farm_id="farm-abc123",
            region="us-west-2",
        )

    # THEN
    mock_telemetry_client.record_event.assert_called_with(
        event_type="com.amazon.rum.deadline.worker_agent.runtime_failure",
        event_details={
            "runtime_kind": "unknown",
            "failure_reason": "No runtime named 'bogus'",
            "exception_type": "ValueError",
            "runtime_hint": "bogus",
            "session_id": "session-abc123",
            "queue_id": "queue-xyz789",
            "farm_id": "farm-abc123",
            "region": "us-west-2",
        },
    )


def test_record_runtime_failure_telemetry_event_truncates_long_failure_reason():
    """Tests that failure_reason is truncated to _FAILURE_REASON_MAX_LEN (200) characters."""

    mock_telemetry_client = MagicMock()
    long_reason = "x" * 1000

    with patch.object(deadline_mod, "_get_deadline_telemetry_client") as mock_get_telemetry_client:
        mock_get_telemetry_client.return_value = mock_telemetry_client

        record_runtime_failure_telemetry_event(
            runtime_kind="RUST",
            failure_reason=long_reason,
            exception_type="OSError",
            runtime_hint=None,
            session_id="session-123",
            queue_id="queue-456",
            farm_id="farm-abc123",
            region="us-west-2",
        )

    call_details = mock_telemetry_client.record_event.call_args[1]["event_details"]
    assert len(call_details["failure_reason"]) == 200
    assert call_details["failure_reason"] == "x" * 200


def test_record_runtime_selection_telemetry_event_swallows_client_exception(caplog):
    """The helper must not propagate exceptions from the telemetry client getter."""
    with patch.object(
        deadline_mod, "_get_deadline_telemetry_client", side_effect=RuntimeError("boom")
    ):
        record_runtime_selection_telemetry_event(
            runtime_kind="RUST",
            selection_reason="hint_signal",
            session_runtime_config="default",
            runtime_hint="rust",
            session_id="session-001",
            queue_id="queue-001",
            farm_id="farm-001",
            region="us-west-2",
        )

    assert "boom" in caplog.text


def test_record_runtime_failure_telemetry_event_swallows_client_exception(caplog):
    """The helper must not propagate exceptions from the telemetry client getter."""
    with patch.object(
        deadline_mod, "_get_deadline_telemetry_client", side_effect=RuntimeError("kaboom")
    ):
        record_runtime_failure_telemetry_event(
            runtime_kind="RUST",
            failure_reason="init crashed",
            exception_type="OSError",
            runtime_hint=None,
            session_id="session-002",
            queue_id="queue-002",
            farm_id="farm-002",
            region="us-east-1",
        )

    assert "kaboom" in caplog.text


@pytest.mark.parametrize(
    ("succeeded", "error_type"),
    [
        pytest.param(True, None, id="succeeded"),
        pytest.param(False, "RuntimeError", id="failed"),
    ],
)
def test_record_runtime_construction_telemetry_event(succeeded: bool, error_type: str | None):
    """
    Tests that when record_runtime_construction_telemetry_event() is called, the correct
    event type and details are passed to the telemetry client's record_event() method.
    """
    mock_telemetry_client = MagicMock()

    with patch.object(deadline_mod, "_get_deadline_telemetry_client") as mock_get_telemetry_client:
        mock_get_telemetry_client.return_value = mock_telemetry_client

        # WHEN
        record_runtime_construction_telemetry_event(
            runtime_kind="rust",
            succeeded=succeeded,
            error_type=error_type,
            session_id="session-abc123",
            queue_id="queue-xyz789",
            farm_id="farm-abc123",
            region="us-west-2",
        )

    # THEN
    mock_telemetry_client.record_event.assert_called_once_with(
        event_type="com.amazon.rum.deadline.worker_agent.runtime_construction",
        event_details={
            "runtime_kind": "rust",
            "succeeded": succeeded,
            "error_type": error_type,
            "session_id": "session-abc123",
            "queue_id": "queue-xyz789",
            "farm_id": "farm-abc123",
            "region": "us-west-2",
        },
    )


def test_record_runtime_construction_telemetry_event_swallows_client_exception(caplog):
    """The helper must not propagate exceptions from the telemetry client getter."""
    with patch.object(
        deadline_mod, "_get_deadline_telemetry_client", side_effect=RuntimeError("bang")
    ):
        record_runtime_construction_telemetry_event(
            runtime_kind="rust",
            succeeded=False,
            error_type="RuntimeError",
            session_id="session-003",
            queue_id="queue-003",
            farm_id="farm-003",
            region="us-west-2",
        )

    assert "bang" in caplog.text
