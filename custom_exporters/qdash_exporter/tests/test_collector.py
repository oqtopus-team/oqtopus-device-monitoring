from __future__ import annotations

import threading
from datetime import timedelta
from typing import TYPE_CHECKING, Any, cast

import pytest

import collector
from collector import (
    CollectionService,
    compute_window_multiplier,
    next_empty_count,
    run_collection_loop,
)
from models import (
    CollectionFailure,
    CollectionHealth,
    CollectionOutcome,
    FailureCount,
    FailureReason,
    UpstreamRequestError,
)
from storage import HealthStore
from tests.conftest import FIXED_NOW, FakeGateway, valid_raw_record, window_of

if TYPE_CHECKING:
    from pytest_mock import MockerFixture

    from config import AppConfig
    from qdash_api import QDashGateway
    from storage import SpoolBuffer, WindowStateStore

INTERVAL = 3600
CONNECTION_FAILURE = CollectionFailure(FailureReason.CONNECTION_ERROR, None)

# Fail-safe guard: never let the loop run forever in CI
MAX_LOOP_ITERATIONS = 5


def _service(
    app_config: AppConfig,
    spool: SpoolBuffer,
    state_store: WindowStateStore,
    gateway: FakeGateway,
) -> CollectionService:
    state_store.load()
    return CollectionService(
        app_config,
        cast("QDashGateway", gateway),
        spool,
        state_store,
        HealthStore(),
        clock=lambda: FIXED_NOW,
    )


class TestComputeWindowMultiplier:
    """Test suite for compute_window_multiplier function."""

    @pytest.mark.parametrize(
        ("empty_count", "max_windows", "expected"),
        [(0, 3, 1), (1, 3, 2), (2, 3, 3), (3, 3, 3), (5, 3, 3)],
    )
    def test_compute_window_multiplier(
        self, empty_count: int, max_windows: int, expected: int
    ) -> None:
        assert compute_window_multiplier(empty_count, max_windows) == expected


class TestNextEmptyCount:
    """Test suite for next_empty_count function."""

    @pytest.mark.parametrize(
        ("outcome", "empty_count", "expected"),
        [
            (CollectionOutcome.SUCCESS_WITH_DATA, 2, 0),
            (CollectionOutcome.SUCCESS_EMPTY, 2, 0),
            (CollectionOutcome.UPSTREAM_FAILURE, 0, 1),
            (CollectionOutcome.UPSTREAM_FAILURE, 1, 2),
            (CollectionOutcome.UPSTREAM_FAILURE, 2, 2),
            (CollectionOutcome.UPSTREAM_FAILURE, 5, 2),
        ],
    )
    def test_next_empty_count(
        self, outcome: CollectionOutcome, empty_count: int, expected: int
    ) -> None:
        assert next_empty_count(outcome, empty_count, 3) == expected


class TestCollectOne:
    """Test suite for CollectionService._collect_one method."""

    def test_collect_multiplier_uses_pre_request_empty_count(
        self, app_config: AppConfig, spool: SpoolBuffer, state_store: WindowStateStore
    ) -> None:
        gateway = FakeGateway(fetch_result=[])
        service = _service(app_config, spool, state_store, gateway)
        state_store.save_entry("chip_001", "t1", window_of(1), 1, FIXED_NOW)

        service._collect_one("chip_001", "t1", FIXED_NOW)

        requested_window = gateway.fetch_calls[-1][2]
        assert requested_window.from_at == FIXED_NOW - timedelta(seconds=INTERVAL * 2)

    def test_collect_success_with_data_writes_batch_and_resets(
        self, app_config: AppConfig, spool: SpoolBuffer, state_store: WindowStateStore
    ) -> None:
        gateway = FakeGateway(fetch_result=[valid_raw_record()])
        service = _service(app_config, spool, state_store, gateway)
        state_store.save_entry("chip_001", "t1", window_of(1), 1, FIXED_NOW)

        service._collect_one("chip_001", "t1", FIXED_NOW)

        assert len(spool.list_pending_filenames()) == 1
        assert state_store.get_empty_count("chip_001", "t1") == 0

    def test_collect_empty_success_writes_no_batch_and_resets(
        self, app_config: AppConfig, spool: SpoolBuffer, state_store: WindowStateStore
    ) -> None:
        gateway = FakeGateway(fetch_result=[])
        service = _service(app_config, spool, state_store, gateway)
        state_store.save_entry("chip_001", "t1", window_of(1), 1, FIXED_NOW)

        service._collect_one("chip_001", "t1", FIXED_NOW)

        assert spool.list_pending_filenames() == []
        assert state_store.get_empty_count("chip_001", "t1") == 0

    def test_collect_all_invalid_records_no_batch_but_success(
        self, app_config: AppConfig, spool: SpoolBuffer, state_store: WindowStateStore
    ) -> None:
        gateway = FakeGateway(fetch_result=[valid_raw_record(qid_role="")])
        service = _service(app_config, spool, state_store, gateway)
        state_store.save_entry("chip_001", "t1", window_of(1), 1, FIXED_NOW)

        service._collect_one("chip_001", "t1", FIXED_NOW)

        assert spool.list_pending_filenames() == []
        assert state_store.get_empty_count("chip_001", "t1") == 0

    @pytest.mark.parametrize(
        ("fetch_result", "expected"),
        [
            ([valid_raw_record()], CollectionOutcome.SUCCESS_WITH_DATA),
            (
                [valid_raw_record(), valid_raw_record(qid_role="1") | {"value": None}],
                CollectionOutcome.SUCCESS_WITH_DATA,
            ),
            ([valid_raw_record() | {"value": None}], CollectionOutcome.SUCCESS_EMPTY),
            ([], CollectionOutcome.SUCCESS_EMPTY),
        ],
    )
    def test_collect_outcome_depends_on_valid_records(
        self,
        *,
        app_config: AppConfig,
        spool: SpoolBuffer,
        state_store: WindowStateStore,
        mocker: MockerFixture,
        fetch_result: list[dict[str, Any]],
        expected: CollectionOutcome,
    ) -> None:
        spy = mocker.spy(collector, "next_empty_count")
        gateway = FakeGateway(fetch_result=fetch_result)
        service = _service(app_config, spool, state_store, gateway)

        service._collect_one("chip_001", "t1", FIXED_NOW)

        assert spy.call_args.args[0] is expected

    def test_collect_upstream_failure_increments_empty_count(
        self, app_config: AppConfig, spool: SpoolBuffer, state_store: WindowStateStore
    ) -> None:
        gateway = FakeGateway(
            fetch_result=UpstreamRequestError("down", failure=CONNECTION_FAILURE)
        )
        service = _service(app_config, spool, state_store, gateway)

        service._collect_one("chip_001", "t1", FIXED_NOW)

        assert spool.list_pending_filenames() == []
        assert state_store.get_empty_count("chip_001", "t1") == 1
        assert len(gateway.fetch_calls) == 4

    def test_collect_upstream_failure_returns_last_attempt_failure(
        self, app_config: AppConfig, spool: SpoolBuffer, state_store: WindowStateStore
    ) -> None:
        attempt_failures = [
            CONNECTION_FAILURE,
            CollectionFailure(FailureReason.HTTP_ERROR, 500),
            CollectionFailure(FailureReason.INVALID_RESPONSE, 200),
            CollectionFailure(FailureReason.HTTP_ERROR, 503),
        ]
        gateway = FakeGateway(
            fetch_script=[
                UpstreamRequestError("down", failure=failure)
                for failure in attempt_failures
            ],
        )
        service = _service(app_config, spool, state_store, gateway)

        result = service._collect_one("chip_001", "t1", FIXED_NOW)

        assert result == attempt_failures[-1]


class TestFetchWithRetry:
    """Test suite for CollectionService._fetch_with_retry method."""

    def test_fetch_retries_configured_times_then_raises(
        self, app_config: AppConfig, spool: SpoolBuffer, state_store: WindowStateStore
    ) -> None:
        gateway = FakeGateway(
            fetch_result=UpstreamRequestError("down", failure=CONNECTION_FAILURE)
        )
        service = _service(app_config, spool, state_store, gateway)

        with pytest.raises(UpstreamRequestError):
            service._fetch_with_retry("chip_001", "t1", window_of(1))

        assert len(gateway.fetch_calls) == 4

    def test_fetch_recovers_after_transient_failure(
        self, app_config: AppConfig, spool: SpoolBuffer, state_store: WindowStateStore
    ) -> None:
        record = valid_raw_record()
        gateway = FakeGateway(
            fetch_script=[
                UpstreamRequestError("down", failure=CONNECTION_FAILURE),
                [record],
            ],
        )
        service = _service(app_config, spool, state_store, gateway)

        result = service._fetch_with_retry("chip_001", "t1", window_of(1))

        assert result == [record]
        assert len(gateway.fetch_calls) == 2


class TestDiscoverChipIdsWithRetry:
    """Test suite for CollectionService._discover_chip_ids_with_retry method."""

    def test_discover_chip_ids_recovers_after_transient_failure(
        self, app_config: AppConfig, spool: SpoolBuffer, state_store: WindowStateStore
    ) -> None:
        gateway = FakeGateway(
            chips_script=[
                UpstreamRequestError("down", failure=CONNECTION_FAILURE),
                ["chip_001"],
            ],
        )
        service = _service(app_config, spool, state_store, gateway)

        result = service._discover_chip_ids_with_retry()

        assert result == ["chip_001"]
        assert gateway.discover_calls == 2


class TestRunCycle:
    """Test suite for CollectionService.run_cycle method."""

    def test_run_cycle_writes_batch_for_each_combination(
        self, app_config: AppConfig, spool: SpoolBuffer, state_store: WindowStateStore
    ) -> None:
        gateway = FakeGateway(
            chips=["chip_001"],
            fetch_result=[valid_raw_record()],
        )
        service = _service(app_config, spool, state_store, gateway)

        service.run_cycle()

        assert len(spool.list_pending_filenames()) == 3

    def test_run_cycle_continues_after_combination_error(
        self, app_config: AppConfig, spool: SpoolBuffer, state_store: WindowStateStore
    ) -> None:
        gateway = FakeGateway(
            chips=["chip_001"],
            fetch_script=[RuntimeError("boom"), [], []],
        )
        service = _service(app_config, spool, state_store, gateway)

        service.run_cycle()

        assert len(gateway.fetch_calls) == 3

    def test_run_cycle_publishes_successes_and_failures(
        self, app_config: AppConfig, spool: SpoolBuffer, state_store: WindowStateStore
    ) -> None:
        # t1 with data, t2_echo with no data, zx90_gate_fidelity failed
        gateway = FakeGateway(
            chips=["chip_001"],
            fetch_script=[[valid_raw_record()], []],
            fetch_result=UpstreamRequestError("down", failure=CONNECTION_FAILURE),
        )
        service = _service(app_config, spool, state_store, gateway)

        service.run_cycle()

        assert service._health.latest() == CollectionHealth(
            published_at=FIXED_NOW,
            successes=1,
            failures=(FailureCount(CONNECTION_FAILURE, 1),),
        )

    def test_run_cycle_publishes_health_with_publish_time(
        self, app_config: AppConfig, spool: SpoolBuffer, state_store: WindowStateStore
    ) -> None:
        published = FIXED_NOW + timedelta(seconds=45)
        ticks = iter([FIXED_NOW, published])
        gateway = FakeGateway(chips=["chip_001"], fetch_result=[])
        state_store.load()
        service = CollectionService(
            app_config,
            cast("QDashGateway", gateway),
            spool,
            state_store,
            HealthStore(),
            clock=lambda: next(ticks),
        )

        service.run_cycle()

        # Windows end at the cycle start; the health carries the publish time
        assert {window.to_at for _, _, window in gateway.fetch_calls} == {FIXED_NOW}
        health = service._health.latest()
        assert health is not None
        assert health.published_at == published

    def test_run_cycle_state_save_error_counts_internal_error(
        self,
        app_config: AppConfig,
        spool: SpoolBuffer,
        state_store: WindowStateStore,
        mocker: MockerFixture,
    ) -> None:
        gateway = FakeGateway(chips=["chip_001"], fetch_result=[valid_raw_record()])
        service = _service(app_config, spool, state_store, gateway)
        mocker.patch.object(state_store, "save_entry", side_effect=OSError("disk full"))

        service.run_cycle()

        assert service._health.latest() == CollectionHealth(
            published_at=FIXED_NOW,
            successes=0,
            failures=(
                FailureCount(CollectionFailure(FailureReason.INTERNAL_ERROR, None), 3),
            ),
        )

    def test_run_cycle_drops_failures_of_previous_cycle(
        self, app_config: AppConfig, spool: SpoolBuffer, state_store: WindowStateStore
    ) -> None:
        # Only t1 of the first cycle fails, through all 4 attempts
        gateway = FakeGateway(
            chips=["chip_001"],
            fetch_script=[
                UpstreamRequestError("down", failure=CONNECTION_FAILURE)
                for _ in range(4)
            ],
        )
        service = _service(app_config, spool, state_store, gateway)
        service.run_cycle()

        service.run_cycle()

        assert service._health.latest() == CollectionHealth(
            published_at=FIXED_NOW, successes=0, failures=()
        )

    def test_run_cycle_chip_discovery_failure_counts_as_upstream_failure(
        self, app_config: AppConfig, spool: SpoolBuffer, state_store: WindowStateStore
    ) -> None:
        gateway = FakeGateway(
            chips=UpstreamRequestError("down", failure=CONNECTION_FAILURE)
        )
        service = _service(app_config, spool, state_store, gateway)
        state_store.save_entry("chip_001", "t1", window_of(1), 0, FIXED_NOW)
        state_store.save_entry("chip_001", "t2_star", window_of(1), 0, FIXED_NOW)

        service.run_cycle()

        assert gateway.fetch_calls == []
        assert state_store.get_empty_count("chip_001", "t1") == 1
        assert state_store.get_empty_count("chip_001", "t2_star") == 0
        # No discovery has succeeded yet, so nothing is counted as failed
        assert service._health.latest() == CollectionHealth(
            published_at=FIXED_NOW, successes=0, failures=()
        )

    def test_run_cycle_chip_discovery_failure_counts_last_chips(
        self, app_config: AppConfig, spool: SpoolBuffer, state_store: WindowStateStore
    ) -> None:
        gateway = FakeGateway(
            chips_script=[["chip_001"]],
            chips=UpstreamRequestError("down", failure=CONNECTION_FAILURE),
        )
        service = _service(app_config, spool, state_store, gateway)
        # In the window state but not in the last discovery
        state_store.save_entry("chip_002", "t1", window_of(1), 0, FIXED_NOW)
        service.run_cycle()

        service.run_cycle()

        assert [
            state_store.get_empty_count("chip_001", metric)
            for metric in ("t1", "t2_echo", "zx90_gate_fidelity")
        ] == [1, 1, 1]
        assert state_store.get_empty_count("chip_002", "t1") == 0
        assert service._health.latest() == CollectionHealth(
            published_at=FIXED_NOW,
            successes=0,
            failures=(FailureCount(CONNECTION_FAILURE, 3),),
        )

    def test_run_cycle_catalog_failure_is_warning_only(
        self, app_config: AppConfig, spool: SpoolBuffer, state_store: WindowStateStore
    ) -> None:
        gateway = FakeGateway(
            chips=["chip_001"],
            catalog=UpstreamRequestError("down", failure=CONNECTION_FAILURE),
            fetch_result=[],
        )
        service = _service(app_config, spool, state_store, gateway)

        service.run_cycle()

        assert len(gateway.fetch_calls) == 3


class TestRunCollectionLoop:
    """Test suite for run_collection_loop function."""

    def test_run_collection_loop_stops_on_event(self) -> None:
        stop_event = threading.Event()
        calls: list[int] = []

        class OneShotService:
            def run_cycle(self) -> None:
                calls.append(1)
                if len(calls) >= MAX_LOOP_ITERATIONS:
                    # Fail-safe guard: never let the loop run forever in CI
                    stop_event.set()
                    return
                stop_event.set()

        run_collection_loop(OneShotService(), 0, stop_event)  # type: ignore[arg-type]

        assert calls == [1]

    def test_run_collection_loop_survives_cycle_exception(self) -> None:
        stop_event = threading.Event()
        calls: list[int] = []

        class FailingService:
            def run_cycle(self) -> None:
                calls.append(1)
                if len(calls) >= MAX_LOOP_ITERATIONS:
                    # Fail-safe guard: never let the loop run forever in CI
                    stop_event.set()
                    return
                stop_event.set()
                msg = "boom"
                raise RuntimeError(msg)

        run_collection_loop(FailingService(), 0, stop_event)  # type: ignore[arg-type]

        assert calls == [1]
