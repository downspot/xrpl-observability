"""Tests for the metrics added or changed in v1.6.0, run against the real exporter functions.

Unlike test_exporter.py (which re-implements logic to avoid importing the module), these import
exporter.py, which is safe: importing only registers metrics and reads environment defaults;
nothing connects to xrpld until main() runs. Each test fakes xrpld's JSON-RPC reply (shaped like
real xrpld 3.5.0 output) and reads back what the exporter published to the Prometheus registry.
Every test uses its own node_type label so tests never see each other's metric values.
"""

import sys
from pathlib import Path
from typing import Any

import pytest
from prometheus_client import REGISTRY

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
import exporter  # noqa: E402  (needs the path above)


def fake_rpc_reply(monkeypatch: pytest.MonkeyPatch, result: dict[str, Any]) -> None:
    """Make query_rpc return this xrpld result for any method."""
    monkeypatch.setattr(exporter, "query_rpc", lambda method: {"result": result})


def use_node_type(monkeypatch: pytest.MonkeyPatch, node_type: str) -> str:
    """Give the test its own node_type label value, so its metrics are isolated."""
    monkeypatch.setattr(exporter, "NODE_TYPE", node_type)
    return node_type


def sample(metric_name: str, **labels: str) -> float | None:
    """A metric's current value in the registry, or None if it was never set."""
    return REGISTRY.get_sample_value(metric_name, labels)


# --- cumulative_delta -----------------------------------------------------------------------

class TestCumulativeDelta:
    def test_growth_since_last_scrape(self) -> None:
        assert exporter.cumulative_delta(150, 100) == 50

    def test_no_change(self) -> None:
        assert exporter.cumulative_delta(100, 100) == 0

    def test_xrpld_restart_counts_the_whole_new_value(self) -> None:
        # Raw value fell below the last reading: xrpld restarted, so all 30 are new since then.
        assert exporter.cumulative_delta(30, 100) == 30

    def test_first_scrape_from_zero(self) -> None:
        assert exporter.cumulative_delta(500, 0) == 500


# --- fee levels -------------------------------------------------------------------------------

FEE_RESULT_3_5_0: dict[str, Any] = {
    "current_ledger_size": "12",
    "current_queue_size": "0",
    "drops": {"base_fee": "10", "median_fee": "5000", "minimum_fee": "10", "open_ledger_fee": "10"},
    "expected_ledger_size": "400",
    "levels": {
        "median_level": "128000",
        "minimum_level": "256",
        "open_ledger_level": "256",
        "reference_level": "256",
    },
    "max_queue_size": "2000",
}


class TestFeeLevels:
    def test_all_four_levels_exported(self, monkeypatch: pytest.MonkeyPatch) -> None:
        node_type = use_node_type(monkeypatch, "test-fee-levels")
        fake_rpc_reply(monkeypatch, FEE_RESULT_3_5_0)
        exporter.update_fee_metrics()
        assert sample("rippled_fee_level", node_type=node_type, level="minimum") == 256
        assert sample("rippled_fee_level", node_type=node_type, level="median") == 128000
        assert sample("rippled_fee_level", node_type=node_type, level="open_ledger") == 256
        assert sample("rippled_fee_level", node_type=node_type, level="reference") == 256

    def test_missing_level_is_not_exported_as_zero(self, monkeypatch: pytest.MonkeyPatch) -> None:
        node_type = use_node_type(monkeypatch, "test-fee-missing-level")
        partial_result = dict(FEE_RESULT_3_5_0, levels={"reference_level": "256"})
        fake_rpc_reply(monkeypatch, partial_result)
        exporter.update_fee_metrics()
        assert sample("rippled_fee_level", node_type=node_type, level="reference") == 256
        assert sample("rippled_fee_level", node_type=node_type, level="open_ledger") is None

    def test_reply_without_levels_still_works(self, monkeypatch: pytest.MonkeyPatch) -> None:
        node_type = use_node_type(monkeypatch, "test-fee-no-levels")
        without_levels = {key: value for key, value in FEE_RESULT_3_5_0.items() if key != "levels"}
        fake_rpc_reply(monkeypatch, without_levels)
        exporter.update_fee_metrics()
        assert sample("rippled_fee_median_drops", node_type=node_type) == 5000
        assert sample("rippled_fee_level", node_type=node_type, level="median") is None


# --- peers: bandwidth and tracking ------------------------------------------------------------

def peer(bps_recv: str, bps_sent: str, track: str | None = None, inbound: bool = False) -> dict[str, Any]:
    """One entry of xrpld 3.5.0's peers reply (only the fields the exporter reads)."""
    entry: dict[str, Any] = {
        "address": "203.0.113.10:51235",
        "inbound": inbound,
        "latency": 20,
        "metrics": {"avg_bps_recv": bps_recv, "avg_bps_sent": bps_sent,
                    "total_bytes_recv": "89122", "total_bytes_sent": "128830"},
        "sanity": "sane",
        "version": "xrpld-3.5.0",
    }
    if track is not None:
        entry["track"] = track
    return entry


class TestPeerBandwidthAndTrack:
    def test_bandwidth_is_summed_per_direction(self, monkeypatch: pytest.MonkeyPatch) -> None:
        node_type = use_node_type(monkeypatch, "test-peer-bandwidth")
        fake_rpc_reply(monkeypatch, {"peers": [peer("2970", "4191"), peer("1030", "809")]})
        exporter.update_peer_metrics()
        assert sample("rippled_peer_bandwidth_bytes_per_second", node_type=node_type, direction="recv") == 4000
        assert sample("rippled_peer_bandwidth_bytes_per_second", node_type=node_type, direction="sent") == 5000

    def test_peer_without_metrics_counts_as_zero(self, monkeypatch: pytest.MonkeyPatch) -> None:
        node_type = use_node_type(monkeypatch, "test-peer-no-metrics")
        no_metrics_peer = peer("0", "0")
        del no_metrics_peer["metrics"]
        fake_rpc_reply(monkeypatch, {"peers": [peer("100", "200"), no_metrics_peer]})
        exporter.update_peer_metrics()
        assert sample("rippled_peer_bandwidth_bytes_per_second", node_type=node_type, direction="recv") == 100

    def test_track_statuses_counted(self, monkeypatch: pytest.MonkeyPatch) -> None:
        node_type = use_node_type(monkeypatch, "test-peer-track")
        peers = [peer("1", "1"), peer("1", "1"), peer("1", "1", track="diverged"),
                 peer("1", "1", track="unknown"), peer("1", "1", track="something-new")]
        fake_rpc_reply(monkeypatch, {"peers": peers})
        exporter.update_peer_metrics()
        assert sample("rippled_peers_by_track", node_type=node_type, track="converged") == 2
        assert sample("rippled_peers_by_track", node_type=node_type, track="diverged") == 1
        # "unknown" plus the status this exporter doesn't recognise
        assert sample("rippled_peers_by_track", node_type=node_type, track="unknown") == 2

    def test_recovered_peer_clears_its_old_status(self, monkeypatch: pytest.MonkeyPatch) -> None:
        node_type = use_node_type(monkeypatch, "test-peer-track-recovers")
        fake_rpc_reply(monkeypatch, {"peers": [peer("1", "1", track="diverged")]})
        exporter.update_peer_metrics()
        fake_rpc_reply(monkeypatch, {"peers": [peer("1", "1")]})
        exporter.update_peer_metrics()
        assert sample("rippled_peers_by_track", node_type=node_type, track="diverged") == 0
        assert sample("rippled_peers_by_track", node_type=node_type, track="converged") == 1

    def test_no_peers_zeroes_everything(self, monkeypatch: pytest.MonkeyPatch) -> None:
        node_type = use_node_type(monkeypatch, "test-peer-empty")
        fake_rpc_reply(monkeypatch, {"peers": [peer("500", "500", track="diverged")]})
        exporter.update_peer_metrics()
        fake_rpc_reply(monkeypatch, {"peers": []})
        exporter.update_peer_metrics()
        for direction in ("recv", "sent"):
            assert sample("rippled_peer_bandwidth_bytes_per_second", node_type=node_type, direction=direction) == 0
        for track_status in exporter.PEER_TRACK_STATUSES:
            assert sample("rippled_peers_by_track", node_type=node_type, track=track_status) == 0


# --- get_counts: node-read hit counter, CachedView, removed metric ----------------------------

def get_counts_result(reads_hit: int, reads_total: int, view_hits: int, view_misses: int) -> dict[str, Any]:
    """The get_counts fields these tests care about, typed as xrpld 3.5.0 sends them."""
    return {
        "node_reads_hit": str(reads_hit),       # strings in xrpld's reply
        "node_reads_total": str(reads_total),
        "CachedView::hit": view_hits,           # plain integers in xrpld's reply
        "CachedView::miss": view_misses,
        "xrpl::Ledger": 258,
    }


@pytest.fixture
def fresh_counts_state(monkeypatch: pytest.MonkeyPatch) -> None:
    """Start each get_counts test as if the exporter had just launched."""
    for state_name in ("_node_reads_hit_last", "_node_reads_total_last", "_db_node_reads_last",
                       "_db_node_writes_last", "_db_node_read_bytes_last", "_db_node_written_bytes_last",
                       "_db_node_reads_duration_us_last", "_db_node_reads_hit_last",
                       "_cachedview_hits_last", "_cachedview_misses_last"):
        monkeypatch.setattr(exporter, state_name, 0)


@pytest.mark.usefixtures("fresh_counts_state")
class TestCountsCounters:
    def test_counters_grow_by_the_difference_between_scrapes(self, monkeypatch: pytest.MonkeyPatch) -> None:
        node_type = use_node_type(monkeypatch, "test-counts-growth")
        fake_rpc_reply(monkeypatch, get_counts_result(900, 1000, 300, 30))
        exporter.update_counts_metrics()
        fake_rpc_reply(monkeypatch, get_counts_result(1850, 2000, 450, 40))
        exporter.update_counts_metrics()
        assert sample("rippled_db_node_reads_hit_total", node_type=node_type) == 1850
        assert sample("rippled_db_node_reads_total", node_type=node_type) == 2000
        assert sample("rippled_cachedview_hits_total", node_type=node_type) == 450
        assert sample("rippled_cachedview_misses_total", node_type=node_type) == 40

    def test_xrpld_restart_keeps_counters_moving_forward(self, monkeypatch: pytest.MonkeyPatch) -> None:
        node_type = use_node_type(monkeypatch, "test-counts-restart")
        fake_rpc_reply(monkeypatch, get_counts_result(900, 1000, 300, 30))
        exporter.update_counts_metrics()
        # xrpld restarted: its counters started again from small numbers.
        fake_rpc_reply(monkeypatch, get_counts_result(50, 60, 10, 2))
        exporter.update_counts_metrics()
        assert sample("rippled_db_node_reads_hit_total", node_type=node_type) == 950
        assert sample("rippled_cachedview_hits_total", node_type=node_type) == 310
        assert sample("rippled_cachedview_misses_total", node_type=node_type) == 32

    def test_older_xrpld_without_cachedview_is_fine(self, monkeypatch: pytest.MonkeyPatch) -> None:
        node_type = use_node_type(monkeypatch, "test-counts-no-cachedview")
        old_result = {"node_reads_hit": "10", "node_reads_total": "20", "ripple::Ledger": 5}
        fake_rpc_reply(monkeypatch, old_result)
        exporter.update_counts_metrics()
        assert sample("rippled_db_node_reads_hit_total", node_type=node_type) == 10
        # never incremented, so it never appears for this node_type
        assert sample("rippled_cachedview_hits_total", node_type=node_type) is None


class TestRemovedMetrics:
    def test_dead_metrics_are_gone(self) -> None:
        # validations_cached vanished from xrpld's get_counts; peers never had a "messages" field.
        registered_names: set[str] = {metric.name for metric in REGISTRY.collect()}
        assert "rippled_validations_cached" not in registered_names
        assert "rippled_peer_messages" not in registered_names
        assert not hasattr(exporter, "rippled_validations_cached")
        assert not hasattr(exporter, "rippled_peer_messages")


def test_version_is_1_6_0() -> None:
    assert exporter.__version__ == "1.6.0"
