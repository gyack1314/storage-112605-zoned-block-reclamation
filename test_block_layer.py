from __future__ import annotations

import json
import tempfile
import threading
import unittest
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

from blocklayer import (
    BlockLayer,
    MediaError,
    MigrationBlockedError,
    MigrationSpaceError,
    NoWritableZoneError,
    ReplayEngine,
    UnreadableBlockError,
)
from blocklayer.replay import replay_file

ROOT = Path(__file__).resolve().parent
EXAMPLES = ROOT / "examples"


def layout(*zones: dict) -> list[dict]:
    return list(zones)


def zone(name: str, capacity: int, **kwargs) -> dict:
    return {"zone": name, "capacity": capacity, "generation": 1, "next": 0, **kwargs}


class ExampleScenarioTests(unittest.TestCase):
    def test_old_write_late_report_survives_restart_and_explains_blocker(self):
        engine = replay_file(EXAMPLES / "old-write-blocks-reset.jsonl")
        responses = engine.responses

        reset_response = next(
            item for item in responses if item["kind"] == "reset"
        )["result"]
        self.assertFalse(reset_response["issued"])
        self.assertEqual(reset_response["blockers"][0]["code"], "pending_write")
        self.assertEqual(reset_response["blockers"][0]["request"], "b")

        restart_response = next(
            item for item in responses if item["kind"] == "restart"
        )["result"]
        self.assertEqual(restart_response["restart_count"], 1)
        self.assertEqual([w["id"] for w in restart_response["pending_writes"]], ["b"])

        report = engine.inspections[-1]
        self.assertEqual(report["zone"], "data")
        self.assertEqual(report["generation"], 1)
        self.assertEqual(report["device_write_pointer"], 2)
        self.assertEqual(report["safe_write_pointer"], 2)
        self.assertEqual(report["append_free_blocks"], 1)
        self.assertEqual(report["pending_write_count"], 0)
        self.assertEqual(report["live_blocks"][0]["block"], 1)
        self.assertEqual(report["live_blocks"][0]["version"], 1)
        self.assertTrue(
            any(b["code"] == "live_block" for b in report["blockers"])
        )

        request_b = engine.layer.get_request("b")
        self.assertEqual(request_b["status"], "stored")
        self.assertTrue(request_b["applied"])
        self.assertEqual(request_b["stored_location"]["offset"], 1)

    def test_new_generation_fences_reader_reset_and_old_receipt(self):
        engine = replay_file(EXAMPLES / "new-generation-ignores-old-report.jsonl")
        reset_results = [
            item["result"] for item in engine.responses if item["kind"] == "reset"
        ]
        self.assertFalse(reset_results[0]["issued"])
        self.assertTrue(
            any(b["code"] == "active_reader" for b in reset_results[0]["blockers"])
        )
        self.assertTrue(reset_results[1]["issued"])

        report = engine.inspections[-1]
        self.assertEqual(report["generation"], 2)
        self.assertEqual(report["device_write_pointer"], 0)
        self.assertEqual(report["safe_write_pointer"], 0)
        self.assertEqual(report["append_free_blocks"], 3)
        self.assertTrue(report["normal_writable_now"])
        self.assertEqual(len(report["old_generation_receipts"]), 1)
        self.assertEqual(report["old_generation_receipts"][0]["id"], "a")

        read = engine.layer.read_block(0)
        self.assertEqual(read["text"], "on")
        self.assertEqual(read["location"]["zone"], "spare")

    def test_reader_schema_files_replay_without_handler_errors(self):
        for path in sorted(EXAMPLES.glob("*.jsonl")):
            with self.subTest(path=path.name):
                engine = ReplayEngine()
                engine.run_file(path)
                errors = [
                    item for item in engine.responses
                    if isinstance(item["result"], dict) and item["result"].get("ok") is False
                ]
                self.assertEqual(errors, [])


class WriteReservationTests(unittest.TestCase):
    def test_unknown_position_is_not_given_to_next_write(self):
        layer = BlockLayer(layout=layout(zone("data", 2)))
        first = layer.accept_write(
            {"id": "a", "block": 0, "text": "aa", "expected": 0}
        )["request"]
        second = layer.accept_write(
            {"id": "b", "block": 1, "text": "bb", "expected": 0}
        )["request"]
        self.assertEqual(first["location"]["offset"], 0)
        self.assertEqual(second["location"]["offset"], 1)
        self.assertFalse(layer.inspect(block=0)["exists"])

        with self.assertRaises(NoWritableZoneError):
            layer.accept_write({"id": "c", "block": 2, "text": "cc", "expected": 0})

        layer.handle_media(
            {"id": "a", "zone": "data", "generation": 1, "offset": 0,
             "state": "stored", "text": "aa"}
        )
        report = layer.inspect(zone="data")
        self.assertEqual(report["safe_write_pointer"], 2)
        self.assertEqual(report["append_free_blocks"], 0)
        self.assertEqual(layer.read_block(0)["text"], "aa")

    def test_late_conflicting_write_occupies_space_but_does_not_move_reader(self):
        layer = BlockLayer(layout=layout(zone("data", 3)))
        layer.accept_write({"id": "w1", "block": 7, "text": "old", "expected": 0})
        layer.accept_write({"id": "w2", "block": 7, "text": "new", "expected": 0})

        layer.handle_media(
            {"id": "w2", "zone": "data", "generation": 1, "offset": 1,
             "state": "stored", "text": "new"}
        )
        layer.handle_media(
            {"id": "w1", "zone": "data", "generation": 1, "offset": 0,
             "state": "stored", "text": "old"}
        )

        req1 = layer.get_request("w1")
        self.assertEqual(req1["status"], "stored")
        self.assertFalse(req1["applied"])
        self.assertEqual(req1["apply_reason"], "version_no_longer_applicable")
        block = layer.inspect(block=7)
        self.assertEqual(block["version"], 1)
        self.assertEqual(block["location"]["offset"], 1)
        self.assertEqual(block["text"], "new")
        zone_report = layer.inspect(zone="data")
        self.assertEqual(zone_report["true_used_blocks_before_reset"], 2)
        self.assertEqual(zone_report["stale_or_orphan_blocks"], 1)

    def test_failed_response_then_late_stored_is_idempotent_on_requery(self):
        layer = BlockLayer(layout=layout(zone("data", 2)))
        result = layer.write(0, "aa", expected=0, request_id="a", simulate="fail_stored")
        self.assertEqual(result["status"], "unknown")
        self.assertEqual(result["location"]["offset"], 0)

        next_write = layer.accept_write(
            {"id": "b", "block": 1, "text": "bb", "expected": 0}
        )["request"]
        self.assertEqual(next_write["location"]["offset"], 1)

        queried = layer.query_write("a")
        self.assertTrue(queried["applied"])
        self.assertEqual(layer.read_block(0)["text"], "aa")

        resent = layer.write(0, "aa", expected=0, request_id="a")
        self.assertTrue(resent["applied"])
        self.assertEqual(layer.get_request("a")["retry_count"], 1)
        report = layer.inspect(zone="data")
        self.assertEqual(report["device_write_pointer"], 1)
        self.assertEqual(report["safe_write_pointer"], 2)
        self.assertEqual(report["append_free_blocks"], 0)

    def test_never_receipt_reuses_original_request_offset_on_retry(self):
        layer = BlockLayer(layout=layout(zone("data", 1)))
        result = layer.write(0, "aa", expected=0, request_id="a", simulate="never")
        self.assertEqual(result["status"], "never")
        self.assertEqual(layer.inspect(zone="data")["safe_write_pointer"], 0)

        retried = layer.retry_write("a")
        self.assertTrue(retried["applied"])
        self.assertEqual(retried["location"]["offset"], 0)
        self.assertEqual(layer.read_block(0)["text"], "aa")

    def test_known_bad_zone_rejects_new_writes_but_verifies_old_block(self):
        layer = BlockLayer(layout=layout(zone("data", 2)))
        layer.write(0, "aa", expected=0, request_id="a")
        layer.device.mark_bad("data", True)

        with self.assertRaises(NoWritableZoneError):
            layer.write(1, "bb", expected=0, request_id="b")

        self.assertEqual(layer.read_block(0)["text"], "aa")
        layer.device.corrupt("data", 0, generation=1)
        with self.assertRaises(UnreadableBlockError):
            layer.read_block(0)
        block_report = layer.inspect(block=0)
        self.assertFalse(block_report["readable"])
        self.assertIn("不可读", block_report["read_error"])

    def test_readable_old_block_on_bad_zone_can_still_be_moved(self):
        layer = BlockLayer(
            layout=layout(zone("data", 2), zone("spare", 2, reserve=True))
        )
        layer.write(0, "aa", expected=0, request_id="a")
        layer.device.mark_bad("data", True)

        result = layer.collect("data", "spare", collect_id="rescue")
        self.assertEqual(result["state"], "completed")
        self.assertEqual(layer.read_block(0)["location"]["zone"], "spare")

    def test_unreadable_live_block_blocks_collect(self):
        layer = BlockLayer(
            layout=layout(zone("data", 2), zone("spare", 2, reserve=True))
        )
        layer.write(0, "aa", expected=0, request_id="a")
        layer.device.corrupt("data", 0, generation=1)
        with self.assertRaises(MigrationBlockedError):
            layer.start_collect(collect_id="bad", source="data", target="spare")


class ReclaimTests(unittest.TestCase):
    def test_collect_skips_stale_versions_and_moves_only_live(self):
        layer = BlockLayer(
            layout=layout(zone("data", 4), zone("spare", 4, reserve=True))
        )
        layer.write(0, "one", expected=0, request_id="w1")
        layer.write(0, "two", expected=1, request_id="w2")

        plan = layer.start_collect(
            collect_id="c", source="data", target="spare"
        )
        self.assertEqual(plan["item_count"], 1)
        self.assertEqual(plan["items"][0]["version"], 2)
        self.assertEqual(plan["skipped_stale_version_count"], 1)

        result = layer.collect("data", "spare", collect_id="c")
        self.assertEqual(result["state"], "completed")
        block = layer.inspect(block=0)
        self.assertEqual(block["version"], 2)
        self.assertEqual(block["text"], "two")
        self.assertEqual(block["location"]["zone"], "spare")

    def test_online_writes_can_continue_while_collect_is_unconfirmed(self):
        layer = BlockLayer(
            layout=layout(zone("data", 3), zone("spare", 3, reserve=True))
        )
        layer.write(0, "aa", expected=0, request_id="a")
        plan = layer.start_collect(collect_id="c", source="data", target="spare")
        self.assertEqual(plan["state"], "awaiting_confirmation")

        second = layer.write(1, "bb", expected=0, request_id="b")
        self.assertEqual(second["status"], "stored")
        self.assertEqual(second["location"]["zone"], "data")
        self.assertEqual(second["location"]["offset"], 1)

    def test_moved_does_not_switch_reader_after_version_becomes_stale(self):
        layer = BlockLayer(
            layout=layout(zone("data", 4), zone("spare", 2, reserve=True))
        )
        layer.write(0, "old", expected=0, request_id="w1")
        layer.start_collect(collect_id="c", source="data", target="spare")

        layer.write(0, "new", expected=1, request_id="w2")
        result = layer.handle_moved(
            {
                "id": "c",
                "block": 0,
                "version": 1,
                "zone": "spare",
                "generation": 1,
                "offset": 0,
                "text": "old",
            }
        )
        self.assertFalse(result["applicable"])
        block = layer.inspect(block=0)
        self.assertEqual(block["version"], 2)
        self.assertEqual(block["location"]["zone"], "data")
        self.assertEqual(block["text"], "new")

    def test_concurrent_writes_get_distinct_sequential_offsets(self):
        layer = BlockLayer(layout=layout(zone("data", 8)))
        with ThreadPoolExecutor(max_workers=8) as pool:
            results = list(pool.map(
                lambda i: layer.write(i, f"b{i}", 0, f"w{i}"), range(8)
            ))
        self.assertTrue(all(r["applied"] for r in results))
        self.assertEqual(
            sorted(r["location"]["offset"] for r in results), list(range(8))
        )

    def test_moved_with_wrong_bytes_does_not_update_location(self):
        layer = BlockLayer(
            layout=layout(zone("data", 2), zone("spare", 2, reserve=True))
        )
        layer.write(0, "right", expected=0, request_id="w1")
        layer.start_collect(collect_id="c", source="data", target="spare")
        with self.assertRaises(MediaError):
            layer.handle_moved(
                {
                    "id": "c",
                    "block": 0,
                    "version": 1,
                    "zone": "spare",
                    "generation": 1,
                    "offset": 0,
                    "text": "wrong",
                }
            )
        self.assertEqual(layer.inspect(block=0)["location"]["zone"], "data")

    def test_two_concurrent_collects_cannot_commit_last_slot_twice(self):
        layer = BlockLayer(
            layout=layout(zone("data", 2), zone("spare", 1, reserve=True))
        )
        layer.write(0, "aa", expected=0, request_id="a")
        barrier = threading.Barrier(2)

        def attempt(index: int):
            barrier.wait(timeout=5)
            try:
                return ("ok", layer.start_collect(
                    collect_id=f"c{index}", source="data", target="spare"
                ))
            except MigrationSpaceError as exc:
                return ("blocked", str(exc))

        with ThreadPoolExecutor(max_workers=2) as pool:
            results = list(pool.map(attempt, [1, 2]))

        states = [state for state, _ in results]
        self.assertEqual(states.count("ok"), 1, results)
        self.assertEqual(states.count("blocked"), 1, results)
        spare = layer.inspect(zone="spare")
        self.assertEqual(spare["safe_write_pointer"], 1)
        self.assertEqual(spare["append_free_blocks"], 0)
        self.assertEqual(len(layer.migrations), 1)

    def test_reserve_zone_is_not_used_by_normal_writes(self):
        layer = BlockLayer(layout=layout(zone("only-migrate", 2, reserve=True)))
        with self.assertRaises(NoWritableZoneError):
            layer.write(0, "aa", expected=0, request_id="a")

    def test_zone_recycles_and_accepts_writes_in_new_generation(self):
        layer = BlockLayer(
            layout=layout(
                zone("data", 2),
                zone("spare", 2, reserve=True),
            )
        )
        layer.write(0, "a", 0, "a")
        layer.write(1, "b", 0, "b")
        self.assertEqual(layer.inspect(zone="data")["append_free_blocks"], 0)

        moved = layer.collect("data", "spare", collect_id="gc")
        self.assertEqual(moved["state"], "completed")
        self.assertTrue(layer.reset_zone("data")["issued"])
        layer.handle_reset_ack({"zone": "data", "generation": 2, "next": 0})

        result = layer.write(2, "c", 0, "c")
        self.assertEqual(result["location"]["generation"], 2)
        self.assertEqual(result["location"]["offset"], 0)
        self.assertEqual(layer.read_block(0)["location"]["zone"], "spare")
        self.assertEqual(layer.read_block(2)["location"]["zone"], "data")

    def test_active_reader_blocks_reset_until_released(self):
        layer = BlockLayer(
            layout=layout(zone("data", 2), zone("spare", 2, reserve=True))
        )
        layer.write(0, "aa", expected=0, request_id="a")
        layer.open_reader(0, "r")
        layer.collect("data", "spare", collect_id="c")

        blocked = layer.reset_zone("data")
        self.assertFalse(blocked["issued"])
        self.assertIn("active_reader", [b["code"] for b in blocked["blockers"]])
        why = layer.why_not_free("data")
        self.assertFalse(why["free_yet"])
        self.assertTrue(why["why_not_free_zh"])

        layer.end_read("r")
        issued = layer.reset_zone("data")
        self.assertTrue(issued["issued"])
        completed = layer.handle_reset_ack(
            {"zone": "data", "generation": 2, "next": 0}
        )
        self.assertTrue(completed["completed"])


class RestartAndPersistenceTests(unittest.TestCase):
    def test_pending_write_and_reset_survive_object_restart(self):
        with tempfile.TemporaryDirectory() as directory:
            state_path = Path(directory) / "state.json"
            layer = BlockLayer(
                layout=layout(zone("data", 2)), state_path=state_path
            )
            layer.accept_write({"id": "w", "block": 0, "text": "aa", "expected": 0})
            layer.reset_zone("data")
            # reset should be blocked by pending write; make a no-write zone instead.
            self.assertIsNone(layer.runtime["data"]["reset"])

            empty = BlockLayer(
                layout=layout(zone("empty", 1)), state_path=Path(directory) / "e.json"
            )
            issued = empty.reset_zone("empty")
            self.assertTrue(issued["issued"])
            empty.restart()
            self.assertEqual(empty.restart_count, 1)
            self.assertIsNotNone(empty.runtime["empty"]["reset"])
            report = empty.inspect(zone="empty")
            self.assertTrue(
                any(b["code"] == "reset_already_issued_waiting_ack" for b in report["blockers"])
            )

            reloaded = BlockLayer.open(state_path)
            self.assertIn("w", reloaded.requests)
            self.assertEqual(reloaded.requests["w"]["status"], "pending")

    def test_state_file_roundtrip_and_late_old_generation_report(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "state.json"
            layer = BlockLayer(
                layout=layout(
                    zone("data", 1),
                    zone("spare", 1, reserve=True),
                ),
                state_path=path,
            )
            layer.write(0, "aa", expected=0, request_id="a")
            layer.collect("data", "spare", collect_id="c")
            self.assertTrue(layer.reset_zone("data")["issued"])
            ack = layer.handle_reset_ack(
                {"zone": "data", "generation": 2, "next": 0}
            )
            self.assertTrue(ack["completed"])
            layer.save()

            reloaded = BlockLayer.open(path)
            old = reloaded.handle_media(
                {"id": "a", "zone": "data", "generation": 1, "offset": 0,
                 "state": "stored", "text": "aa"}
            )
            self.assertFalse(old["handled"])
            self.assertEqual(old["reason"], "old_generation")
            report = reloaded.inspect(zone="data")
            self.assertEqual(report["generation"], 2)
            self.assertEqual(report["safe_write_pointer"], 0)
            self.assertEqual(report["device_write_pointer"], 0)

            row = json.loads(path.read_text(encoding="utf-8"))
            self.assertEqual(row["format"], "blocklayer-state")


if __name__ == "__main__":
    unittest.main()
