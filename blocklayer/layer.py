"""可持续读写、可回收、可解释阻塞的块设备层。

设计要点：
- 逻辑块 -> 当前可信物理位置；迁移不增加逻辑版本。
- 物理位置按 zone/generation/offset 唯一确认，未决请求也推进安全高水位。
- 所有检查与承诺在同一把可重入锁内完成，避免两个回收请求抢到同一末槽。
- 状态可 JSON 序列化，restart() 通过序列化/恢复演练进程重启。
"""

from __future__ import annotations

import json
import os
import threading
import uuid
from copy import deepcopy
from pathlib import Path
from typing import Any, Iterable

from .device import (
    GenerationObsoleteError,
    MediaError,
    SyntheticDevice,
    UncertainWriteError,
    UnreadableBlockError,
)

UNRESOLVED_WRITE_STATES = {
    "pending",
    "accepted",
    "unknown",
    "queued",
    "uncertain",
    "device_error",
}


class BlockLayerError(RuntimeError):
    """块层领域错误基类。"""

    def __init__(self, message: str, report: dict[str, Any] | None = None):
        super().__init__(message)
        self.report = report or {}


class NoWritableZoneError(BlockLayerError):
    pass


class VersionConflictError(BlockLayerError):
    pass


class MigrationBlockedError(BlockLayerError):
    pass


class MigrationSpaceError(BlockLayerError):
    pass


class ReaderNotFoundError(BlockLayerError):
    pass


def _block_key(block: Any) -> str:
    return f"b:{block}"


def _location_key(location: dict[str, Any]) -> str:
    return f"{location['zone']}#{location['generation']}@{location['offset']}"


def _now_text(at: int | None = None) -> str:
    return f"at={at}" if at is not None else "local-time"


class BlockLayer:
    def __init__(
        self,
        layout: dict[str, Any] | Iterable[dict[str, Any]] | None = None,
        *,
        device: SyntheticDevice | None = None,
        state_path: str | Path | None = None,
        autosave: bool = True,
    ) -> None:
        self.lock = threading.RLock()
        self.state_path = Path(state_path) if state_path else None
        self.autosave = autosave
        self.device = device or SyntheticDevice()
        self.runtime: dict[str, dict[str, Any]] = {}
        self.slots: dict[str, dict[str, Any]] = {}
        self.requests: dict[str, dict[str, Any]] = {}
        self.blocks: dict[str, dict[str, Any]] = {}
        self.readers: dict[str, dict[str, Any]] = {}
        self.migrations: dict[str, dict[str, Any]] = {}
        self.events: list[dict[str, Any]] = []
        self.ignored_receipts: list[dict[str, Any]] = []
        self.restart_count = 0

        if layout is not None:
            if isinstance(layout, dict) and layout.get("block_size"):
                self.device.block_size = int(layout["block_size"])
            self.add_layout(layout)
        self._ensure_runtime()

    # ------------------------------------------------------------------
    # 持久化与重启
    # ------------------------------------------------------------------
    @classmethod
    def open(
        cls,
        path: str | Path,
        layout: dict[str, Any] | list[dict[str, Any]] | None = None,
    ) -> "BlockLayer":
        p = Path(path)
        if p.exists():
            return cls.from_dict(json.loads(p.read_text(encoding="utf-8")), state_path=p)
        if layout is None:
            raise FileNotFoundError(f"状态文件不存在，且未提供布局: {p}")
        layer = cls(layout=layout, state_path=p)
        layer.save()
        return layer

    def save(self) -> None:
        if self.state_path is None or not self.autosave:
            return
        self.state_path.parent.mkdir(parents=True, exist_ok=True)
        tmp = self.state_path.with_name(self.state_path.name + ".tmp")
        tmp.write_text(
            json.dumps(self.to_dict(), ensure_ascii=False, indent=2, sort_keys=False),
            encoding="utf-8",
        )
        os.replace(tmp, self.state_path)

    def to_dict(self) -> dict[str, Any]:
        with self.lock:
            return {
                "format": "blocklayer-state",
                "version": 1,
                "restart_count": self.restart_count,
                "runtime": deepcopy(self.runtime),
                "slots": deepcopy(self.slots),
                "requests": deepcopy(self.requests),
                "blocks": deepcopy(self.blocks),
                "readers": deepcopy(self.readers),
                "migrations": deepcopy(self.migrations),
                "events": self.events[-500:],
                "ignored_receipts": self.ignored_receipts[-200:],
                "device": self.device.to_dict(),
            }

    @classmethod
    def from_dict(
        cls, row: dict[str, Any], *, state_path: str | Path | None = None
    ) -> "BlockLayer":
        layer = cls(
            device=SyntheticDevice.from_dict(row.get("device", {})),
            state_path=state_path,
        )
        layer.restart_count = int(row.get("restart_count", 0))
        layer.runtime = deepcopy(row.get("runtime", {}))
        layer.slots = deepcopy(row.get("slots", {}))
        layer.requests = deepcopy(row.get("requests", {}))
        layer.blocks = deepcopy(row.get("blocks", {}))
        layer.readers = deepcopy(row.get("readers", {}))
        layer.migrations = deepcopy(row.get("migrations", {}))
        layer.events = deepcopy(row.get("events", []))
        layer.ignored_receipts = deepcopy(row.get("ignored_receipts", []))
        layer._ensure_runtime()
        return layer

    def restart(self, at: int | None = None) -> dict[str, Any]:
        """模拟协调进程重启：状态全部从持久形式恢复。"""
        with self.lock:
            pending_writes = [
                self._public_request(req)
                for req in self.requests.values()
                if req.get("status") in UNRESOLVED_WRITE_STATES
            ]
            pending_resets = []
            for name, rt in self.runtime.items():
                if rt.get("reset"):
                    pending_resets.append({"zone": name, **rt["reset"]})
                elif (rt.get("reset_intent") or {}).get("state") == (
                    "blocked_waiting_for_quiesce"
                ):
                    pending_resets.append({"zone": name, **rt["reset_intent"]})
            self.restart_count += 1
            self._event(
                "restart",
                at,
                {
                    "restart_count": self.restart_count,
                    "pending_writes": len(pending_writes),
                    "pending_resets": len(pending_resets),
                },
            )
            state_path = self.state_path
            row = self.to_dict()
            restored = BlockLayer.from_dict(row, state_path=state_path)
            self.__dict__.update(restored.__dict__)
            self.lock = threading.RLock()
            self.save()
            return {
                "restarted": True,
                "restart_count": self.restart_count,
                "pending_writes": pending_writes,
                "pending_resets": pending_resets,
            }

    def _ensure_runtime(self) -> None:
        for name in self.device.zones:
            if name not in self.runtime:
                report = self.device.report(name)
                self.runtime[name] = {
                    "safe_next": report["next"],
                    "draining": False,
                    "reset": None,
                    "reset_intent": None,
                    "last_reset": None,
                }
            rt = self.runtime[name]
            report = self.device.report(name)
            rt["safe_next"] = max(int(rt.get("safe_next", 0)), report["next"])
            rt.setdefault("draining", False)
            rt.setdefault("reset", None)
            rt.setdefault("reset_intent", None)
            rt.setdefault("last_reset", None)

    def _event(self, kind: str, at: int | None, detail: dict[str, Any]) -> None:
        self.events.append({"at": at, "kind": kind, "detail": detail})
        if len(self.events) > 1000:
            self.events = self.events[-500:]

    # ------------------------------------------------------------------
    # 分区布局
    # ------------------------------------------------------------------
    def add_layout(
        self, layout: dict[str, Any] | Iterable[dict[str, Any]], at: int | None = None
    ) -> list[dict[str, Any]]:
        if isinstance(layout, dict) and "zones" in layout:
            rows = layout["zones"]
        elif isinstance(layout, list):
            rows = layout
        elif isinstance(layout, dict) and ("zone" in layout or "name" in layout):
            rows = [layout]
        else:
            raise ValueError("无法识别的分区布局")
        return [self.upsert_zone(row, at=at) for row in rows]

    def upsert_zone(self, record: dict[str, Any], at: int | None = None) -> dict[str, Any]:
        with self.lock:
            name = str(record.get("zone", record.get("name")))
            if not name or name == "None":
                raise ValueError("zone 消息缺少 zone/name")
            capacity = record.get("capacity")
            if not self.device.has_zone(name):
                if capacity is None:
                    raise KeyError(f"未知写区且未提供 capacity: {name}")
                self.device.add_zone(
                    name=name,
                    capacity=int(capacity),
                    generation=int(record.get("generation", 1)),
                    next_pointer=int(record.get("next", 0)),
                    reserve=bool(record.get("reserve", False)),
                    bad=bool(record.get("bad", False)),
                )
                self.runtime[name] = {
                    "safe_next": int(record.get("next", 0)),
                    "draining": False,
                    "reset": None,
                    "reset_intent": None,
                    "last_reset": None,
                }
            else:
                z = self.device._zone(name)
                rt = self.runtime[name]
                if capacity is not None and int(capacity) != z["capacity"]:
                    cap = int(capacity)
                    if cap < max(rt["safe_next"], z["next"]):
                        raise ValueError("不能把容量缩到已用高水位以下")
                    z["capacity"] = cap
                if "reserve" in record:
                    z["reserve"] = bool(record["reserve"])
                if "bad" in record:
                    z["bad"] = bool(record["bad"])

                report_gen = record.get("generation")
                report_next = record.get("next")
                current_gen = z["generation"]
                if report_gen is not None:
                    report_gen = int(report_gen)
                    if report_gen < current_gen:
                        self._event(
                            "stale_zone_report_ignored",
                            at,
                            {"zone": name, "generation": report_gen, "current": current_gen},
                        )
                    elif report_gen == current_gen:
                        if report_next is not None:
                            self.device.note_pointer(name, int(report_next))
                            rt["safe_next"] = max(rt["safe_next"], z["next"])
                    elif report_next == 0:
                        self._complete_reset(
                            name, report_gen, 0, at, source="zone_report"
                        )
                    else:
                        rt["reset"] = {
                            "state": "awaiting_zero_pointer",
                            "requested_generation": current_gen,
                            "reported_generation": report_gen,
                            "reported_next": int(report_next),
                            "at": at,
                        }
            self._event("zone_upserted", at, self.device.report(name))
            self.save()
            return self.device.report(name)

    # ------------------------------------------------------------------
    # 写申请与回执
    # ------------------------------------------------------------------
    def accept_write(
        self, record: dict[str, Any] | None = None, *, at: int | None = None, **kwargs: Any
    ) -> dict[str, Any]:
        row = dict(record or {})
        row.update(kwargs)
        with self.lock:
            request_id = str(row.get("id") or row.get("request_id") or uuid.uuid4().hex)
            if request_id in self.requests:
                queried = self.query_write(request_id, at=at)
                return {"duplicate": True, "request": queried}

            block = row.get("block")
            if block is None:
                raise ValueError("write 缺少 block")
            if "text" not in row and "data" not in row:
                raise ValueError("write 缺少 text/data")
            text = row.get("text")
            data = row.get("data")
            if data is not None and isinstance(data, bytes):
                text = data.decode("utf-8", errors="replace")
            expected = int(row.get("expected", 0))
            bkey = _block_key(block)
            current_version = self.blocks.get(bkey, {}).get("version", 0)
            version_current = expected == current_version

            zone_name = self._choose_write_zone(row.get("zone"))
            if zone_name is None:
                report = self.inspect(at=at)
                raise NoWritableZoneError(
                    "没有可安排新写的普通写区；请触发回收/复位或接入新布局",
                    report,
                )
            z = self.device._zone(zone_name)
            rt = self.runtime[zone_name]
            generation = z["generation"]
            safe_next = max(int(rt["safe_next"]), z["next"])
            if safe_next >= z["capacity"]:
                raise NoWritableZoneError(
                    f"{zone_name} 顺序写高水位 {safe_next} 已到容量 {z['capacity']}",
                    self.inspect(zone=zone_name, at=at),
                )
            offset = safe_next
            rt["safe_next"] = offset + 1
            location = {
                "zone": zone_name,
                "generation": generation,
                "offset": offset,
            }
            lkey = _location_key(location)
            self.slots[lkey] = {
                "key": lkey,
                "state": "reserved",
                "role": "write_reservation",
                "request_id": request_id,
                "block": block,
                "block_key": bkey,
                "expected_version": expected,
                "zone": zone_name,
                "generation": generation,
                "offset": offset,
                "text": text,
            }
            req = {
                "id": request_id,
                "block": block,
                "block_key": bkey,
                "text": text,
                "expected": expected,
                "status": "pending",
                "version_current_at_submission": version_current,
                "location": location,
                "stored_location": None,
                "applied": False,
                "apply_reason": None,
                "submitted_at": at,
                "resolved_at": None,
                "receipts": [],
                "retry_count": 0,
            }
            self.requests[request_id] = req
            self._event("write_accepted", at, self._public_request(req))
            self.save()
            return {"duplicate": False, "request": self._public_request(req)}

    def write(
        self,
        block: Any,
        text: str | bytes,
        expected: int = 0,
        request_id: str | None = None,
        *,
        at: int | None = None,
        simulate: str | None = None,
        disposition: str = "stored",
    ) -> dict[str, Any]:
        """项目内块写入口。默认由合成设备立即给出 stored 证明。"""
        rid = request_id or f"w-{uuid.uuid4().hex[:12]}"
        if isinstance(text, bytes):
            payload = text
            text_value = text.decode("utf-8", errors="replace")
        else:
            payload = text.encode("utf-8")
            text_value = text
        with self.lock:
            if rid in self.requests:
                return self.retry_write(rid, at=at)

            accepted = self.accept_write(
                {
                    "id": rid,
                    "block": block,
                    "text": text_value,
                    "expected": expected,
                },
                at=at,
            )
            req = self.requests[rid]
            disposition = simulate or disposition
            loc = req["location"]
            try:
                receipt = self.device.write(
                    loc["zone"],
                    payload,
                    rid,
                    disposition=disposition,
                    offset=loc["offset"],
                    generation=loc["generation"],
                )
                self.handle_media(receipt, at=at)
            except UncertainWriteError as exc:
                # 调用端看到“失败”，但请求仍按未知处理，位置绝不释放。
                self.handle_media(exc.receipt, at=at)
                self.requests[rid]["last_client_error"] = str(exc)
                self.save()
            except MediaError as exc:
                req = self.requests[rid]
                req["status"] = "device_error"
                req["error"] = str(exc)
                self.save()
                raise
            return self.get_request(rid)

    def retry_write(self, request_id: str, at: int | None = None) -> dict[str, Any]:
        """请求重送：先查原状态；只有确定性 never 才在原位置重发。"""
        with self.lock:
            req = self._require_request(request_id)
            req["retry_count"] += 1
            self._event("write_retry_query", at, {"id": request_id})
            self.save()
        queried = self.query_write(request_id, at=at)
        req = self.requests[request_id]
        if req.get("status") == "never" and req.get("location"):
            loc = req["location"]
            if loc["generation"] != self.device.report(loc["zone"])["generation"]:
                raise GenerationObsoleteError("原请求代次已复位，不能在旧位置重写")
            payload = (req.get("text") or "").encode("utf-8")
            # 若 never 位于高水位末端，_maybe_rollback_tail 已允许复用该偏移。
            receipt = self.device.write(
                loc["zone"],
                payload,
                request_id,
                disposition="stored",
                offset=loc["offset"],
                generation=loc["generation"],
            )
            self.handle_media(receipt, at=at)
        return self.get_request(request_id)

    def query_write(self, request_id: str, at: int | None = None) -> dict[str, Any]:
        with self.lock:
            req = self._require_request(request_id)
            try:
                receipt = self.device.query(request_id)
            except KeyError:
                return self._public_request(req)
            if receipt["state"] == "stored" and req.get("status") != "stored":
                self.handle_media(receipt, at=at)
                return self.get_request(request_id)
            if receipt["state"] == "never" and req.get("status") != "never":
                self.handle_media(receipt, at=at)
                return self.get_request(request_id)
            if receipt["state"] == "unknown" and req.get("status") not in {"stored", "never"}:
                req["status"] = "unknown"
                req["last_query_at"] = at
                self.save()
            return self._public_request(req)

    def get_request(self, request_id: str) -> dict[str, Any]:
        with self.lock:
            return self._public_request(self._require_request(request_id))

    # 对称命名别名。
    write_block = write

    def _require_request(self, request_id: str) -> dict[str, Any]:
        try:
            return self.requests[str(request_id)]
        except KeyError as exc:
            raise KeyError(f"未知写请求: {request_id}") from exc

    def _choose_write_zone(self, preferred: str | None = None) -> str | None:
        candidates: list[tuple[int, str]] = []
        for name, z in self.device.zones.items():
            rt = self.runtime[name]
            if preferred is not None and name != preferred:
                continue
            if z["reserve"] or z["bad"]:
                continue
            if z.get("reset_in_progress") or rt.get("reset"):
                continue
            if rt.get("draining"):
                continue
            safe_next = max(rt["safe_next"], z["next"])
            free = z["capacity"] - safe_next
            if free > 0:
                # 优先用剩余空间少的普通区，让旧区尽快进入回收；也可换成最大空间策略。
                candidates.append((free, name))
        if not candidates:
            return None
        candidates.sort()
        return candidates[0][1]

    def handle_media(
        self, record: dict[str, Any], at: int | None = None
    ) -> dict[str, Any]:
        row = dict(record)
        rid = str(row.get("id") or row.get("request_id"))
        if not rid or rid == "None":
            raise ValueError("media 缺少 id")
        zone_name = str(row["zone"])
        generation = int(row["generation"])
        offset = int(row["offset"])
        state = str(row["state"])
        location = {
            "zone": zone_name,
            "generation": generation,
            "offset": offset,
        }
        lkey = _location_key(location)

        with self.lock:
            if not self.device.has_zone(zone_name):
                raise KeyError(f"回执引用未知写区: {zone_name}")
            z = self.device._zone(zone_name)
            if generation < z["generation"]:
                audit = {
                    "at": at,
                    "id": rid,
                    "zone": zone_name,
                    "generation": generation,
                    "offset": offset,
                    "state": state,
                    "reason": "old_generation_cannot_rewrite_pointer",
                    "current_generation": z["generation"],
                }
                self.ignored_receipts.append(audit)
                if rid in self.requests:
                    req = self.requests[rid]
                    req.setdefault("old_generation_receipts", []).append(
                        {"at": at, "state": state, "location": location}
                    )
                    req["late_after_reset"] = True
                self._event("old_generation_media_ignored", at, audit)
                self.save()
                return {"handled": False, "reason": "old_generation", "audit": audit}

            if generation > z["generation"]:
                audit = {
                    "at": at,
                    "id": rid,
                    "zone": zone_name,
                    "generation": generation,
                    "offset": offset,
                    "state": state,
                    "reason": "future_generation_not_adopted_without_reset_report",
                    "current_generation": z["generation"],
                }
                self.ignored_receipts.append(audit)
                self.save()
                return {"handled": False, "reason": "future_generation", "audit": audit}

            rt = self.runtime[zone_name]
            # 让合成设备也保留该请求的原始回执状态，重送时可向设备查询。
            self.device.adopt_receipt(row, None)
            if rid not in self.requests:
                self.requests[rid] = {
                    "id": rid,
                    "block": row.get("block"),
                    "block_key": _block_key(row["block"]) if row.get("block") is not None else None,
                    "text": row.get("text"),
                    "expected": row.get("expected"),
                    "status": "orphan_receipt",
                    "location": location,
                    "stored_location": None,
                    "applied": False,
                    "apply_reason": "request_unknown_after_recovery",
                    "submitted_at": None,
                    "resolved_at": at,
                    "receipts": [],
                    "retry_count": 0,
                }
            req = self.requests[rid]
            req.setdefault("receipts", []).append({"at": at, **row})
            req["last_report"] = {"at": at, **row}

            # 任何当前代次的位置报告都把安全高水位顶到其后，防止覆盖。
            if state in {"stored", "unknown"}:
                rt["safe_next"] = max(int(rt["safe_next"]), z["next"], offset + 1)

            if state == "unknown":
                req["status"] = "unknown"
                req["location"] = location
                slot = self.slots.get(lkey)
                if slot is None:
                    slot = {
                        "key": lkey,
                        "state": "uncertain",
                        "role": "write_reservation",
                        "request_id": rid,
                        "zone": zone_name,
                        "generation": generation,
                        "offset": offset,
                    }
                    self.slots[lkey] = slot
                else:
                    slot["state"] = "uncertain"
                self._event("media_unknown", at, {"id": rid, "location": location})
                self.save()
                return {"handled": True, "state": "unknown", "request": self._public_request(req)}

            if state == "never":
                req["status"] = "never"
                req["resolved_at"] = at
                req["apply_reason"] = "device_reported_never"
                slot = self.slots.get(lkey)
                if slot:
                    slot["state"] = "never"
                self._maybe_rollback_tail(zone_name, generation, offset)
                self._event("media_never", at, {"id": rid, "location": location})
                self.save()
                return {"handled": True, "state": "never", "request": self._public_request(req)}

            if state != "stored":
                raise ValueError(f"未知 media.state: {state}")

            text = row.get("text") or req.get("text")
            data = (text or "").encode("utf-8") if text is not None else b""
            try:
                self.device.adopt_receipt(row, data)
                actual = self.device.read(zone_name, offset, generation)
                if actual != data:
                    raise MediaError("读回字节与回执文本不一致")
            except MediaError as exc:
                req["status"] = "proof_failed"
                req["error"] = str(exc)
                self._event("media_proof_failed", at, {"id": rid, "error": str(exc)})
                self.save()
                raise

            rt["safe_next"] = max(int(rt["safe_next"]), z["next"], offset + 1)
            slot = self.slots.get(lkey, {"key": lkey})
            slot.update(
                {
                    "state": "stored",
                    "readable": True,
                    "role": slot.get("role") if slot.get("role") != "reserved" else "unapplied_write",
                    "request_id": rid,
                    "block": req.get("block"),
                    "block_key": req.get("block_key"),
                    "expected_version": req.get("expected"),
                    "zone": zone_name,
                    "generation": generation,
                    "offset": offset,
                    "text": text,
                    "confirmed_at": at,
                }
            )
            self.slots[lkey] = slot
            req["status"] = "stored"
            req["resolved_at"] = at
            req["stored_location"] = location
            self._apply_write_if_version_matches(req, slot, location, at)
            self._event(
                "media_stored",
                at,
                {
                    "id": rid,
                    "location": location,
                    "applied": req.get("applied"),
                    "apply_reason": req.get("apply_reason"),
                },
            )
            self.save()
            return {"handled": True, "state": "stored", "request": self._public_request(req)}

    def _apply_write_if_version_matches(
        self,
        req: dict[str, Any],
        slot: dict[str, Any],
        location: dict[str, Any],
        at: int | None,
    ) -> None:
        if req.get("applied"):
            return
        bkey = req.get("block_key")
        expected = req.get("expected")
        if bkey is None or expected is None:
            req["applied"] = False
            req["apply_reason"] = "missing_logical_block_or_expected_version"
            slot["role"] = "orphan_stored"
            return
        current = self.blocks.get(bkey)
        current_version = current["version"] if current else 0
        if int(expected) != int(current_version):
            req["applied"] = False
            req["apply_reason"] = "version_no_longer_applicable"
            req["applied_version"] = int(expected) + 1
            slot["role"] = "stale_version"
            return

        if current and current.get("location"):
            old_key = _location_key(current["location"])
            old_slot = self.slots.get(old_key)
            if old_slot is not None:
                old_slot["role"] = "stale_version"

        block_value = req.get("block")
        if block_value is None and current is not None:
            block_value = current.get("block")
        self.blocks[bkey] = {
            "block": block_value,
            "version": int(expected) + 1,
            "location": dict(location),
            "text": req.get("text"),
            "updated_at": at,
        }
        req["applied"] = True
        req["apply_reason"] = "committed_after_media_proof"
        req["applied_version"] = int(expected) + 1
        slot["role"] = "live"
        slot["block_version"] = int(expected) + 1

    def _maybe_rollback_tail(self, zone: str, generation: int, offset: int) -> None:
        """确定性 never 且位于本代次高水位末端时，允许安全回收该承诺位。"""
        rt = self.runtime[zone]
        high = int(rt["safe_next"])
        if offset != high - 1:
            return
        for req in self.requests.values():
            loc = req.get("location") or {}
            if (
                loc.get("zone") == zone
                and loc.get("generation") == generation
                and int(loc.get("offset", -1)) > offset
                and req.get("status") in UNRESOLVED_WRITE_STATES
            ):
                return
        for mig in self.migrations.values():
            for item in mig.get("items", []):
                loc = item.get("target") or {}
                if (
                    loc.get("zone") == zone
                    and loc.get("generation") == generation
                    and int(loc.get("offset", -1)) > offset
                    and item.get("state") in {"reserved", "awaiting_confirmation"}
                ):
                    return
        rt["safe_next"] = offset

    # ------------------------------------------------------------------
    # 读与 reader 钉住
    # ------------------------------------------------------------------
    def read(
        self,
        block: Any,
        reader: str | None = None,
        *,
        at: int | None = None,
    ) -> dict[str, Any]:
        if reader is None:
            return self._read_once(block, at=at)
        return self.open_reader(block, str(reader), at=at)

    def read_block(self, block: Any, *, at: int | None = None) -> dict[str, Any]:
        return self._read_once(block, at=at)

    get_block = read_block

    def _read_once(self, block: Any, at: int | None) -> dict[str, Any]:
        with self.lock:
            bstate = self._require_block(block)
            loc = bstate["location"]
            try:
                data = self.device.read(loc["zone"], loc["offset"], loc["generation"])
            except MediaError as exc:
                self._mark_probe_unreadable(loc, str(exc))
                raise
            return {
                "block": block,
                "version": bstate["version"],
                "location": loc,
                "text": data.decode("utf-8"),
                "readable": True,
            }

    def open_reader(
        self, block: Any, reader: str, at: int | None = None
    ) -> dict[str, Any]:
        with self.lock:
            if reader in self.readers:
                raise ValueError(f"reader 已存在: {reader}")
            bstate = self._require_block(block)
            loc = dict(bstate["location"])
            try:
                data = self.device.read(loc["zone"], loc["offset"], loc["generation"])
            except MediaError as exc:
                self._mark_probe_unreadable(loc, str(exc))
                self.save()
                raise UnreadableBlockError(
                    f"逻辑块 {block} 当前位置不可读，不能为 reader {reader} 建立有效读位: {exc}"
                ) from exc
            record = {
                "reader": reader,
                "block": block,
                "block_key": _block_key(block),
                "version": bstate["version"],
                "location": loc,
                "opened_at": at,
                "last_read_at": at,
            }
            self.readers[reader] = record
            lkey = _location_key(loc)
            if lkey in self.slots:
                self.slots[lkey].setdefault("active_readers", []).append(reader)
            self._event("reader_opened", at, {"reader": reader, "location": loc})
            self.save()
            return {
                "reader": reader,
                "block": block,
                "version": bstate["version"],
                "location": loc,
                "text": data.decode("utf-8"),
                "readable": True,
            }

    def read_as_reader(self, reader: str, at: int | None = None) -> dict[str, Any]:
        with self.lock:
            record = self._require_reader(reader)
            loc = record["location"]
            data = self.device.read(loc["zone"], loc["offset"], loc["generation"])
            record["last_read_at"] = at
            self.save()
            return {
                "reader": reader,
                "block": record["block"],
                "version": record["version"],
                "location": loc,
                "text": data.decode("utf-8"),
            }

    def end_read(self, reader: str, at: int | None = None) -> dict[str, Any]:
        with self.lock:
            record = self._require_reader(reader)
            loc = record["location"]
            lkey = _location_key(loc)
            slot = self.slots.get(lkey)
            if slot and reader in slot.get("active_readers", []):
                slot["active_readers"].remove(reader)
            removed = self.readers.pop(reader)
            self._event("reader_closed", at, {"reader": reader, "location": loc})
            self.save()
            return {"ended": True, "reader": reader, "record": removed}

    def _require_reader(self, reader: str) -> dict[str, Any]:
        try:
            return self.readers[str(reader)]
        except KeyError as exc:
            raise ReaderNotFoundError(f"未知 reader: {reader}") from exc

    def _require_block(self, block: Any) -> dict[str, Any]:
        bkey = _block_key(block)
        try:
            return self.blocks[bkey]
        except KeyError as exc:
            raise KeyError(f"逻辑块尚不可读: {block}") from exc

    def _mark_probe_unreadable(self, loc: dict[str, Any], error: str) -> None:
        lkey = _location_key(loc)
        if lkey in self.slots:
            self.slots[lkey]["probe_readable"] = False
            self.slots[lkey]["read_error"] = error

    # ------------------------------------------------------------------
    # 回收/搬迁
    # ------------------------------------------------------------------
    def start_collect(
        self,
        record: dict[str, Any] | None = None,
        *,
        collect_id: str | None = None,
        source: str | None = None,
        target: str | None = None,
        at: int | None = None,
        drain_writes: bool = False,
    ) -> dict[str, Any]:
        row = dict(record or {})
        cid = str(collect_id or row.get("id") or uuid.uuid4().hex)
        source = str(source or row.get("from") or row.get("source"))
        target_name = target or row.get("target")
        if not source or source == "None":
            raise ValueError("collect 缺少 from/source")

        with self.lock:
            if cid in self.migrations:
                return self._public_migration(self.migrations[cid])

            if not self.device.has_zone(source):
                raise KeyError(f"collect 引用未知源区: {source}")
            source_report = self.device.report(source)

            live_items: list[dict[str, Any]] = []
            unreadable: list[dict[str, Any]] = []
            for bstate in self.blocks.values():
                loc = bstate.get("location") or {}
                if loc.get("zone") != source:
                    continue
                try:
                    data = self.device.read(
                        loc["zone"], loc["offset"], loc["generation"]
                    )
                    text = data.decode("utf-8")
                except MediaError as exc:
                    unreadable.append(
                        {
                            "code": "unreadable_live_block",
                            "block": bstate.get("block"),
                            "version": bstate["version"],
                            "location": loc,
                            "error": str(exc),
                        }
                    )
                    continue
                live_items.append(
                    {
                        "block": bstate.get("block"),
                        "block_key": _block_key(bstate.get("block")),
                        "version": bstate["version"],
                        "source": dict(loc),
                        "text": text,
                        "data_b64": None,  # text is enough for short bytes; kept explicit below.
                    }
                )

            if unreadable:
                report = self.inspect(zone=source, at=at)
                raise MigrationBlockedError(
                    f"源区 {source} 有 {len(unreadable)} 个不可验证活块，不能安全搬迁/复位",
                    {"unreadable": unreadable, "zone": report},
                )

            target_zone = self._choose_target_zone(target_name, len(live_items))
            if target_zone is None:
                space = self.inspect(at=at).get("space", {})
                raise MigrationSpaceError(
                    "没有足够的目的区空间兑现本次搬迁；运维预留区不会分给普通写",
                    {"needed_blocks": len(live_items), "space": space},
                )

            tz = self.device._zone(target_zone)
            trt = self.runtime[target_zone]
            target_generation = tz["generation"]
            start_offset = max(int(trt["safe_next"]), tz["next"])
            if start_offset + len(live_items) > tz["capacity"]:
                raise MigrationSpaceError(
                    "目的区剩余空间不足",
                    {
                        "needed_blocks": len(live_items),
                        "target": target_zone,
                        "free_blocks": tz["capacity"] - start_offset,
                    },
                )

            items: list[dict[str, Any]] = []
            for index, item in enumerate(live_items):
                offset = start_offset + index
                target_location = {
                    "zone": target_zone,
                    "generation": target_generation,
                    "offset": offset,
                }
                target_key = _location_key(target_location)
                self.slots[target_key] = {
                    "key": target_key,
                    "state": "reserved",
                    "role": "migration_reservation",
                    "move_id": cid,
                    "block": item["block"],
                    "block_key": item["block_key"],
                    "block_version": item["version"],
                    "zone": target_zone,
                    "generation": target_generation,
                    "offset": offset,
                    "text": item["text"],
                }
                items.append(
                    {
                        "block": item["block"],
                        "block_key": item["block_key"],
                        "version": item["version"],
                        "source": item["source"],
                        "target": target_location,
                        "text": item["text"],
                        "state": "reserved",
                        "applicable": None,
                        "reason": None,
                        "confirmed_at": None,
                    }
                )
            trt["safe_next"] = start_offset + len(live_items)

            stale_in_source = [
                self._public_slot(slot)
                for slot in self.slots.values()
                if slot.get("zone") == source
                and slot.get("generation") == source_report["generation"]
                and slot.get("role") in {"stale_version", "orphan_stored", "unapplied_write"}
            ]
            migration = {
                "id": cid,
                "source": source,
                "target": target_zone,
                "state": "awaiting_confirmation" if items else "empty",
                "requested_at": at,
                "items": items,
                "skipped_stale_versions": stale_in_source,
                "committed_items": 0,
            }
            self.migrations[cid] = migration
            # 默认在线搬迁：不把“正在 collect”误当成禁止新写。
            # 运维若明确要排水，可传 drain_writes=True 停止该源区分配。
            if drain_writes:
                self.runtime[source]["draining"] = True
            self._event(
                "collect_started",
                at,
                {
                    "id": cid,
                    "source": source,
                    "target": target_zone,
                    "items": len(items),
                    "reserved_from_offset": start_offset,
                },
            )
            self.save()
            return self._public_migration(migration)

    def collect(
        self,
        source: str,
        target: str | None = None,
        collect_id: str | None = None,
        *,
        at: int | None = None,
    ) -> dict[str, Any]:
        """同步搬迁入口：在本地合成设备上实际写、读回并提交可读位置。"""
        cid = collect_id or f"collect-{uuid.uuid4().hex[:12]}"
        with self.lock:
            plan = self.start_collect(
                collect_id=cid, source=source, target=target, at=at
            )
            migration = self.migrations[cid]
            for item in migration["items"]:
                loc = item["target"]
                data = item["text"].encode("utf-8")
                request_ref = f"move:{cid}:{item['block_key']}:{item['version']}"
                self.device.write(
                    loc["zone"],
                    data,
                    request_ref,
                    disposition="stored",
                    offset=loc["offset"],
                    generation=loc["generation"],
                )
                moved_record = {
                    "id": cid,
                    "block": item["block"],
                    "version": item["version"],
                    "zone": loc["zone"],
                    "generation": loc["generation"],
                    "offset": loc["offset"],
                    "text": item["text"],
                }
                self.handle_moved(moved_record, at=at)
            self.save()
            return self._public_migration(self.migrations[cid])

    def _choose_target_zone(self, preferred: str | None, needed: int) -> str | None:
        if preferred is not None:
            if not self.device.has_zone(preferred):
                raise KeyError(f"collect 引用未知目的区: {preferred}")
            z = self.device._zone(preferred)
            rt = self.runtime[preferred]
            if z["bad"] or rt.get("reset") or z.get("reset_in_progress"):
                return None
            free = z["capacity"] - max(z["next"], rt["safe_next"])
            return preferred if free >= needed else None

        # 自动选择时优先运维 reserve 迁移区；普通区也可由运维显式指定。
        choices: list[tuple[int, str]] = []
        for name, z in self.device.zones.items():
            rt = self.runtime[name]
            if z["bad"] or rt.get("reset") or z.get("reset_in_progress"):
                continue
            free = z["capacity"] - max(z["next"], rt["safe_next"])
            if free >= needed:
                choices.append((0 if z["reserve"] else 1, name))
        if not choices:
            return None
        choices.sort()
        return choices[0][1]

    def handle_moved(
        self, record: dict[str, Any], at: int | None = None
    ) -> dict[str, Any]:
        row = dict(record)
        cid = str(row.get("id") or row.get("collect_id"))
        if cid not in self.migrations:
            raise KeyError(f"moved 引用未知 collect: {cid}")
        block = row.get("block")
        version = int(row["version"])
        target = {
            "zone": str(row["zone"]),
            "generation": int(row["generation"]),
            "offset": int(row["offset"]),
        }
        text = row.get("text")

        with self.lock:
            migration = self.migrations[cid]
            item = None
            for candidate in migration["items"]:
                if (
                    _block_key(candidate["block"]) == _block_key(block)
                    and int(candidate["version"]) == version
                ):
                    item = candidate
                    break
            if item is None:
                raise KeyError(f"collect {cid} 没有 block={block} version={version} 的搬迁项")

            expected_target = item["target"]
            if target != expected_target:
                raise MigrationSpaceError(
                    "moved 实际位置与原子预留位置不一致，拒绝提交可读位置",
                    {"expected": expected_target, "actual": target},
                )

            tz = self.device._zone(target["zone"])
            if target["generation"] != tz["generation"]:
                raise GenerationObsoleteError("目的区代次已变化，搬迁证明失效")

            if text != item["text"]:
                raise MediaError("搬迁回执字节与源块已验证内容不一致")
            data = text.encode("utf-8")
            # 确认目的介质确实兑现空间并能读回实际字节。
            self.device.adopt_external_write(
                target["zone"],
                target["generation"],
                target["offset"],
                data,
                request_id=f"move:{cid}",
            )
            actual = self.device.read(
                target["zone"], target["offset"], target["generation"]
            )
            if actual != data:
                raise MediaError("目的区读回字节不一致")

            target_key = _location_key(target)
            target_slot = self.slots.get(target_key, {"key": target_key})
            target_slot.update(
                {
                    "state": "stored",
                    "readable": True,
                    "role": "moved_pending_apply",
                    "move_id": cid,
                    "block": block,
                    "block_key": _block_key(block),
                    "block_version": version,
                    "zone": target["zone"],
                    "generation": target["generation"],
                    "offset": target["offset"],
                    "text": text,
                    "confirmed_at": at,
                }
            )
            self.slots[target_key] = target_slot

            bkey = _block_key(block)
            current = self.blocks.get(bkey)
            version_applies = (
                current is not None
                and int(current["version"]) == version
                and current.get("location") == item["source"]
            )
            if not version_applies:
                item["state"] = "confirmed_but_version_stale"
                item["applicable"] = False
                item["reason"] = "version_or_location_no_longer_applicable"
                target_slot["role"] = "stale_version"
            else:
                source_key = _location_key(item["source"])
                source_slot = self.slots.get(source_key)
                if source_slot is not None:
                    source_slot["role"] = "moved_source_kept_for_readers"
                current["location"] = dict(target)
                current["updated_at"] = at
                item["state"] = "committed"
                item["applicable"] = True
                item["reason"] = "readable_location_updated"
                target_slot["role"] = "live"

            item["confirmed_at"] = at
            item["actual_target"] = dict(target)
            migration["committed_items"] = sum(
                1 for i in migration["items"] if i["state"] == "committed"
            )
            if all(
                i["state"]
                in {"committed", "confirmed_but_version_stale", "proof_failed"}
                for i in migration["items"]
            ):
                migration["state"] = "completed_with_stale" if any(
                    i["state"] == "confirmed_but_version_stale" for i in migration["items"]
                ) else "completed"
            self._event(
                "moved_confirmed",
                at,
                {
                    "id": cid,
                    "block": block,
                    "version": version,
                    "target": target,
                    "applicable": item["applicable"],
                },
            )
            self.save()
            return {
                "handled": True,
                "applicable": item["applicable"],
                "migration": self._public_migration(migration),
            }

    # ------------------------------------------------------------------
    # 复位
    # ------------------------------------------------------------------
    def reset_zone(
        self,
        zone: str,
        *,
        at: int | None = None,
        force: bool = False,
    ) -> dict[str, Any]:
        return self.request_reset({"zone": zone}, at=at, force=force)

    def request_reset(
        self,
        record: dict[str, Any] | None = None,
        *,
        zone: str | None = None,
        at: int | None = None,
        force: bool = False,
    ) -> dict[str, Any]:
        row = dict(record or {})
        name = str(zone or row.get("zone"))
        with self.lock:
            if not self.device.has_zone(name):
                raise KeyError(f"reset 引用未知写区: {name}")
            rt = self.runtime[name]
            if rt.get("reset") and rt["reset"].get("state") == "awaiting_ack":
                report = {
                    "issued": False,
                    "already_pending": True,
                    "zone": name,
                    "reset": rt["reset"],
                    "blockers": self._reset_blockers(name),
                }
                self._event("reset_request_duplicate", at, report)
                return report

            blockers = self._reset_blockers(name)
            decision = {
                "at": at,
                "issued": force or not blockers,
                "forced": force and bool(blockers),
                "blockers": blockers,
            }
            rt["last_reset"] = decision
            rt["reset_intent"] = {
                "requested_at": at,
                "state": "blocked_waiting_for_quiesce" if blockers and not force else "issuing",
                "last_blockers": blockers,
            }
            if blockers and not force:
                self._event("reset_blocked", at, {"zone": name, "blockers": blockers})
                self.save()
                return {
                    "issued": False,
                    "zone": name,
                    "reset_intent": rt["reset_intent"],
                    "blockers": blockers,
                    "inspect": self.inspect(zone=name, at=at),
                }

            current_generation = self.device.report(name)["generation"]
            rt["reset"] = {
                "state": "awaiting_ack",
                "requested_generation": current_generation,
                "requested_at": at,
            }
            rt["reset_intent"] = {
                "requested_at": at,
                "state": "issued_waiting_ack",
                "reset": dict(rt["reset"]),
            }
            self.device.begin_reset(name)
            self._event(
                "reset_issued",
                at,
                {"zone": name, "requested_generation": current_generation},
            )
            self.save()
            return {
                "issued": True,
                "zone": name,
                "requested_generation": current_generation,
                "reset": rt["reset"],
            }

    def _reset_blockers(self, zone: str) -> list[dict[str, Any]]:
        z = self.device.report(zone)
        generation = z["generation"]
        blockers: list[dict[str, Any]] = []

        for bstate in self.blocks.values():
            loc = bstate.get("location") or {}
            if loc.get("zone") != zone:
                continue
            readable = True
            error = None
            try:
                self.device.read(loc["zone"], loc["offset"], loc["generation"])
            except MediaError as exc:
                readable = False
                error = str(exc)
            blockers.append(
                {
                    "code": "live_block",
                    "block": bstate.get("block"),
                    "version": bstate["version"],
                    "location": loc,
                    "physical_readable": readable,
                    "error": error,
                    "message_zh": "仍有当前逻辑版本指向该原区",
                }
            )
            if not readable:
                blockers.append(
                    {
                        "code": "unreadable_live_block",
                        "block": bstate.get("block"),
                        "location": loc,
                        "error": error,
                        "message_zh": "活块当前不可读，搬迁无法确认字节",
                    }
                )

        for req in self.requests.values():
            if req.get("status") not in UNRESOLVED_WRITE_STATES:
                continue
            loc = req.get("location") or {}
            if loc.get("zone") != zone:
                continue
            blockers.append(
                {
                    "code": "pending_write",
                    "request": req["id"],
                    "status": req["status"],
                    "location": loc,
                    "message_zh": "写结果未决，预留位置不能覆盖，复位会丢失解释",
                }
            )

        for reader_id, reader in self.readers.items():
            loc = reader.get("location") or {}
            if loc.get("zone") != zone:
                continue
            blockers.append(
                {
                    "code": "active_reader",
                    "reader": reader_id,
                    "block": reader.get("block"),
                    "location": loc,
                    "message_zh": "reader 仍钉住原物理位置，必须留有效字节",
                }
            )

        for mig in self.migrations.values():
            if mig.get("source") == zone:
                pending_items = [
                    item
                    for item in mig.get("items", [])
                    if item.get("state") == "reserved"
                ]
                if pending_items:
                    blockers.append(
                        {
                            "code": "pending_migration",
                            "collect": mig["id"],
                            "source": zone,
                            "pending_items": len(pending_items),
                            "message_zh": "搬迁尚未由 moved 证明确认",
                        }
                    )
            if mig.get("target") == zone:
                reserved_targets = [
                    item
                    for item in mig.get("items", [])
                    if item.get("state") == "reserved"
                ]
                if reserved_targets:
                    blockers.append(
                        {
                            "code": "reserved_migration_target",
                            "collect": mig["id"],
                            "target": zone,
                            "pending_items": len(reserved_targets),
                            "message_zh": "目的区已承诺迁移空间，复位会破坏预留",
                        }
                    )

        if self.runtime[zone].get("reset"):
            blockers.append(
                {
                    "code": "reset_already_issued_waiting_ack",
                    "zone": zone,
                    "reset": self.runtime[zone]["reset"],
                    "message_zh": "复位已下发，但尚未等到新代次和清零指针",
                }
            )
        return blockers

    def handle_reset_ack(
        self, record: dict[str, Any], at: int | None = None
    ) -> dict[str, Any]:
        row = dict(record)
        name = str(row["zone"])
        generation = int(row["generation"])
        next_pointer = int(row.get("next", 0))
        with self.lock:
            if not self.device.has_zone(name):
                raise KeyError(f"reset_ack 引用未知写区: {name}")
            current = self.device.report(name)
            current_gen = current["generation"]
            if generation <= current_gen:
                audit = {
                    "at": at,
                    "zone": name,
                    "generation": generation,
                    "next": next_pointer,
                    "reason": "old_or_duplicate_reset_ack_ignored",
                    "current_generation": current_gen,
                }
                self.ignored_receipts.append(audit)
                self._event("stale_reset_ack_ignored", at, audit)
                self.save()
                return {"completed": False, "reason": "old_generation", "audit": audit}

            if not self.runtime[name].get("reset"):
                # 正常路径应先 request_reset；但对空区的外部 reset_ack 报告保持幂等接纳。
                safety_blockers = self._reset_blockers(name)
                if safety_blockers:
                    result = {
                        "completed": False,
                        "reason": "reset_not_issued_and_zone_not_quiescent",
                        "zone": name,
                        "current_generation": current_gen,
                        "blockers": safety_blockers,
                    }
                    self._event("unexpected_reset_ack_ignored", at, result)
                    self.save()
                    return result

            if next_pointer != 0:
                self.runtime[name]["reset"] = {
                    "state": "awaiting_zero_pointer",
                    "requested_generation": current_gen,
                    "reported_generation": generation,
                    "reported_next": next_pointer,
                    "at": at,
                }
                self._event("reset_ack_without_zero_pointer", at, row)
                self.save()
                return {
                    "completed": False,
                    "reason": "new_generation_reported_but_pointer_not_zero",
                    "reset": self.runtime[name]["reset"],
                }

            return self._complete_reset(
                name, generation, next_pointer, at, source="reset_ack"
            )

    def _complete_reset(
        self,
        zone: str,
        generation: int,
        next_pointer: int,
        at: int | None,
        *,
        source: str,
    ) -> dict[str, Any]:
        old_generation = self.device.report(zone)["generation"]
        archived_slots = [
            deepcopy(slot)
            for key, slot in list(self.slots.items())
            if slot.get("zone") == zone
        ]
        self.device.complete_reset(zone, generation, next_pointer)
        for key in [k for k, slot in self.slots.items() if slot.get("zone") == zone]:
            self.slots.pop(key, None)
        rt = self.runtime[zone]
        rt["safe_next"] = 0
        rt["reset"] = None
        rt["reset_intent"] = None
        rt["draining"] = False
        rt["last_reset"] = {
            "state": "completed",
            "source": source,
            "from_generation": old_generation,
            "generation": generation,
            "next": 0,
            "completed_at": at,
            "cleared_slots": len(archived_slots),
            "archived_slots": archived_slots[-20:],
        }
        result = {
            "completed": True,
            "zone": zone,
            "old_generation": old_generation,
            "generation": generation,
            "next": 0,
        }
        self._event("reset_completed", at, result)
        self.save()
        return result

    # ------------------------------------------------------------------
    # 运维检查
    # ------------------------------------------------------------------
    def inspect(
        self,
        *,
        zone: str | None = None,
        block: Any | None = None,
        at: int | None = None,
    ) -> dict[str, Any]:
        with self.lock:
            if block is not None:
                return self._block_report(block)
            if zone is not None:
                return self._zone_report(str(zone))
            return self._cluster_report()

    def why_not_free(self, zone: str) -> dict[str, Any]:
        report = self._zone_report(zone)
        return {
            "zone": zone,
            "free_yet": report["append_free_blocks"] == report["capacity"],
            "append_free_blocks": report["append_free_blocks"],
            "safe_write_pointer": report["safe_write_pointer"],
            "generation": report["generation"],
            "blockers": report["blockers"],
            "why_not_free_zh": report["why_not_free_zh"],
            "reclaim_hint_zh": report["reclaim_hint_zh"],
        }

    # 常见运维命名别名。
    def trigger_recovery(
        self,
        source: str,
        target: str | None = None,
        *,
        collect_id: str | None = None,
        at: int | None = None,
    ) -> dict[str, Any]:
        return self.collect(source, target, collect_id=collect_id, at=at)

    def why_space_not_freed(self, zone: str) -> dict[str, Any]:
        return self.why_not_free(zone)

    def space_report(self) -> dict[str, Any]:
        return self.inspect()

    def _block_report(self, block: Any) -> dict[str, Any]:
        bkey = _block_key(block)
        bstate = self.blocks.get(bkey)
        if bstate is None:
            return {
                "block": block,
                "readable": False,
                "exists": False,
                "reason_zh": "还没有设备证明成功且版本适用的逻辑版本",
            }
        loc = bstate["location"]
        readable = True
        text = bstate.get("text")
        error = None
        try:
            data = self.device.read(loc["zone"], loc["offset"], loc["generation"])
            text = data.decode("utf-8")
        except MediaError as exc:
            readable = False
            error = str(exc)
        readers = [
            self._public_reader(r)
            for r in self.readers.values()
            if r.get("block_key") == bkey
        ]
        related_requests = [
            self._public_request(req)
            for req in self.requests.values()
            if req.get("block_key") == bkey
        ]
        return {
            "exists": True,
            "block": bstate.get("block", block),
            "version": bstate["version"],
            "readable": readable,
            "read_error": error,
            "text": text if readable else None,
            "location": loc,
            "active_readers": readers,
            "requests": related_requests,
        }

    def _zone_report(self, name: str) -> dict[str, Any]:
        if not self.device.has_zone(name):
            raise KeyError(f"inspect 引用未知写区: {name}")
        z = self.device.report(name)
        rt = self.runtime[name]
        safe_next = max(int(rt["safe_next"]), z["next"])
        rt["safe_next"] = safe_next
        capacity = z["capacity"]

        current_slots = [
            self._public_slot(slot)
            for slot in self.slots.values()
            if slot.get("zone") == name and slot.get("generation") == z["generation"]
        ]
        live_blocks = []
        for bstate in self.blocks.values():
            loc = bstate.get("location") or {}
            if loc.get("zone") == name:
                live_blocks.append(
                    {
                        "block": bstate.get("block"),
                        "version": bstate["version"],
                        "location": loc,
                    }
                )

        pending_writes = [
            self._public_request(req)
            for req in self.requests.values()
            if (req.get("location") or {}).get("zone") == name
            and req.get("status") in UNRESOLVED_WRITE_STATES
        ]
        active_readers = [
            self._public_reader(reader)
            for reader in self.readers.values()
            if (reader.get("location") or {}).get("zone") == name
        ]
        migrations = [
            self._public_migration(mig)
            for mig in self.migrations.values()
            if mig.get("source") == name or mig.get("target") == name
        ]
        blockers = self._reset_blockers(name)
        stored_slots = [s for s in current_slots if s.get("state") == "stored"]
        stale_slots = [
            s
            for s in stored_slots
            if s.get("role") != "live"
        ]
        migration_reserved = [s for s in current_slots if s.get("state") == "reserved"]
        uncertain_slots = [s for s in current_slots if s.get("state") == "uncertain"]
        append_free = max(0, capacity - safe_next)
        normal_writable = (
            not z["reserve"]
            and not z["bad"]
            and not z["reset_in_progress"]
            and not rt.get("reset")
            and not rt.get("draining")
            and append_free > 0
        )

        why: list[str] = []
        if rt.get("reset"):
            why.append("复位已下发，但介质尚未报告更高代次和 next=0；这段时间不能写入，也不能认为空间已腾出。")
        if live_blocks:
            why.append(f"仍有 {len(live_blocks)} 个活逻辑版本指向本区，必须先 collect 并由 moved 证明搬迁。")
        if pending_writes:
            why.append(f"有 {len(pending_writes)} 个未决写；未知位置仍被预留，不能按最后成功请求覆盖。")
        if active_readers:
            why.append(f"有 {len(active_readers)} 个 reader 仍钉住旧位置，原字节必须保留到 end_read。")
        if blockers and not why:
            why.append("复位仍被其他一致性承诺阻塞，详见 blockers。")
        if not why and safe_next > 0 and not rt.get("reset"):
            why.append("没有活块、未决写或活动 reader，可以下发 reset；reset_ack 新代次且 next=0 后空间才真正腾出。")
        if safe_next == 0 and not rt.get("reset"):
            why.append("写指针/安全高水位均为 0，本区当前有完整顺序写空间。")
        if z["bad"]:
            why.append("该区是已知坏区：禁止安排新写，只有通过实际读校验的旧块可继续服务或搬迁。")

        hint: list[str] = []
        if live_blocks:
            reserve_targets = [
                other_name
                for other_name, zz in self.device.zones.items()
                if other_name != name
                and zz.get("reserve")
                and not zz.get("bad")
                and zz["capacity"] - max(
                    zz["next"], self.runtime[other_name]["safe_next"]
                ) >= len(live_blocks)
            ]
            if reserve_targets:
                target = reserve_targets[0]
                hint.append(f"触发 collect(from={name}, target={target})，等待 moved 读回确认。")
            else:
                hint.append(
                    f"触发 collect(from={name}, target=<有足够空间的其他区>)；"
                    "若没有目的区，请接入新的分区布局。"
                )
        if pending_writes:
            ids = ", ".join(p["id"] for p in pending_writes)
            hint.append(f"用同一请求号重送/查询 {ids} 的原状态，不要新分配物理位置。")
        if active_readers:
            ids = ", ".join(r["reader"] for r in active_readers)
            hint.append(f"等待或释放 reader：{ids}。")
        if not blockers and safe_next > 0:
            hint.append(f"调用 reset({name})，随后处理 reset_ack(generation>{z['generation']}, next=0)。")

        return {
            "zone": name,
            "role": "migration_reserve" if z["reserve"] else "normal",
            "bad": z["bad"],
            "draining": rt.get("draining", False),
            "generation": z["generation"],
            "capacity": capacity,
            "capacity_blocks": capacity,
            "device_write_pointer": z["next"],
            "safe_write_pointer": safe_next,
            "append_free_blocks": append_free,
            "true_used_blocks_before_reset": safe_next,
            "confirmed_stored_blocks": len(stored_slots),
            "live_block_refs": len(live_blocks),
            "stale_or_orphan_blocks": len(stale_slots),
            "migration_reserved_blocks": len(migration_reserved),
            "uncertain_blocks": len(uncertain_slots),
            "pending_write_count": len(pending_writes),
            "active_reader_count": len(active_readers),
            "normal_writable_now": normal_writable,
            "reset": rt.get("reset"),
            "reset_intent": rt.get("reset_intent"),
            "last_reset": rt.get("last_reset"),
            "live_blocks": live_blocks,
            "pending_writes": pending_writes,
            "active_readers": active_readers,
            "stale_slots": stale_slots,
            "slots": current_slots,
            "migrations": migrations,
            "blockers": blockers,
            "old_generation_receipts": [
                x for x in self.ignored_receipts if x.get("zone") == name
            ][-10:],
            "why_not_free_zh": " ".join(why),
            "reclaim_hint_zh": " ".join(hint),
        }

    def _cluster_report(self) -> dict[str, Any]:
        zone_reports = [self._zone_report(name) for name in sorted(self.device.zones)]
        total_capacity = sum(r["capacity"] for r in zone_reports)
        safe_used = sum(r["safe_write_pointer"] for r in zone_reports)
        normal_free = sum(
            r["append_free_blocks"]
            for r in zone_reports
            if r["role"] == "normal" and r["normal_writable_now"]
        )
        reserve_free = sum(
            r["append_free_blocks"] for r in zone_reports if r["role"] == "migration_reserve"
        )
        pending_writes = [
            self._public_request(req)
            for req in self.requests.values()
            if req.get("status") in UNRESOLVED_WRITE_STATES
        ]
        return {
            "ok": True,
            "restart_count": self.restart_count,
            "space": {
                "total_capacity_blocks": total_capacity,
                "safe_used_blocks": safe_used,
                "total_append_free_blocks": total_capacity - safe_used,
                "normal_writable_free_blocks": normal_free,
                "ops_reserved_migration_free_blocks": reserve_free,
                "note_zh": "安全高水位包含未决写和回收预留；只有 reset_ack 新代次 next=0 后旧区空间才真正归还。",
            },
            "pending_write_count": len(pending_writes),
            "active_reader_count": len(self.readers),
            "active_migration_count": sum(
                1 for m in self.migrations.values() if m.get("state", "").startswith(("awaiting", "completed_with"))
            ),
            "zones": zone_reports,
            "blocks": [self._block_report(key.split(":", 1)[1]) for key in self.blocks],
            "readers": [self._public_reader(r) for r in self.readers.values()],
            "pending_writes": pending_writes,
            "migrations": [self._public_migration(m) for m in self.migrations.values()],
        }

    # ------------------------------------------------------------------
    # 公开记录裁剪
    # ------------------------------------------------------------------
    def _public_request(self, req: dict[str, Any]) -> dict[str, Any]:
        return {
            "id": req["id"],
            "block": req.get("block"),
            "expected": req.get("expected"),
            "status": req.get("status"),
            "location": req.get("location"),
            "stored_location": req.get("stored_location"),
            "applied": req.get("applied"),
            "apply_reason": req.get("apply_reason"),
            "applied_version": req.get("applied_version"),
            "retry_count": req.get("retry_count", 0),
            "late_after_reset": req.get("late_after_reset", False),
            "last_client_error": req.get("last_client_error"),
        }

    def _public_reader(self, reader: dict[str, Any]) -> dict[str, Any]:
        return {
            "reader": reader["reader"],
            "block": reader.get("block"),
            "version": reader.get("version"),
            "location": reader.get("location"),
            "opened_at": reader.get("opened_at"),
        }

    def _public_slot(self, slot: dict[str, Any]) -> dict[str, Any]:
        keys = [
            "key",
            "state",
            "role",
            "request_id",
            "move_id",
            "block",
            "block_version",
            "expected_version",
            "zone",
            "generation",
            "offset",
            "text",
            "readable",
            "probe_readable",
            "read_error",
        ]
        return {k: slot[k] for k in keys if k in slot}

    def _public_migration(self, migration: dict[str, Any]) -> dict[str, Any]:
        return {
            "id": migration["id"],
            "source": migration["source"],
            "target": migration["target"],
            "state": migration["state"],
            "requested_at": migration.get("requested_at"),
            "committed_items": migration.get("committed_items", 0),
            "item_count": len(migration.get("items", [])),
            "items": deepcopy(migration.get("items", [])),
            "skipped_stale_version_count": len(migration.get("skipped_stale_versions", [])),
            "skipped_stale_versions": deepcopy(migration.get("skipped_stale_versions", [])),
        }
