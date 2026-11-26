"""本地合成顺序写介质。

这里不依赖任何第三方库，用内存字典加 base64 字节模拟带代次的写区。
状态可序列化，因此 BlockLayer 可以在“重启”后继续解释未决写和复位。
"""

from __future__ import annotations

import base64
from copy import deepcopy
from typing import Any, Iterable


class MediaError(RuntimeError):
    """介质返回的确定性错误。"""


class BadZoneError(MediaError):
    """写区已被标记为坏区。"""


class UnreadableBlockError(MediaError):
    """旧物理位置当前不可验证/不可读。"""


class PointerMismatchError(MediaError):
    """下发位置与顺序写指针不一致。"""


class GenerationObsoleteError(MediaError):
    """访问使用了已经复位的旧代次。"""


class UncertainWriteError(MediaError):
    """同步调用看到失败/超时，但介质真实结果仍可能是已写入。"""

    def __init__(self, message: str, receipt: dict[str, Any]):
        super().__init__(message)
        self.receipt = receipt


def b64encode(data: bytes) -> str:
    return base64.b64encode(data).decode("ascii")


def b64decode(data: str) -> bytes:
    return base64.b64decode(data.encode("ascii"), validate=True)


class SyntheticDevice:
    """按 zone/generation/offset 保存短字节的合成设备。"""

    def __init__(
        self,
        zones: Iterable[dict[str, Any]] | None = None,
        *,
        block_size: int = 256,
    ) -> None:
        self.block_size = block_size
        self.zones: dict[str, dict[str, Any]] = {}
        self.requests: dict[str, dict[str, Any]] = {}
        for zone in zones or []:
            self.add_zone(**self._zone_kwargs(zone))

    @staticmethod
    def _zone_kwargs(row: dict[str, Any]) -> dict[str, Any]:
        name = row.get("name", row.get("zone"))
        if not name:
            raise ValueError("分区布局缺少 name/zone")
        return {
            "name": str(name),
            "capacity": int(row["capacity"]),
            "generation": int(row.get("generation", 1)),
            "next_pointer": int(row.get("next", row.get("next_pointer", 0))),
            "reserve": bool(row.get("reserve", False)),
            "bad": bool(row.get("bad", False)),
        }

    def add_zone(
        self,
        name: str,
        capacity: int,
        generation: int = 1,
        next_pointer: int = 0,
        reserve: bool = False,
        bad: bool = False,
    ) -> dict[str, Any]:
        if capacity <= 0:
            raise ValueError("capacity 必须为正数")
        if not 0 <= next_pointer <= capacity:
            raise ValueError("next 必须位于 [0, capacity]")
        self.zones[name] = {
            "name": name,
            "capacity": int(capacity),
            "generation": int(generation),
            "next": int(next_pointer),
            "reserve": bool(reserve),
            "bad": bool(bad),
            "reset_in_progress": False,
            "slots": {},
        }
        return self.report(name)

    def has_zone(self, zone: str) -> bool:
        return zone in self.zones

    def _zone(self, zone: str) -> dict[str, Any]:
        try:
            return self.zones[zone]
        except KeyError as exc:
            raise KeyError(f"未知写区: {zone}") from exc

    def report(self, zone: str) -> dict[str, Any]:
        z = self._zone(zone)
        return {
            "zone": z["name"],
            "capacity": z["capacity"],
            "generation": z["generation"],
            "next": z["next"],
            "reserve": z["reserve"],
            "bad": z["bad"],
            "reset_in_progress": z["reset_in_progress"],
        }

    def reports(self) -> list[dict[str, Any]]:
        return [self.report(name) for name in sorted(self.zones)]

    def mark_bad(self, zone: str, bad: bool = True) -> None:
        self._zone(zone)["bad"] = bad

    def mark_reserve(self, zone: str, reserve: bool = True) -> None:
        self._zone(zone)["reserve"] = reserve

    def corrupt(self, zone: str, offset: int, generation: int | None = None) -> None:
        """把一个旧物理槽标记为介质不可读，用于演练真实可读性。"""
        z = self._zone(zone)
        gen = z["generation"] if generation is None else generation
        slot = z["slots"].get(f"{gen}:{offset}")
        if slot is None:
            raise KeyError(f"没有可破坏的字节: {zone} gen={gen} off={offset}")
        slot["readable"] = False

    def write(
        self,
        zone: str,
        data: bytes,
        request_id: str,
        *,
        disposition: str = "stored",
        actual_stored: bool | None = None,
        offset: int | None = None,
        generation: int | None = None,
    ) -> dict[str, Any]:
        """顺序写一个块。

        disposition:
        - stored: 立即得到 stored 回执；
        - unknown: 回执未知；默认介质其实已写，之后 query 可补确证；
        - fail_stored: 调用端看到写失败，但介质实际已写，供迟到回执演练；
        - never: 确定性未写入。
        """
        z = self._zone(zone)
        if z["bad"]:
            raise BadZoneError(f"写区 {zone} 是已知坏区")
        gen = z["generation"]
        if generation is not None and generation != gen:
            raise GenerationObsoleteError(
                f"请求代次 {generation} 已落后于当前代次 {gen}"
            )
        off = z["next"] if offset is None else offset
        if not 0 <= off < z["capacity"]:
            raise MediaError(f"偏移越界: {zone}[{off}]/{z['capacity']}")
        if off != z["next"]:
            raise PointerMismatchError(
                f"顺序写指针为 {z['next']}，不能写承诺位置 {off}"
            )
        if len(data) > self.block_size:
            raise MediaError(
                f"短字节演练块超过 block_size={self.block_size}: {len(data)}"
            )

        if disposition == "stored":
            persists = True
            immediate_state = "stored"
        elif disposition == "unknown":
            persists = True if actual_stored is None else actual_stored
            immediate_state = "unknown"
        elif disposition in {"fail_stored", "write_failed"}:
            persists = True
            immediate_state = "failed"
        elif disposition == "never":
            persists = False
            immediate_state = "never"
        else:
            raise ValueError(f"未知 disposition: {disposition}")

        if persists:
            z["slots"][f"{gen}:{off}"] = {
                "data_b64": b64encode(data),
                "request_id": request_id,
                "readable": True,
            }
            z["next"] = off + 1

        final_state = "stored" if persists else "never"
        self.requests[request_id] = {
            "id": request_id,
            "zone": zone,
            "generation": gen,
            "offset": off,
            "immediate_state": immediate_state,
            "query_state": final_state,
            "stored": persists,
            "text": data.decode("utf-8") if persists else None,
            "data_b64": b64encode(data) if persists else None,
        }
        receipt = {
            "id": request_id,
            "zone": zone,
            "generation": gen,
            "offset": off,
            "state": "unknown" if immediate_state in {"unknown", "failed"} else immediate_state,
            "text": data.decode("utf-8") if persists else None,
        }
        if immediate_state == "failed":
            raise UncertainWriteError(
                "采集端收到写失败，但介质结果未知", receipt
            )
        return receipt

    def set_query_state(self, request_id: str, state: str) -> dict[str, Any]:
        req = self.requests[request_id]
        if state not in {"stored", "unknown", "never"}:
            raise ValueError("query state 必须是 stored/unknown/never")
        req["query_state"] = state
        return self.query(request_id)

    def query(self, request_id: str) -> dict[str, Any]:
        req = self.requests.get(request_id)
        if req is None:
            raise KeyError(f"设备没有请求记录: {request_id}")
        state = req["query_state"]
        return {
            "id": request_id,
            "zone": req["zone"],
            "generation": req["generation"],
            "offset": req["offset"],
            "state": state,
            "text": req.get("text") if state == "stored" else None,
        }

    def adopt_receipt(self, receipt: dict[str, Any], data: bytes | None = None) -> None:
        """把外部/迟到回执中经证明的字节登记进合成介质。"""
        request_id = receipt["id"]
        zone = receipt["zone"]
        gen = int(receipt["generation"])
        off = int(receipt["offset"])
        state = receipt["state"]
        z = self._zone(zone)
        text = None
        data_b64 = None
        if data is not None:
            text = data.decode("utf-8")
            data_b64 = b64encode(data)
        elif receipt.get("text") is not None:
            text = str(receipt["text"])
            data_b64 = b64encode(text.encode("utf-8"))
        self.requests.setdefault(
            request_id,
            {
                "id": request_id,
                "zone": zone,
                "generation": gen,
                "offset": off,
                "immediate_state": state,
                "query_state": state,
                "stored": state == "stored",
                "data_b64": data_b64,
                "text": text,
            },
        )
        if state == "stored":
            proof_data = data
            if proof_data is None and receipt.get("text") is not None:
                proof_data = str(receipt["text"]).encode("utf-8")
            if proof_data is not None and gen == z["generation"]:
                self.adopt_external_write(zone, gen, off, proof_data, request_id)

    def adopt_external_write(
        self,
        zone: str,
        generation: int,
        offset: int,
        data: bytes,
        request_id: str | None = None,
    ) -> bool:
        z = self._zone(zone)
        if generation != z["generation"]:
            return False
        if not 0 <= offset < z["capacity"]:
            raise MediaError(f"偏移越界: {zone}[{offset}]/{z['capacity']}")
        key = f"{generation}:{offset}"
        existing = z["slots"].get(key)
        if existing is not None:
            old = b64decode(existing["data_b64"])
            if old != data:
                raise MediaError(
                    f"{zone} gen={generation} off={offset} 已有不同字节，禁止覆盖"
                )
            existing["readable"] = True
            return False
        z["slots"][key] = {
            "data_b64": b64encode(data),
            "request_id": request_id,
            "readable": True,
        }
        z["next"] = max(z["next"], offset + 1)
        return True

    def read(
        self, zone: str, offset: int, generation: int | None = None
    ) -> bytes:
        z = self._zone(zone)
        gen = z["generation"] if generation is None else generation
        if gen != z["generation"]:
            raise GenerationObsoleteError(
                f"{zone} 旧代次 {gen} 已复位，当前代次 {z['generation']}"
            )
        slot = z["slots"].get(f"{gen}:{offset}")
        if slot is None:
            raise UnreadableBlockError(
                f"{zone} gen={gen} off={offset} 没有可验证字节"
            )
        if not slot.get("readable", True):
            raise UnreadableBlockError(
                f"{zone} gen={gen} off={offset} 介质报告不可读"
            )
        return b64decode(slot["data_b64"])

    def note_pointer(self, zone: str, next_pointer: int) -> int:
        z = self._zone(zone)
        if not 0 <= next_pointer <= z["capacity"]:
            raise ValueError("next 越界")
        # 代次内写指针单调，迟到/乱序报告不能把它往回拨。
        z["next"] = max(z["next"], next_pointer)
        return z["next"]

    def begin_reset(self, zone: str) -> None:
        self._zone(zone)["reset_in_progress"] = True

    def complete_reset(
        self, zone: str, generation: int, next_pointer: int = 0
    ) -> dict[str, Any]:
        z = self._zone(zone)
        if next_pointer != 0:
            raise MediaError("新代次必须伴随清零指针")
        z["generation"] = int(generation)
        z["next"] = 0
        z["reset_in_progress"] = False
        z["slots"] = {}
        return self.report(zone)

    def to_dict(self) -> dict[str, Any]:
        return {
            "block_size": self.block_size,
            "zones": deepcopy(self.zones),
            "requests": deepcopy(self.requests),
        }

    @classmethod
    def from_dict(cls, row: dict[str, Any]) -> "SyntheticDevice":
        device = cls(block_size=row.get("block_size", 256))
        device.zones = deepcopy(row.get("zones", {}))
        device.requests = deepcopy(row.get("requests", {}))
        return device
