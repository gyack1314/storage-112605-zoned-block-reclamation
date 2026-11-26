"""把 examples 中的参与方消息重放到 BlockLayer。"""

from __future__ import annotations

import json
import sys
from pathlib import Path
from typing import Any

_ROOT = Path(__file__).resolve().parent.parent
if str(_ROOT) not in sys.path:
    sys.path.insert(0, str(_ROOT))

from scenario_reader import iter_messages  # noqa: E402

from .layer import BlockLayer, BlockLayerError


DEFAULT_MESSAGE_TYPES = Path(__file__).resolve().parent.parent / "examples" / "message_types.json"


class ReplayEngine:
    def __init__(
        self,
        layout: dict[str, Any] | list[dict[str, Any]] | None = None,
        *,
        state_path: str | Path | None = None,
    ) -> None:
        self.layer = BlockLayer(layout=layout, state_path=state_path)
        self.inspections: list[dict[str, Any]] = []
        self.responses: list[dict[str, Any]] = []

    def handle(self, kind: str, record: dict[str, Any], at: int | None = None) -> dict[str, Any]:
        # 域内阻塞是演练结果的一部分；记录 response，而不是让整个文件中断。
        try:
            result = self._dispatch(kind, record, at)
        except (BlockLayerError, KeyError, ValueError, RuntimeError) as exc:
            result = {
                "ok": False,
                "kind": kind,
                "error_type": type(exc).__name__,
                "error": str(exc),
                "report": getattr(exc, "report", None),
            }
        response = {"at": at, "kind": kind, "record": record, "result": result}
        self.responses.append(response)
        if kind == "inspect":
            report = result if isinstance(result, dict) else {"result": result}
            self.inspections.append(report)
        return response

    def _dispatch(self, kind: str, record: dict[str, Any], at: int | None) -> Any:
        if kind == "zone":
            return self.layer.upsert_zone(record, at=at)
        if kind == "write":
            return self.layer.accept_write(record, at=at)
        if kind == "media":
            return self.layer.handle_media(record, at=at)
        if kind == "read":
            return self.layer.open_reader(record["block"], str(record["reader"]), at=at)
        if kind == "end_read":
            return self.layer.end_read(str(record["reader"]), at=at)
        if kind == "collect":
            return self.layer.start_collect(record, at=at)
        if kind == "moved":
            return self.layer.handle_moved(record, at=at)
        if kind == "reset":
            return self.layer.request_reset(record, at=at)
        if kind == "reset_ack":
            return self.layer.handle_reset_ack(record, at=at)
        if kind == "restart":
            return self.layer.restart(at=at)
        if kind == "inspect":
            return self.layer.inspect(
                zone=record.get("zone"), block=record.get("block"), at=at
            )
        raise ValueError(f"未支持的消息类型: {kind}")

    def run_file(self, path: str | Path, *, known_types: set[str] | None = None) -> list[dict[str, Any]]:
        path = Path(path)
        if known_types is None:
            known_types = set(json.loads(DEFAULT_MESSAGE_TYPES.read_text(encoding="utf-8")))
        for message in iter_messages(path, known_types):
            self.handle(message["kind"], message["record"], message["at"])
        return self.inspections


def replay_file(path: str | Path) -> ReplayEngine:
    engine = ReplayEngine()
    engine.run_file(path)
    return engine
