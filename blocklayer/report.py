"""把运维报告渲染成终端可读的中文文本。"""

from __future__ import annotations

import json
from typing import Any


def format_report(report: dict[str, Any]) -> str:
    if "zones" in report and "space" in report and "zone" not in report:
        return _format_cluster(report)
    if "zone" in report and "capacity" in report:
        return _format_zone(report)
    return json.dumps(report, ensure_ascii=False, indent=2)


def _location(loc: dict[str, Any] | None) -> str:
    if not loc:
        return "<none>"
    return f"{loc['zone']}/g{loc['generation']}/o{loc['offset']}"


def _format_zone(z: dict[str, Any]) -> str:
    lines = [
        f"写区 {z['zone']}（{z['role']}，代次 {z['generation']}，容量 {z['capacity_blocks']} 块）",
        f"  介质写指针 next={z['device_write_pointer']}；安全高水位={z['safe_write_pointer']}；"
        f"当前可顺序追加={z['append_free_blocks']} 块",
        f"  已证明存储={z['confirmed_stored_blocks']}；活块引用={z['live_block_refs']}；"
        f"失效/孤儿字节={z['stale_or_orphan_blocks']}；未决写={z['pending_write_count']}；"
        f"活动 reader={z['active_reader_count']}；迁移预留={z['migration_reserved_blocks']}",
        f"  当前可安排普通写：{'是' if z['normal_writable_now'] else '否'}；"
        f"坏区：{'是' if z['bad'] else '否'}；回收排水中：{'是' if z['draining'] else '否'}",
    ]
    if z.get("reset"):
        lines.append(f"  复位状态：{json.dumps(z['reset'], ensure_ascii=False)}")
    elif z.get("reset_intent"):
        lines.append(
            f"  复位请求仍在等待安全条件：{json.dumps(z['reset_intent'], ensure_ascii=False)}"
        )
    if z.get("blockers"):
        lines.append("  复位/腾出阻碍：")
        for b in z["blockers"]:
            where = _location(b.get("location"))
            extra = []
            for key in ("request", "reader", "block", "version", "collect", "status"):
                if key in b and b[key] is not None:
                    extra.append(f"{key}={b[key]}")
            lines.append(
                f"   - [{b['code']}] {b.get('message_zh', '')} "
                f"{' '.join(extra)} location={where}"
            )
    lines.append(f"  为什么还没腾出：{z['why_not_free_zh']}")
    lines.append(f"  建议：{z['reclaim_hint_zh']}")
    return "\n".join(lines)


def _format_cluster(report: dict[str, Any]) -> str:
    space = report["space"]
    lines = [
        "块设备层总览",
        f"  总容量={space['total_capacity_blocks']}；安全已用={space['safe_used_blocks']}；"
        f"总可追加={space['total_append_free_blocks']}",
        f"  普通写区真实可用={space['normal_writable_free_blocks']}；"
        f"运维预留迁移空间剩余={space['ops_reserved_migration_free_blocks']}",
        f"  未决写={report['pending_write_count']}；活动 reader={report['active_reader_count']}；"
        f"未完成回收={report['active_migration_count']}；重启次数={report['restart_count']}",
        "",
    ]
    for zone in report["zones"]:
        lines.append(_format_zone(zone))
        lines.append("")
    if report.get("blocks"):
        lines.append("逻辑块：")
        for b in report["blocks"]:
            if not b.get("exists"):
                continue
            lines.append(
                f"  - block={b.get('block')} version={b['version']} "
                f"readable={b['readable']} location={_location(b.get('location'))}"
            )
    return "\n".join(lines).rstrip()
