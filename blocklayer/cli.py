"""blocklayer 命令行：块读写、回收触发、复位和空间阻碍查询。"""

from __future__ import annotations

import argparse
import json
import sys
from contextlib import contextmanager
from pathlib import Path
from typing import Any

try:
    import fcntl
except ImportError:  # pragma: no cover - Windows 开发环境兜底
    fcntl = None

from .layer import BlockLayer, BlockLayerError
from .report import format_report
from .replay import ReplayEngine

DEFAULT_STATE = Path(".blocklayer") / "state.json"

DEFAULT_LAYOUT = {
    "block_size": 128,
    "zones": [
        {"zone": "data", "capacity": 4, "generation": 1, "next": 0},
        {"zone": "spare", "capacity": 4, "generation": 1, "next": 0, "reserve": True},
    ],
}


def maybe_int(value: str | None) -> Any:
    if value is None:
        return None
    try:
        return int(value)
    except ValueError:
        return value


def print_json(value: Any) -> None:
    print(json.dumps(value, ensure_ascii=False, indent=2, default=str))


def load_layout(path: str | None) -> dict[str, Any]:
    if not path:
        return DEFAULT_LAYOUT
    row = json.loads(Path(path).read_text(encoding="utf-8"))
    if isinstance(row, list):
        return {"zones": row}
    return row


def open_layer(args: argparse.Namespace) -> BlockLayer:
    state = Path(args.state_path)
    if not state.exists():
        raise FileNotFoundError(
            f"状态 {state} 不存在；先运行 python -m blocklayer init --layout <layout.json>"
        )
    return BlockLayer.open(state)


def save_and_print(layer: BlockLayer, result: Any, args: argparse.Namespace) -> int:
    layer.save()
    if getattr(args, "text", False):
        if isinstance(result, dict):
            print(format_report(result))
        else:
            print(result)
    else:
        print_json(result)
    return 0


def cmd_init(args: argparse.Namespace) -> int:
    path = Path(args.state_path)
    if path.exists() and not args.force:
        print(f"状态已存在：{path}（使用 --force 重建）", file=sys.stderr)
        return 2
    if args.force and path.exists():
        path.unlink()
    layout = load_layout(args.layout)
    layer = BlockLayer(layout=layout, state_path=path)
    layer.device.block_size = layout.get("block_size", layer.device.block_size) if isinstance(layout, dict) else layer.device.block_size
    layer.save()
    print_json({"initialized": True, "state": str(path), "layout": layout})
    return 0


def cmd_add_zone(args: argparse.Namespace) -> int:
    layer = open_layer(args)
    row = {
        "zone": args.name,
        "capacity": args.capacity,
        "generation": args.generation,
        "next": args.next,
        "reserve": args.reserve,
        "bad": args.bad,
    }
    result = layer.upsert_zone(row)
    return save_and_print(layer, result, args)


def cmd_write(args: argparse.Namespace) -> int:
    layer = open_layer(args)
    try:
        result = layer.write(
            maybe_int(args.block),
            args.text,
            expected=args.expected,
            request_id=args.id,
            simulate=args.simulate,
        )
    except BlockLayerError as exc:
        print_json({"ok": False, "error": str(exc), "report": exc.report})
        return 3
    return save_and_print(layer, result, args)


def cmd_query(args: argparse.Namespace) -> int:
    layer = open_layer(args)
    result = layer.query_write(args.id)
    return save_and_print(layer, result, args)


def cmd_retry(args: argparse.Namespace) -> int:
    layer = open_layer(args)
    try:
        result = layer.retry_write(args.id)
    except BlockLayerError as exc:
        print_json({"ok": False, "error": str(exc), "report": exc.report})
        return 3
    return save_and_print(layer, result, args)


def cmd_read(args: argparse.Namespace) -> int:
    layer = open_layer(args)
    try:
        result = layer.read(maybe_int(args.block), reader=args.reader)
    except BlockLayerError as exc:
        print_json({"ok": False, "error": str(exc), "report": exc.report})
        return 4
    except (KeyError, RuntimeError) as exc:
        print_json({"ok": False, "error": str(exc)})
        return 4
    return save_and_print(layer, result, args)


def cmd_end_read(args: argparse.Namespace) -> int:
    layer = open_layer(args)
    result = layer.end_read(args.reader)
    return save_and_print(layer, result, args)


def cmd_collect(args: argparse.Namespace) -> int:
    layer = open_layer(args)
    try:
        if args.plan_only:
            result = layer.start_collect(
                collect_id=args.id, source=args.source, target=args.target
            )
        else:
            result = layer.collect(args.source, args.target, collect_id=args.id)
    except BlockLayerError as exc:
        print_json({"ok": False, "error": str(exc), "report": exc.report})
        return 5
    return save_and_print(layer, result, args)


def cmd_moved(args: argparse.Namespace) -> int:
    layer = open_layer(args)
    record = {
        "id": args.id,
        "block": maybe_int(args.block),
        "version": args.version,
        "zone": args.zone,
        "generation": args.generation,
        "offset": args.offset,
        "text": args.text,
    }
    result = layer.handle_moved(record)
    return save_and_print(layer, result, args)


def cmd_media(args: argparse.Namespace) -> int:
    layer = open_layer(args)
    record = {
        "id": args.id,
        "zone": args.zone,
        "generation": args.generation,
        "offset": args.offset,
        "state": args.state,
        "text": args.text,
    }
    result = layer.handle_media(record)
    return save_and_print(layer, result, args)


def cmd_reset(args: argparse.Namespace) -> int:
    layer = open_layer(args)
    result = layer.reset_zone(args.zone, force=args.force)
    rc = 0 if result.get("issued") or result.get("already_pending") else 6
    save_and_print(layer, result, args)
    return rc


def cmd_reset_ack(args: argparse.Namespace) -> int:
    layer = open_layer(args)
    result = layer.handle_reset_ack(
        {"zone": args.zone, "generation": args.generation, "next": args.next}
    )
    return save_and_print(layer, result, args)


def cmd_inspect(args: argparse.Namespace) -> int:
    layer = open_layer(args)
    result = layer.inspect(zone=args.zone, block=maybe_int(args.block))
    if args.json or not sys.stdout.isatty():
        # 非 TTY 下也默认给 JSON，便于脚本采集；--text 可强制中文文本。
        if args.text:
            print(format_report(result))
        else:
            print_json(result)
    else:
        print(format_report(result))
    return 0


def cmd_why(args: argparse.Namespace) -> int:
    layer = open_layer(args)
    result = layer.why_not_free(args.zone)
    if args.json:
        print_json(result)
    else:
        print("\n".join([f"写区 {result['zone']}：", result["why_not_free_zh"], "阻碍："]))
        for b in result["blockers"]:
            print(f"- [{b['code']}] {b.get('message_zh', '')}")
    return 0


def cmd_mark_bad(args: argparse.Namespace) -> int:
    layer = open_layer(args)
    layer.device.mark_bad(args.zone, not args.clear)
    result = layer.inspect(zone=args.zone)
    return save_and_print(layer, result, args)


def cmd_corrupt(args: argparse.Namespace) -> int:
    layer = open_layer(args)
    layer.device.corrupt(args.zone, args.offset, args.generation)
    layer.save()
    print_json({"corrupted": True, "zone": args.zone, "offset": args.offset})
    return 0


def cmd_replay(args: argparse.Namespace) -> int:
    state_path = args.state_path if args.persist else None
    engine = ReplayEngine(state_path=state_path)
    inspections = engine.run_file(args.scenario)
    if args.json:
        print_json(inspections)
    else:
        if not inspections:
            print("场景中没有 inspect 消息；以下为最后总览：")
            print(format_report(engine.layer.inspect()))
        for index, report in enumerate(inspections, 1):
            print(f"===== inspect #{index} =====")
            print(format_report(report))
        if args.verbose:
            print("\n===== 操作响应 =====")
            for item in engine.responses:
                result = item["result"]
                if item["kind"] in {"reset", "collect", "moved", "restart"} or (
                    isinstance(result, dict) and result.get("ok") is False
                ):
                    print_json(item)
    return 0


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="可持续读写块设备层与空间回收运维入口")
    parser.add_argument(
        "--state",
        "--state-file",
        dest="state_path",
        default=str(DEFAULT_STATE),
        help="JSON 状态文件（注意 media 子命令的 --state 是回执状态）",
    )
    sub = parser.add_subparsers(dest="command", required=True)

    p = sub.add_parser("init", help="按分区布局初始化本地状态")
    p.add_argument("--layout", help="布局 JSON；省略时使用 data+spare 示例")
    p.add_argument("--force", action="store_true")
    p.set_defaults(func=cmd_init)

    p = sub.add_parser("add-zone", help="接入新的分区")
    p.add_argument("--name", required=True)
    p.add_argument("--capacity", type=int, required=True)
    p.add_argument("--generation", type=int, default=1)
    p.add_argument("--next", type=int, default=0)
    p.add_argument("--reserve", action="store_true")
    p.add_argument("--bad", action="store_true")
    p.set_defaults(func=cmd_add_zone)

    p = sub.add_parser("write", help="写逻辑块")
    p.add_argument("--block", required=True)
    p.add_argument("--text", required=True)
    p.add_argument("--expected", type=int, default=0)
    p.add_argument("--id", required=True)
    p.add_argument(
        "--simulate",
        choices=["stored", "unknown", "fail_stored", "never"],
        help="合成设备回执/故障模式",
    )
    p.set_defaults(func=cmd_write)

    p = sub.add_parser("query", help="按请求号查询原写状态")
    p.add_argument("--id", required=True)
    p.set_defaults(func=cmd_query)

    p = sub.add_parser("retry", help="重送同一请求号（先查询原状态）")
    p.add_argument("--id", required=True)
    p.set_defaults(func=cmd_retry)

    p = sub.add_parser("read", help="读逻辑块；提供 --reader 时持续钉住物理位置")
    p.add_argument("--block", required=True)
    p.add_argument("--reader")
    p.set_defaults(func=cmd_read)

    p = sub.add_parser("end-read", help="释放 reader")
    p.add_argument("--reader", required=True)
    p.set_defaults(func=cmd_end_read)

    p = sub.add_parser("collect", help="触发回收搬迁并在合成设备上完成复制确认")
    p.add_argument("--from", dest="source", required=True)
    p.add_argument("--target")
    p.add_argument("--id")
    p.add_argument("--plan-only", action="store_true", help="只原子预留，等待 moved 消息确认")
    p.set_defaults(func=cmd_collect)

    p = sub.add_parser("moved", help="提交外部搬迁完成证明")
    p.add_argument("--id", required=True)
    p.add_argument("--block", required=True)
    p.add_argument("--version", type=int, required=True)
    p.add_argument("--zone", required=True)
    p.add_argument("--generation", type=int, required=True)
    p.add_argument("--offset", type=int, required=True)
    p.add_argument("--text")
    p.set_defaults(func=cmd_moved)

    p = sub.add_parser("media", help="注入设备回执/迟到回执")
    p.add_argument("--id", required=True)
    p.add_argument("--zone", required=True)
    p.add_argument("--generation", type=int, required=True)
    p.add_argument("--offset", type=int, required=True)
    p.add_argument("--state", choices=["stored", "unknown", "never"], required=True)
    p.add_argument("--text")
    p.set_defaults(func=cmd_media)

    p = sub.add_parser("reset", help="尝试复位写区；有活块/未决写/reader 时拒绝下发")
    p.add_argument("--zone", required=True)
    p.add_argument("--force", action="store_true", help=argparse.SUPPRESS)
    p.set_defaults(func=cmd_reset)

    p = sub.add_parser("reset-ack", help="提交介质复位确认")
    p.add_argument("--zone", required=True)
    p.add_argument("--generation", type=int, required=True)
    p.add_argument("--next", type=int, default=0)
    p.set_defaults(func=cmd_reset_ack)

    p = sub.add_parser("inspect", help="查询集群、写区或逻辑块")
    p.add_argument("--zone")
    p.add_argument("--block")
    p.add_argument("--json", action="store_true")
    p.add_argument("--text", action="store_true")
    p.set_defaults(func=cmd_inspect)

    p = sub.add_parser("why", help="只查询写区为什么还没真正腾出")
    p.add_argument("--zone", required=True)
    p.add_argument("--json", action="store_true")
    p.set_defaults(func=cmd_why)

    p = sub.add_parser("mark-bad", help="把写区标记/取消为已知坏区")
    p.add_argument("--zone", required=True)
    p.add_argument("--clear", action="store_true")
    p.set_defaults(func=cmd_mark_bad)

    p = sub.add_parser("corrupt", help="把旧物理位置注入为不可读")
    p.add_argument("--zone", required=True)
    p.add_argument("--offset", type=int, required=True)
    p.add_argument("--generation", type=int)
    p.set_defaults(func=cmd_corrupt)

    p = sub.add_parser("replay", help="按 examples JSONL 消息顺序演练")
    p.add_argument("scenario")
    p.add_argument("--json", action="store_true")
    p.add_argument("--verbose", action="store_true")
    p.add_argument("--persist", action="store_true", help="把重放状态写入 --state")
    p.set_defaults(func=cmd_replay)
    return parser


@contextmanager
def state_file_lock(state: str):
    """让两个同时执行的本地运维进程也不会基于旧状态重复承诺末槽。"""
    if fcntl is None:
        yield
        return
    lock_path = Path(str(state) + ".lock")
    lock_path.parent.mkdir(parents=True, exist_ok=True)
    with lock_path.open("w", encoding="utf-8") as handle:
        fcntl.flock(handle.fileno(), fcntl.LOCK_EX)
        try:
            yield
        finally:
            fcntl.flock(handle.fileno(), fcntl.LOCK_UN)


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    try:
        with state_file_lock(args.state_path):
            return int(args.func(args))
    except FileNotFoundError as exc:
        print(str(exc), file=sys.stderr)
        return 2
    except BlockLayerError as exc:
        print_json({"ok": False, "error": str(exc), "report": exc.report})
        return 3
    except (KeyError, ValueError, RuntimeError) as exc:
        print_json({"ok": False, "error_type": type(exc).__name__, "error": str(exc)})
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
