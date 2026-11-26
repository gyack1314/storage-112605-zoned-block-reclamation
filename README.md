# 顺序写区块设备的空间回收与复位栅栏

记录使用 block 表示逻辑块，zone/generation/offset 表示物理位置。容量与位置以定长块为单位。介质事实来自本地虚拟驱动。 示例中设备报告的物理位置用于解析该次请求的实际结果；请求和设备消息各自有独立来源。

## 输入消息

每个 JSONL 文件是一段独立输入记录。每行包括整数秒点 at、消息名称 kind 与对象 record。at 代表中间件收到消息的时刻，同一秒内按行序提交。业务时间和对应回执引用写在 record 中。

- **zone**　zone 的 capacity、generation 和 next。reserve 表示只能用于回收搬迁的写区。 bad 可标记已知坏区。
- **write**　id 申请写 block/text，expected 是客户端见到的逻辑版本，空块为 0。
- **media**　设备对 id 宣称 zone/generation/offset 的 stored、unknown 或 never。stored 携带 text。 若同一请求先 unknown 后补确证，后者仍参考原有位置。
- **read**　为 block 打开 reader，end_read 释放。
- **end_read**　释放确切 reader。
- **collect**　运维尝试从 from 搬到 target。
- **moved**　返回指定 collect 的 block/version 和目标实际位置及内容。
- **reset**　尝试复位 zone。
- **reset_ack**　确认 zone 实际复位后的 generation 和 next。
- **restart**　协调进程重启。
- **inspect**　查询 zone 或 block。

## 示例

- old-write-blocks-reset.jsonl
- new-generation-ignores-old-report.jsonl

## 读取演练资料

运行环境为 Python 3.11，只使用标准库。在根目录运行以下命令可核对文件格式及读取接口。

    python3 scenario_reader.py examples
    python3 -m unittest discover -v

资料读取器会按文件统计各类参与方消息的数量。演练记录只描述各参与方交给系统的输入。

## 本地块设备层

仓库现在包含一个只依赖标准库的可运行实现：

- `blocklayer/device.py`：带 `zone/generation/next` 的合成顺序写设备，支持短字节、坏区、不可读旧块、未知/失败但实际写入、复位代次。
- `blocklayer/layer.py`：逻辑块版本、请求号幂等、物理位置预留、读句柄钉住、回收事务、复位栅栏、空间报告和 JSON 状态持久化。
- `blocklayer/replay.py`：把 JSONL 消息接入 `BlockLayer`。
- `blocklayer/cli.py` / `python -m blocklayer`：块读写、回收、复位、检查、故障注入入口；根目录也提供 `ops.py`。
- `scenario_runner.py` / `simulate.py`：JSONL 场景重放入口。
- `layouts/station.json`：可替换或扩展的分区布局示例。
- `test_block_layer.py`：覆盖迟到成功、版本冲突、reader、并发回收末槽、预留区、坏块、重启和旧代回执。

### 一键验证

```bash
python3 -m unittest discover -v
python3 scenario_runner.py examples/old-write-blocks-reset.jsonl
python3 scenario_runner.py examples/new-generation-ignores-old-report.jsonl
python3 scenario_runner.py examples/old-write-blocks-reset.jsonl --json
```

### CLI 基本用法

```bash
STATE=/tmp/station-state.json
python3 -m blocklayer --state "$STATE" init --layout layouts/station.json

# 正常写；只有合成设备 stored 证明后才可读
python3 -m blocklayer --state "$STATE" write \
  --block 0 --text aa --expected 0 --id req-a
python3 -m blocklayer --state "$STATE" read --block 0

# 模拟采集端收到失败，但设备实际已写；请求仍是 unknown，原偏移不会分给别人
python3 -m blocklayer --state "$STATE" write \
  --block 1 --text bb --expected 0 --id req-b --simulate fail_stored
python3 -m blocklayer --state "$STATE" query --id req-b
python3 -m blocklayer --state "$STATE" retry --id req-b

# 在线回收、检查阻碍、复位并等待 reset_ack
python3 -m blocklayer --state "$STATE" collect --from data --target spare --id move-1
python3 -m blocklayer --state "$STATE" inspect --zone data --text
python3 -m blocklayer --state "$STATE" why --zone data
python3 -m blocklayer --state "$STATE" reset --zone data
python3 -m blocklayer --state "$STATE" reset-ack --zone data --generation 2 --next 0
```

长生命周期 reader 用 `read --block 0 --reader r1` 打开，结束时执行
`end-read --reader r1`。reader 未释放时，即使逻辑位置已经搬到目的区，原区复位仍会被
`active_reader` 阻塞。

接入新布局可以修改 `layouts/station.json`，也可以运行时增加：

```bash
python3 -m blocklayer --state "$STATE" add-zone \
  --name data3 --capacity 16 --generation 1 --next 0
```

运维故障演练命令还包括 `media`（注入迟到回执）、`mark-bad` 和 `corrupt`。

### Python API

```python
from blocklayer import BlockLayer

layer = BlockLayer(layout=[
    {"zone": "data", "capacity": 8},
    {"zone": "spare", "capacity": 8, "reserve": True},
], state_path="/tmp/blocklayer.json")

layer.write(block=0, text="aa", expected=0, request_id="a")
print(layer.read_block(0))
print(layer.collect("data", "spare", collect_id="c1"))
print(layer.reset_zone("data"))
print(layer.handle_reset_ack({"zone": "data", "generation": 2, "next": 0}))
print(layer.inspect())
```

事件流场景使用 `ReplayEngine`；`restart` 会通过 JSON 序列化/恢复重建状态，因此未决写和
已下发待确认的复位不会从运维报告中消失。CLI 还对同一个 `--state` 文件加了进程间文件锁，
避免两个运维进程同时读到旧空间后重复承诺最后一个槽位。

### 空间与阻碍口径

每个区报告两个指针：

- `device_write_pointer`：合成介质最近报告的 `next`，代次内单调，旧代回执不能回拨。
- `safe_write_pointer`：本地安全高水位，包含已证明写入、`unknown` 预留和回收已承诺槽位。

因此 `append_free_blocks = capacity - safe_write_pointer` 是不会覆盖任何已知/未决位置的
真实可追加空间。`reserve: true` 的区只接受显式回收搬迁，不参与普通写选盘。

复位必须同时没有：

1. 当前逻辑版本仍指向该区的 `live_block`（不可读时另列 `unreadable_live_block`）；
2. `pending` / `unknown` 等 `pending_write`；
3. 尚未 `end_read` 的 `active_reader`；
4. 未确认的搬迁预留。

复位下发后状态为 `awaiting_ack`，该区不会被新写选中；只有收到更高代次且 `next=0` 的
`reset_ack`（或等价的新代清零 zone 报告）才清空旧代物理状态并归还容量。更早代次的成功、
失败或重复 ACK 只进入审计，不改写新代指针。
