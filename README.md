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
