"""兼容直观导入路径的块设备层入口。

推荐使用 ``from blocklayer import BlockLayer, SyntheticDevice``；
本模块保留顶层 ``block_device`` 这一命名。
"""

from blocklayer import (
    BlockDevice,
    BlockLayer,
    BlockLayerError,
    MigrationBlockedError,
    MigrationSpaceError,
    NoWritableZoneError,
    ReplayEngine,
    SpaceManager,
    SyntheticDevice,
    UnreadableBlockError,
    replay_file,
)

__all__ = [
    "BlockLayer",
    "BlockDevice",
    "SpaceManager",
    "BlockLayerError",
    "SyntheticDevice",
    "ReplayEngine",
    "replay_file",
    "NoWritableZoneError",
    "MigrationBlockedError",
    "MigrationSpaceError",
    "UnreadableBlockError",
]
