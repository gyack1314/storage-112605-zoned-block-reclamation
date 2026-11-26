"""本地循环记录盘块设备层。"""

from .device import (
    BadZoneError,
    GenerationObsoleteError,
    MediaError,
    SyntheticDevice,
    UnreadableBlockError,
    UncertainWriteError,
)
from .layer import (
    BlockLayer,
    BlockLayerError,
    MigrationBlockedError,
    MigrationSpaceError,
    NoWritableZoneError,
    VersionConflictError,
)
from .replay import ReplayEngine, replay_file

SpaceManager = BlockLayer
BlockDevice = BlockLayer

__all__ = [
    "BlockLayer",
    "SpaceManager",
    "BlockDevice",
    "BlockLayerError",
    "SyntheticDevice",
    "ReplayEngine",
    "replay_file",
    "MediaError",
    "BadZoneError",
    "UnreadableBlockError",
    "GenerationObsoleteError",
    "UncertainWriteError",
    "NoWritableZoneError",
    "VersionConflictError",
    "MigrationBlockedError",
    "MigrationSpaceError",
]
