"""常见命名的存储层兼容入口。"""

from blocklayer.layer import BlockLayer

StorageLayer = BlockLayer
BlockDeviceLayer = BlockLayer
BlockStorage = BlockLayer
Storage = BlockLayer

__all__ = ["StorageLayer", "BlockDeviceLayer", "BlockStorage", "Storage"]
