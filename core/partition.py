"""
Partition — 数据分区
====================

在真实 Spark 中:
    - 数据被切分成多个 Partition 分布在不同节点上
    - 每个 Partition 是一个 Task 的处理单位
    - Partition 数量决定了并行度（parallelism）
    - HDFS 上一个 Block ≈ 一个 Partition（默认128MB）
    - Shuffle 后会重新分区

在我们的 mini-spark 中:
    - 用一个简单的 list 存放分区内数据
    - Partition 是 RDD 的基本执行单元
    - 每个 Partition 会"分配"到一个模拟的 Worker 上执行
"""

from typing import TypeVar, Generic, List, Optional

T = TypeVar("T")


class Partition(Generic[T]):
    """
    数据分区 — Spark 并行执行的最小单位

    真实 Spark 中 Partition 是一个抽象概念:
        - 数据可能来自 HDFS block、内存数组、Kafka topic partition 等
        - Partition 本身不存数据，而是知道如何获取数据（通过 iterator）
        - 序列化传输的是 Partition 的元信息，不是数据本身

    我们的简化: 直接在内存中持有数据列表
    """

    def __init__(self, index: int, data: List[T]):
        """
        Args:
            index: 分区编号（0, 1, 2, ...）
                   真实 Spark 用 (rdd_id, partition_index) 唯一标识一个分区
            data:  该分区持有的数据
        """
        self.index = index
        self._data = data

    def __iter__(self):
        return iter(self._data)

    def __len__(self):
        return len(self._data)

    def __repr__(self):
        return f"Partition(index={self.index}, items={len(self._data)})"


class Partitioner:
    """
    分区器 — 决定一条数据属于哪个分区

    真实 Spark 中:
        - HashPartitioner:  key.hashCode % numPartitions
        - RangePartitioner: 按范围分区（排序后切割）
        - 自定义 Partitioner: 用户可以实现自己的分区策略

    分区器在 Shuffle 时使用:
        - map端: 每条记录根据分区器决定发往哪个 reduce 分区
        - reduce端: 按分区收集数据
    """

    def __init__(self, num_partitions: int):
        self.num_partitions = num_partitions

    def get_partition(self, key) -> int:
        """
        根据键计算目标分区编号

        真实 Spark 用的是 murmur3 哈希，我们简单取模
        """
        return hash(key) % self.num_partitions

    def __repr__(self):
        return f"Partitioner(num_partitions={self.num_partitions})"
