"""
Shuffle — 数据洗牌
===================

Shuffle 是 Spark 中最核心也最昂贵的操作。

为什么需要 Shuffle?
    ─────────────────
    考虑 reduceByKey:
        RDD[(String, Int)] = [("hello",1), ("world",1), ("hello",1)]

    要把相同 key 的 value 聚合起来，必须把所有 ("hello", *) 汇总到一起。
    但 "hello" 可能分散在不同的 Partition / 不同的机器上。

    → 需要把数据重新分配（shuffle），使得相同 key 的数据落在同一个分区

真实 Spark 的 Shuffle 流程:
    ──────────────────────────
    1. Map 端 (每个 mapper task):
       a. 用户 map 函数输出 (K, V) 对
       b. 按 Partitioner 决定每条数据发往哪个 reduce 分区
       c. 每个目标分区维护一个 buffer
       d. **Map-side combine**: 先在本地做一次局部聚合（减少传输量）
       e. 写入磁盘（sort-based shuffle 会排序）

    2. Reduce 端 (每个 reducer task):
       a. 从所有 mapper 拉取属于自己的那份数据
       b. merge sort（按 key 排序）
       c. 对相同 key 的数据执行 reduce 函数

    这就是为什么 shuffle 是 Spark 性能的关键:
        - 涉及磁盘 I/O（数据量超过内存时 spill to disk）
        - 涉及网络传输（跨节点拉数据）
        - 涉及序列化/反序列化

我们的简化实现:
    ──────────────
    - 全部在内存中完成（真实 Spark 会 spill to disk）
    - 没有网络传输（单机模拟）
    - 但保留了核心逻辑: map-side 按分区分组 → reduce-side 聚合
"""

from typing import TypeVar, Callable, List, Tuple, Dict, Any
from collections import defaultdict
from core.partition import Partition, Partitioner

K = TypeVar("K")
V = TypeVar("V")
C = TypeVar("C")


class ShuffleManager:
    """
    Shuffle 管理器

    真实 Spark 中:
        - SortShuffleManager (Spark 1.2+ 默认)
        - 每个 Shuffle 有一个 shuffleId
        - MapStatus 记录每个 mapper 的输出位置
        - Reduce 端通过 MapOutputTracker 获取位置信息

    我们简化为: 在内存中完成整个 shuffle 过程
    """

    @staticmethod
    def shuffle_and_reduce(
        partitions: List[Partition[Tuple[K, V]]],
        reduce_func: Callable[[C, V], C],
        num_output_partitions: int,
    ) -> List[Partition[Tuple[K, C]]]:
        """
        执行 Shuffle + Reduce

        这就是 reduceByKey / groupByKey 等操作的底层实现。

        步骤:
            1. Map 端: 遍历所有分区的数据，按 key 的 hash 分到目标分区
            2. Reduce 端: 对每个目标分区中的数据，按 key 聚合

        Args:
            partitions:          输入分区列表（每个元素是 (K, V) 对）
            reduce_func:         聚合函数 (accumulated, new_value) -> accumulated
            num_output_partitions: 输出分区数

        Returns:
            聚合后的分区列表
        """

        # ═══════════════════════════════════════
        # Step 1: Map 端 — 按分区器分组
        # ═══════════════════════════════════════
        # 真实 Spark 中这一步是每个 mapper task 独立做的
        # 每个 mapper 会为每个 reducer 准备一份输出

        partitioner = Partitioner(num_output_partitions)

        # buckets[目标分区号] = 该分区应该收到的所有数据
        buckets: Dict[int, List[Tuple[K, V]]] = defaultdict(list)

        for partition in partitions:
            for key, value in partition:
                target_partition = partitioner.get_partition(key)
                buckets[target_partition].append((key, value))

        # ═══════════════════════════════════════
        # Step 2: Reduce 端 — 按 key 聚合
        # ═══════════════════════════════════════
        # 真实 Spark 中每个 reducer task 处理一个分区
        # 它会从所有 mapper 拉取属于自己分区的数据，然后按 key 聚合

        result_partitions: List[Partition[Tuple[K, C]]] = []

        for partition_idx in range(num_output_partitions):
            items = buckets.get(partition_idx, [])

            # 按 key 分组并聚合
            aggregated: Dict[K, Any] = {}
            for key, value in items:
                if key in aggregated:
                    aggregated[key] = reduce_func(aggregated[key], value)
                else:
                    aggregated[key] = value

            result_partitions.append(
                Partition(partition_idx, list(aggregated.items()))
            )

        return result_partitions
