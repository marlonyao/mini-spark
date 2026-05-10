"""
RDD — 弹性分布式数据集 (Resilient Distributed Dataset)
========================================================

这是 Spark 最核心的抽象。理解 RDD，就理解了 Spark 80%。

核心特性:
    1. Immutable（不可变）: 每次 transformation 返回一个新 RDD
    2. Lazy（惰性求值）: transformation 不会立即执行，只记录 lineage
    3. Distributed（分布式）: 数据分布在多个 Partition 上
    4. Resilient（弹性）: 通过 lineage 链可以重建丢失的分区
    5. Typed（类型化）: RDD[T]，元素有类型

两大操作:
    ──────────
    Transformation（转换）:
        - 返回新 RDD
        - 惰性执行（lazy）
        - 例: map, filter, flatMap, reduceByKey, join
        - 分为窄依赖和宽依赖:
            窄依赖 (Narrow): 每个父分区最多被一个子分区依赖
                map, filter, flatMap → 窄依赖，不需要 shuffle
            宽依赖 (Wide / Shuffle): 子分区依赖多个父分区
                reduceByKey, groupByKey, join → 宽依赖，需要 shuffle

    Action（动作）:
        - 触发实际计算（触发 DAG 执行）
        - 返回非 RDD 的结果（list, int, dict 等）
        - 例: collect, count, reduce, take, foreach

Lineage（血统）:
    ──────────────
    每个 RDD 记录自己是怎么从父 RDD 变换来的。
    当某个分区数据丢失时，可以通过 lineage 链重新计算恢复。

    例如: rdd.map(f).filter(g).reduceByKey(h)
    lineage:  reduceByKey → filter → map → 原始数据

    这就是 "Resilient" 的含义 — 不需要复制数据做备份，
    而是通过记录计算过程来支持重算。

执行模型:
    ────────
    真实 Spark 的执行流程:
        1. 用户代码构建 RDD 的 DAG（有向无环图）
        2. Action 触发 DAGScheduler
        3. DAGScheduler 按 shuffle 边界切分 DAG 为多个 Stage
        4. 每个 Stage 包含多个 Task（一个分区 = 一个 Task）
        5. TaskScheduler 把 Task 分配到 Worker 执行

    我们的简化:
        - 不做 DAG 切分（直接递归计算）
        - 不做 Stage 划分
        - 但保留了 lineage 追踪和惰性求值
"""

from __future__ import annotations
from typing import TypeVar, Generic, Callable, List, Tuple, Any, Optional, Iterator
from abc import ABC, abstractmethod
from collections import defaultdict

from core.partition import Partition, Partitioner
from core.shuffle import ShuffleManager

T = TypeVar("T")
U = TypeVar("U")
K = TypeVar("K")
V = TypeVar("V")


class RDD(ABC, Generic[T]):
    """
    弹性分布式数据集 — Spark 的核心抽象

    真实 Spark 中 RDD 是一个抽象类，有很多子类:
        - ParallelCollectionRDD:   从内存集合创建
        - HadoopRDD:               从 HDFS 读取
        - MappedRDD:               map 转换后的结果
        - FilteredRDD:             filter 转换后的结果
        - ShuffledRDD:             shuffle 后的结果
        - CoGroupedRDD:            cogroup 的结果
        - ...

    我们也用继承来体现不同类型的 RDD。
    """

    def __init__(self, num_partitions: int):
        """
        Args:
            num_partitions: 分区数
                            真实 Spark 中由 rdd_id + partition_id 唯一定位
        """
        self._num_partitions = num_partitions

    @property
    def num_partitions(self) -> int:
        return self._num_partitions

    # ════════════════════════════════════════════
    # 抽象方法 — 子类必须实现
    # ════════════════════════════════════════════

    @abstractmethod
    def compute(self, partition_index: int) -> Iterator[T]:
        """
        计算指定分区的数据

        这是 Spark Task 的核心。
        真实 Spark 中，这个方法会被序列化发送到 Worker 上执行。
        每个 Task 执行一个分区的 compute，返回一个 iterator。

        为什么用 iterator 而不是 list?
            - 因为数据量可能很大，不能全部加载到内存
            - 真实 Spark 用 iterator 实现流式处理（pipeline）
            - map(f).filter(g).flatMap(h) 会在同一个 iterator 上链式执行
              — 这就是 Spark 的 pipeline 优化！
        """
        ...

    @abstractmethod
    def get_partitions(self) -> List[Partition[T]]:
        """
        获取所有分区

        真实 Spark 中这只返回分区的元信息（位置、大小等），
        不包含实际数据。数据在 compute() 时才加载。
        """
        ...

    # ════════════════════════════════════════════
    # Transformation — 转换操作（惰性执行）
    # ════════════════════════════════════════════

    def map(self, func: Callable[[T], U]) -> "RDD[U]":
        """
        对每个元素应用函数，返回新 RDD

        窄依赖: 每个输出分区 1:1 对应一个输入分区
        不需要 shuffle

        真实 Spark: new MapPartitionsRDD(this, func)
        """
        return MappedRDD(self, func)

    def filter(self, func: Callable[[T], bool]) -> "RDD[T]":
        """
        过滤元素，只保留满足条件的

        窄依赖: 1:1
        不需要 shuffle
        """
        return FilteredRDD(self, func)

    def flat_map(self, func: Callable[[T], List[U]]) -> "RDD[U]":
        """
        对每个元素应用函数，展平结果

        窄依赖: 1:1
        不需要 shuffle

        例: ["hello world"] → flatMap(str.split) → ["hello", "world"]
        """
        return FlatMappedRDD(self, func)

    def map_values(self, func: Callable[[V], U]) -> "RDD[Tuple[K, U]]":
        """
        对 (K, V) 对的 value 应用函数，key 不变

        窄依赖: 1:1
        """
        return MappedRDD(self, lambda kv: (kv[0], func(kv[1])))

    def reduce_by_key(
        self, func: Callable[[V, V], V], num_partitions: Optional[int] = None
    ) -> "RDD[Tuple[K, V]]":
        """
        按 key 聚合 — 这是最重要的 shuffle 操作之一

        宽依赖: 需要 shuffle
            - 因为相同 key 的数据可能分布在不同分区
            - 必须把相同 key 的数据搬到同一个分区才能聚合

        真实 Spark 的优化:
            - Map-side combine: 在 shuffle 前先做局部聚合，减少传输量
            - 排序: 按 key 排序后写入磁盘
            - Spill: 内存不够时溢写到磁盘

        这个操作也是 Spark vs MapReduce 的关键优势:
            MapReduce 每次聚合都要读写磁盘
            Spark 可以把多个 reduceByKey pipeline 起来
        """
        n_parts = num_partitions or self._num_partitions
        return ShuffledRDD(self, func, n_parts)

    def group_by_key(
        self, num_partitions: Optional[int] = None
    ) -> "RDD[Tuple[K, List[V]]]":
        """
        按 key 分组

        宽依赖: 需要 shuffle

        ⚠️ 注意: 真实 Spark 中 groupByKey 的性能不如 reduceByKey
            - reduceByKey 会在 map 端先做局部聚合
            - groupByKey 把所有 value 原样传输
            - 如果某个 key 的 value 很多，可能导致 OOM

        但 groupByKey 更灵活，适合不能预先聚合的场景
        """
        n_parts = num_partitions or self._num_partitions

        # 注意: reduce 的初始值是第一个 value 本身，所以需要包装成列表
        # 使用一个 wrapper: 第一次遇到 key 时初始化为 [value]，之后追加
        def group_func(values_so_far, new_value):
            if isinstance(values_so_far, list):
                return values_so_far + [new_value]
            else:
                return [values_so_far, new_value]

        return ShuffledRDD(self, group_func, n_parts).map_values(lambda v: v if isinstance(v, list) else [v])

    def sort_by_key(
        self, ascending: bool = True, num_partitions: Optional[int] = None
    ) -> "RDD[Tuple[K, V]]":
        """
        按 key 排序

        宽依赖: 需要 shuffle（RangePartitioner）
        真实 Spark 用 RangePartitioner 采样后按范围分区
        我们简化: collect → 排序 → 重新分区
        """
        all_items = self.collect()
        all_items.sort(key=lambda x: x[0], reverse=not ascending)
        n_parts = num_partitions or self._num_partitions
        return ParallelCollectionRDD(None, all_items, n_parts)

    def union(self, other: "RDD[T]") -> "RDD[T]":
        """
        合并两个 RDD（不去重）

        窄依赖: 直接拼接分区
        """
        return UnionRDD(self, other)

    def distinct(self, num_partitions: Optional[int] = None) -> "RDD[T]":
        """
        去重

        实现: map(x => (x, None)).reduce_by_key((a, b) => a, n).map(_._1)
        宽依赖: 需要 shuffle
        """
        n_parts = num_partitions or self._num_partitions
        return (
            self.map(lambda x: (x, None))
            .reduce_by_key(lambda a, b: a, n_parts)
            .map(lambda kv: kv[0])
        )

    # ════════════════════════════════════════════
    # Action — 动作操作（触发实际计算）
    # ════════════════════════════════════════════

    def collect(self) -> List[T]:
        """
        收集所有元素到 driver 端

        这会触发整个 DAG 的执行:
            1. 从最后一个 RDD 开始
            2. 递归找到需要计算的分区
            3. 在各 "Worker" 上执行 compute()
            4. 收集结果回 driver

        ⚠️ 真实 Spark 中 collect() 会把所有数据拉到 driver 内存
            如果数据量很大，driver 可能 OOM
            所以只在小数据量或调试时使用
        """
        result = []
        for partition in self.get_partitions():
            result.extend(list(self.compute(partition.index)))
        return result

    def count(self) -> int:
        """统计元素个数 — 触发计算"""
        return sum(len(list(self.compute(p.index))) for p in self.get_partitions())

    def take(self, n: int) -> List[T]:
        """
        取前 n 个元素

        真实 Spark 的优化:
            - 只扫描足够的分区来凑够 n 个
            - 不需要扫描所有数据
        """
        result = []
        for partition in self.get_partitions():
            for item in self.compute(partition.index):
                result.append(item)
                if len(result) >= n:
                    return result
        return result

    def first(self) -> T:
        """取第一个元素"""
        return self.take(1)[0]

    def reduce(self, func: Callable[[T, T], T]) -> T:
        """
        用函数聚合所有元素

        真实 Spark 中:
            - 每个 partition 先做一次局部 reduce
            - 把局部结果发回 driver
            - driver 做最终 reduce

        这样减少网络传输: 只传 num_partitions 个结果，而不是全部数据
        """
        values = self.collect()
        if not values:
            raise ValueError("Cannot reduce empty RDD")
        result = values[0]
        for v in values[1:]:
            result = func(result, v)
        return result

    def foreach(self, func: Callable[[T], None]) -> None:
        """
        对每个元素执行副作用操作

        注意: foreach 不返回结果，是纯副作用操作
        真实 Spark 中常用于写数据库、发消息等
        """
        for partition in self.get_partitions():
            for item in self.compute(partition.index):
                func(item)

    def count_by_key(self) -> Dict:
        """统计每个 key 出现的次数 — 需要 PairRDD"""
        result = defaultdict(int)
        for k, v in self.collect():
            result[k] += 1
        return dict(result)

    def take_ordered(self, n: int, key: Callable = None) -> List[T]:
        """取排序后的前 n 个"""
        items = self.collect()
        items.sort(key=key)
        return items[:n]

    # ════════════════════════════════════════════
    # 工具方法
    # ════════════════════════════════════════════

    def __repr__(self):
        return f"{self.__class__.__name__}(partitions={self._num_partitions})"


# ════════════════════════════════════════════════════════
# 具体 RDD 实现
# ════════════════════════════════════════════════════════


class ParallelCollectionRDD(RDD[T]):
    """
    从内存集合创建的 RDD

    真实 Spark 中对应:
        sc.parallelize(data, numSlices)
        sc.makeRDD(data)

    "parallelize" 的含义: 把一个本地集合变成一个可以并行处理的分布式数据集
    实际就是把数据切分成 numSlices 个分区

    分区策略:
        - 真实 Spark 用 RangePartitioner（按索引范围切分）
        - 我们也是：每个分区分到大约 n/num_partitions 个元素
    """

    def __init__(self, context, data: List[T], num_partitions: int = 4):
        super().__init__(num_partitions)
        self.context = context
        self.data = data

    def get_partitions(self) -> List[Partition[T]]:
        partitions = []
        n = len(self.data)
        chunk_size = max(1, (n + self._num_partitions - 1) // self._num_partitions)

        for i in range(self._num_partitions):
            start = i * chunk_size
            end = min(start + chunk_size, n)
            partitions.append(Partition(i, self.data[start:end]))

        return partitions

    def compute(self, partition_index: int) -> Iterator[T]:
        for partition in self.get_partitions():
            if partition.index == partition_index:
                yield from partition


class MappedRDD(RDD[U]):
    """
    map() 转换后的 RDD

    窄依赖 — 每个分区独立转换，不需要 shuffle

    真实 Spark 中叫 MapPartitionsRDD:
        - 不是对每个元素单独调 map
        - 而是对每个分区的 iterator 做转换
        - 这样可以批量处理，减少函数调用开销

    lineage: MappedRDD → parent_rdd → ...
    """
    def __init__(self, parent: RDD[T], func: Callable[[T], U]):
        super().__init__(parent.num_partitions)
        self.parent = parent
        self.func = func

    def get_partitions(self) -> List[Partition[U]]:
        # 窄依赖: 分区数和父 RDD 一样
        # 我们返回占位 Partition，实际数据在 compute() 中生成
        return [Partition(i, []) for i in range(self._num_partitions)]

    def compute(self, partition_index: int) -> Iterator[U]:
        # 这里体现了 pipeline 的概念:
        # 先计算父 RDD 的这个分区，然后对结果应用 func
        # 真实 Spark 中这是一条 iterator chain，数据是流过的
        for item in self.parent.compute(partition_index):
            yield self.func(item)


class FilteredRDD(RDD[T]):
    """
    filter() 转换后的 RDD

    窄依赖 — 和 map 一样，1:1 分区对应
    """
    def __init__(self, parent: RDD[T], func: Callable[[T], bool]):
        super().__init__(parent.num_partitions)
        self.parent = parent
        self.func = func

    def get_partitions(self) -> List[Partition[T]]:
        return [Partition(i, []) for i in range(self._num_partitions)]

    def compute(self, partition_index: int) -> Iterator[T]:
        for item in self.parent.compute(partition_index):
            if self.func(item):
                yield item


class FlatMappedRDD(RDD[U]):
    """
    flatMap() 转换后的 RDD

    窄依赖 — 和 map 类似，但每个输入元素可以产生多个输出元素
    """
    def __init__(self, parent: RDD[T], func: Callable[[T], List[U]]):
        super().__init__(parent.num_partitions)
        self.parent = parent
        self.func = func

    def get_partitions(self) -> List[Partition[U]]:
        return [Partition(i, []) for i in range(self._num_partitions)]

    def compute(self, partition_index: int) -> Iterator[U]:
        for item in self.parent.compute(partition_index):
            yield from self.func(item)


class ShuffledRDD(RDD[Tuple[K, V]]):
    """
    Shuffle 后的 RDD（宽依赖）

    这是性能关键所在!

    宽依赖的含义:
        - 子 RDD 的每个分区依赖父 RDD 的所有分区
        - 必须等所有父分区计算完才能开始 shuffle
        - shuffle 边界 = Stage 边界

    真实 Spark 中 ShuffledRDD:
        - 只是一个"描述"，不包含计算逻辑
        - 真正的 shuffle 由 ShuffleManager 执行
        - 每个 reducer task 从所有 mapper task 拉取数据
    """
    def __init__(
        self,
        parent: RDD[Tuple[K, Any]],
        reduce_func: Callable,
        num_partitions: int,
    ):
        super().__init__(num_partitions)
        self.parent = parent
        self.reduce_func = reduce_func
        self._shuffled_partitions: Optional[List[Partition[Tuple[K, V]]]] = None

    def _do_shuffle(self) -> List[Partition[Tuple[K, V]]]:
        """
        执行 shuffle — 在 action 触发时才真正执行（惰性!）
        """
        if self._shuffled_partitions is not None:
            return self._shuffled_partitions

        # 先计算父 RDD 的所有分区数据
        parent_partitions_data = []
        for p in self.parent.get_partitions():
            data = list(self.parent.compute(p.index))
            parent_partitions_data.append(Partition(p.index, data))

        # 执行 shuffle + reduce
        self._shuffled_partitions = ShuffleManager.shuffle_and_reduce(
            parent_partitions_data,
            self.reduce_func,
            self._num_partitions,
        )
        return self._shuffled_partitions

    def get_partitions(self) -> List[Partition[Tuple[K, V]]]:
        return self._do_shuffle()

    def compute(self, partition_index: int) -> Iterator[Tuple[K, V]]:
        for partition in self._do_shuffle():
            if partition.index == partition_index:
                yield from partition


class UnionRDD(RDD[T]):
    """
    union() 合并两个 RDD

    窄依赖: 直接拼接两个 RDD 的分区
    真实 Spark 中分区数 = rdd1.partitions + rdd2.partitions
    """
    def __init__(self, rdd1: RDD[T], rdd2: RDD[T]):
        super().__init__(rdd1.num_partitions + rdd2.num_partitions)
        self.rdd1 = rdd1
        self.rdd2 = rdd2

    def get_partitions(self) -> List[Partition[T]]:
        return [Partition(i, []) for i in range(self._num_partitions)]

    def compute(self, partition_index: int) -> Iterator[T]:
        n1 = self.rdd1.num_partitions
        if partition_index < n1:
            yield from self.rdd1.compute(partition_index)
        else:
            yield from self.rdd2.compute(partition_index - n1)
