"""
测试 ShuffleManager
TDD: Shuffle 是 Spark 性能的关键，也是窄依赖和宽依赖的分界线
"""
import pytest
from core.partition import Partition
from core.shuffle import ShuffleManager


class TestShuffleAndReduce:
    """Shuffle + Reduce — reduceByKey 的底层实现"""

    def test_basic_reduce_by_key(self):
        """相同 key 的 value 应该被聚合"""
        partitions = [
            Partition(0, [("a", 1), ("b", 2), ("a", 3)]),
            Partition(1, [("b", 4), ("c", 5), ("a", 6)]),
        ]
        result = ShuffleManager.shuffle_and_reduce(
            partitions, lambda a, b: a + b, num_output_partitions=2
        )

        # 收集所有结果
        flat = {}
        for p in result:
            for k, v in p:
                flat[k] = v

        assert flat == {"a": 10, "b": 6, "c": 5}

    def test_empty_input(self):
        """空输入应该返回空分区"""
        partitions = [Partition(0, []), Partition(1, [])]
        result = ShuffleManager.shuffle_and_reduce(
            partitions, lambda a, b: a + b, num_output_partitions=2
        )
        total_items = sum(len(list(p)) for p in result)
        assert total_items == 0

    def test_single_partition(self):
        """只有一个分区时也应该正常工作"""
        partitions = [Partition(0, [("x", 1), ("x", 2), ("x", 3)])]
        result = ShuffleManager.shuffle_and_reduce(
            partitions, lambda a, b: a + b, num_output_partitions=1
        )
        flat = dict(result[0])
        assert flat == {"x": 6}

    def test_output_partition_count(self):
        """输出分区数应该等于指定数量"""
        partitions = [Partition(0, [("a", 1)])]
        result = ShuffleManager.shuffle_and_reduce(
            partitions, lambda a, b: a + b, num_output_partitions=5
        )
        assert len(result) == 5

    def test_max_reduce(self):
        """reduce 函数可以是取最大值"""
        partitions = [
            Partition(0, [("a", 3), ("b", 1)]),
            Partition(1, [("a", 7), ("b", 9)]),
        ]
        result = ShuffleManager.shuffle_and_reduce(
            partitions, lambda a, b: max(a, b), num_output_partitions=2
        )
        flat = {}
        for p in result:
            for k, v in p:
                flat[k] = v
        assert flat == {"a": 7, "b": 9}

    def test_all_same_key(self):
        """所有数据都是同一个 key 时应该全部聚合到一个值"""
        partitions = [
            Partition(0, [("key", 1), ("key", 2)]),
            Partition(1, [("key", 3), ("key", 4)]),
        ]
        result = ShuffleManager.shuffle_and_reduce(
            partitions, lambda a, b: a + b, num_output_partitions=3
        )
        flat = {}
        for p in result:
            for k, v in p:
                flat[k] = v
        assert flat == {"key": 10}

    def test_data_is_redistributed(self):
        """Shuffle 后相同 key 的数据应该在同一个分区"""
        partitions = [
            Partition(0, [("a", 1), ("b", 2), ("c", 3)]),
            Partition(1, [("a", 4), ("b", 5), ("c", 6)]),
        ]
        result = ShuffleManager.shuffle_and_reduce(
            partitions, lambda a, b: a + b, num_output_partitions=3
        )

        # 每个分区最多一个 key（因为只有3个key和3个分区）
        keys_per_partition = []
        for p in result:
            keys = [k for k, v in p]
            keys_per_partition.append(set(keys))

        # 没有一个 key 出现在多个分区中
        all_keys_flat = []
        for keys in keys_per_partition:
            all_keys_flat.extend(keys)
        assert len(all_keys_flat) == len(set(all_keys_flat))
