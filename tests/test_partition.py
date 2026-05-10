"""
测试 Partition 和 Partitioner
TDD: 先写测试，定义期望行为
"""
import pytest
from core.partition import Partition, Partitioner


class TestPartition:
    """Partition — 数据分区的基本单元"""

    def test_create_partition_with_index_and_data(self):
        """应该能创建带有索引和数据的分区"""
        p = Partition(index=0, data=[1, 2, 3])
        assert p.index == 0
        assert len(p) == 3

    def test_partition_is_iterable(self):
        """分区应该可以迭代"""
        p = Partition(index=1, data=[10, 20, 30])
        assert list(p) == [10, 20, 30]

    def test_partition_repr(self):
        """repr 应该显示有用信息"""
        p = Partition(index=2, data=[1, 2, 3, 4, 5])
        assert "index=2" in repr(p)
        assert "items=5" in repr(p)

    def test_empty_partition(self):
        """空分区应该正常工作"""
        p = Partition(index=0, data=[])
        assert len(p) == 0
        assert list(p) == []


class TestPartitioner:
    """Partitioner — 决定数据属于哪个分区"""

    def test_same_key_goes_to_same_partition(self):
        """相同的 key 必须总是分配到同一个分区"""
        partitioner = Partitioner(num_partitions=4)
        p1 = partitioner.get_partition("hello")
        p2 = partitioner.get_partition("hello")
        assert p1 == p2

    def test_partition_index_in_range(self):
        """分区号必须在 [0, num_partitions) 范围内"""
        partitioner = Partitioner(num_partitions=4)
        for key in range(1000):
            p = partitioner.get_partition(key)
            assert 0 <= p < 4

    def test_distribution_is_reasonable(self):
        """数据应该大致均匀分布到各分区"""
        partitioner = Partitioner(num_partitions=4)
        counts = [0] * 4
        for i in range(1000):
            p = partitioner.get_partition(i)
            counts[p] += 1
        # 每个分区至少应该有 100 个（1000/4=250，允许较大偏差）
        for count in counts:
            assert count > 50, f"分布不均匀: {counts}"

    def test_repr(self):
        partitioner = Partitioner(num_partitions=8)
        assert "num_partitions=8" in repr(partitioner)
