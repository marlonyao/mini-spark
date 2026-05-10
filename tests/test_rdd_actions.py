"""
测试 RDD Shuffle 操作 (reduceByKey, groupByKey) 和 Action 操作
TDD Round 4: 宽依赖 + 触发执行
"""
import pytest
from core.context import SparkContext


@pytest.fixture
def sc():
    ctx = SparkContext("local", "TestApp")
    yield ctx
    ctx.stop()


class TestReduceByKey:
    """reduceByKey — 最常用的 shuffle 操作"""

    def test_word_count_pattern(self, sc):
        """经典 WordCount: map + reduceByKey"""
        words = sc.parallelize(["a", "b", "a", "c", "a", "b"], num_partitions=2)
        counts = (
            words.map(lambda w: (w, 1))
            .reduce_by_key(lambda a, b: a + b)
            .collect()
        )
        result = dict(counts)
        assert result == {"a": 3, "b": 2, "c": 1}

    def test_sum_by_key(self, sc):
        """按 key 求和"""
        data = sc.parallelize([("x", 10), ("y", 20), ("x", 30)], num_partitions=2)
        result = dict(data.reduce_by_key(lambda a, b: a + b).collect())
        assert result == {"x": 40, "y": 20}

    def test_max_by_key(self, sc):
        """按 key 取最大值"""
        data = sc.parallelize([("x", 5), ("x", 3), ("x", 8)], num_partitions=2)
        result = dict(data.reduce_by_key(lambda a, b: max(a, b)).collect())
        assert result == {"x": 8}

    def test_reduce_by_key_with_multiple_partitions(self, sc):
        """跨分区聚合应该正确"""
        data = sc.parallelize(
            [("a", 1), ("b", 2), ("a", 3), ("b", 4), ("c", 5)],
            num_partitions=3,
        )
        result = dict(data.reduce_by_key(lambda a, b: a + b).collect())
        assert result == {"a": 4, "b": 6, "c": 5}

    def test_reduce_by_key_custom_partition_count(self, sc):
        """可以指定输出分区数"""
        data = sc.parallelize([("a", 1), ("b", 2)], num_partitions=2)
        result_rdd = data.reduce_by_key(lambda a, b: a + b, num_partitions=5)
        assert result_rdd.num_partitions == 5


class TestGroupByKey:
    """groupByKey — 按 key 分组"""

    def test_basic_group_by_key(self, sc):
        """相同 key 的 value 应该被收集到一起"""
        data = sc.parallelize(
            [("a", 1), ("b", 2), ("a", 3), ("b", 4)],
            num_partitions=2,
        )
        result = dict(data.group_by_key().collect())
        assert sorted(result["a"]) == [1, 3]
        assert sorted(result["b"]) == [2, 4]

    def test_group_by_key_single_key(self, sc):
        """只有一个 key 时所有 value 都在一组"""
        data = sc.parallelize([("x", 1), ("x", 2), ("x", 3)], num_partitions=2)
        result = dict(data.group_by_key().collect())
        assert sorted(result["x"]) == [1, 2, 3]


class TestDistinct:
    """distinct — 去重"""

    def test_basic_distinct(self, sc):
        """应该去除重复元素"""
        rdd = sc.parallelize([1, 2, 2, 3, 3, 3, 4], num_partitions=2)
        result = sorted(rdd.distinct().collect())
        assert result == [1, 2, 3, 4]

    def test_distinct_all_same(self, sc):
        """所有元素相同时只留一个"""
        rdd = sc.parallelize([7, 7, 7, 7], num_partitions=2)
        result = rdd.distinct().collect()
        assert result == [7]


class TestUnion:
    """union — 合并两个 RDD"""

    def test_basic_union(self, sc):
        """应该合并两个 RDD 的所有元素"""
        rdd1 = sc.parallelize([1, 2, 3], num_partitions=2)
        rdd2 = sc.parallelize([4, 5, 6], num_partitions=2)
        result = sorted(rdd1.union(rdd2).collect())
        assert result == [1, 2, 3, 4, 5, 6]

    def test_union_with_duplicates(self, sc):
        """union 不去重"""
        rdd1 = sc.parallelize([1, 2], num_partitions=1)
        rdd2 = sc.parallelize([2, 3], num_partitions=1)
        result = sorted(rdd1.union(rdd2).collect())
        assert result == [1, 2, 2, 3]


class TestActions:
    """Action 操作 — 触发计算"""

    def test_count(self, sc):
        """count 返回元素总数"""
        rdd = sc.parallelize([1, 2, 3, 4, 5], num_partitions=2)
        assert rdd.count() == 5

    def test_take(self, sc):
        """take 返回前 n 个元素"""
        rdd = sc.parallelize([10, 20, 30, 40, 50], num_partitions=2)
        result = rdd.take(3)
        assert len(result) == 3

    def test_first(self, sc):
        """first 返回第一个元素"""
        rdd = sc.parallelize([42, 43, 44], num_partitions=1)
        assert rdd.first() == 42

    def test_reduce_sum(self, sc):
        """reduce 可以做求和"""
        rdd = sc.parallelize([1, 2, 3, 4, 5], num_partitions=2)
        assert rdd.reduce(lambda a, b: a + b) == 15

    def test_reduce_max(self, sc):
        """reduce 可以取最大值"""
        rdd = sc.parallelize([3, 7, 1, 9, 4], num_partitions=2)
        assert rdd.reduce(lambda a, b: max(a, b)) == 9

    def test_reduce_empty_raises(self, sc):
        """空 RDD 的 reduce 应该报错"""
        rdd = sc.parallelize([], num_partitions=1)
        with pytest.raises(ValueError):
            rdd.reduce(lambda a, b: a + b)

    def test_foreach(self, sc):
        """foreach 对每个元素执行副作用"""
        results = []
        rdd = sc.parallelize([1, 2, 3], num_partitions=2)
        rdd.foreach(lambda x: results.append(x))
        assert sorted(results) == [1, 2, 3]

    def test_count_by_key(self, sc):
        """countByKey 统计每个 key 的数量"""
        rdd = sc.parallelize(
            [("a", 1), ("b", 2), ("a", 3), ("c", 4), ("b", 5)],
            num_partitions=2,
        )
        result = rdd.count_by_key()
        assert result == {"a": 2, "b": 2, "c": 1}
