"""
测试 RDD 核心转换操作: map, filter, flatMap, mapValues
TDD Round 3: 窄依赖操作 — 惰性求值、pipeline
"""
import pytest
from core.context import SparkContext


@pytest.fixture
def sc():
    """每个测试用独立的 SparkContext"""
    ctx = SparkContext("local", "TestApp")
    yield ctx
    ctx.stop()


class TestRDDCreate:
    """RDD 创建"""

    def test_parallelize_creates_rdd(self, sc):
        """parallelize 应该创建 RDD"""
        rdd = sc.parallelize([1, 2, 3, 4, 5])
        assert rdd.num_partitions == 4  # default

    def test_parallelize_custom_partitions(self, sc):
        """可以指定分区数"""
        rdd = sc.parallelize([1, 2, 3], num_partitions=2)
        assert rdd.num_partitions == 2

    def test_range_creates_rdd(self, sc):
        """range 应该创建指定范围的 RDD"""
        rdd = sc.range(0, 10, num_partitions=2)
        result = rdd.collect()
        assert result == list(range(10))


class TestMap:
    """map — 对每个元素应用函数（窄依赖）"""

    def test_basic_map(self, sc):
        """map 应该对每个元素变换"""
        rdd = sc.parallelize([1, 2, 3, 4, 5], num_partitions=2)
        result = rdd.map(lambda x: x * 2).collect()
        assert sorted(result) == [2, 4, 6, 8, 10]

    def test_map_type_change(self, sc):
        """map 可以改变元素类型"""
        rdd = sc.parallelize([1, 2, 3], num_partitions=2)
        result = rdd.map(lambda x: str(x)).collect()
        assert sorted(result) == ["1", "2", "3"]

    def test_map_to_tuple(self, sc):
        """map 可以把元素变成 key-value 对"""
        rdd = sc.parallelize(["hello", "world"], num_partitions=2)
        result = rdd.map(lambda w: (w, 1)).collect()
        assert sorted(result) == [("hello", 1), ("world", 1)]


class TestFilter:
    """filter — 过滤元素（窄依赖）"""

    def test_basic_filter(self, sc):
        """filter 应该只保留满足条件的元素"""
        rdd = sc.parallelize([1, 2, 3, 4, 5, 6, 7, 8], num_partitions=2)
        result = rdd.filter(lambda x: x % 2 == 0).collect()
        assert sorted(result) == [2, 4, 6, 8]

    def test_filter_all_pass(self, sc):
        """所有元素都满足条件时全部保留"""
        rdd = sc.parallelize([1, 2, 3], num_partitions=2)
        result = rdd.filter(lambda x: True).collect()
        assert sorted(result) == [1, 2, 3]

    def test_filter_none_pass(self, sc):
        """没有元素满足条件时返回空"""
        rdd = sc.parallelize([1, 2, 3], num_partitions=2)
        result = rdd.filter(lambda x: False).collect()
        assert result == []


class TestFlatMap:
    """flatMap — 展平结果（窄依赖）"""

    def test_basic_flatmap(self, sc):
        """flatMap 应该展平结果"""
        rdd = sc.parallelize(["hello world", "spark is great"], num_partitions=2)
        result = rdd.flat_map(lambda line: line.split(" ")).collect()
        assert sorted(result) == ["great", "hello", "is", "spark", "world"]

    def test_flatmap_one_to_many(self, sc):
        """一个元素可以产生多个输出"""
        rdd = sc.parallelize([1, 2, 3], num_partitions=2)
        result = rdd.flat_map(lambda x: [x, x * 10]).collect()
        assert sorted(result) == [1, 2, 3, 10, 20, 30]

    def test_flatmap_one_to_none(self, sc):
        """一个元素也可以不产生输出（类似 filter）"""
        rdd = sc.parallelize([1, 2, 3, 4], num_partitions=2)
        result = rdd.flat_map(lambda x: [x] if x % 2 == 0 else []).collect()
        assert sorted(result) == [2, 4]


class TestMapValues:
    """mapValues — 只变换 value（窄依赖）"""

    def test_basic_map_values(self, sc):
        """mapValues 应该只改变 value，保留 key"""
        rdd = sc.parallelize([("a", 1), ("b", 2), ("c", 3)], num_partitions=2)
        result = rdd.map_values(lambda v: v * 10).collect()
        assert sorted(result) == [("a", 10), ("b", 20), ("c", 30)]


class TestPipeline:
    """链式操作 — Spark 的 pipeline 优化基础"""

    def test_map_then_filter(self, sc):
        """map + filter 链式调用"""
        rdd = sc.parallelize([1, 2, 3, 4, 5], num_partitions=2)
        result = (
            rdd.map(lambda x: x * 3)
            .filter(lambda x: x > 6)
            .collect()
        )
        assert sorted(result) == [9, 12, 15]

    def test_map_filter_map_chain(self, sc):
        """多步链式调用"""
        rdd = sc.parallelize(list(range(1, 11)), num_partitions=3)
        result = (
            rdd.map(lambda x: x ** 2)       # 1,4,9,16,25,36,49,64,81,100
            .filter(lambda x: x > 20)       # 25,36,49,64,81,100
            .map(lambda x: x // 10)         # 2,3,4,6,8,10
            .collect()
        )
        assert sorted(result) == [2, 3, 4, 6, 8, 10]

    def test_flatmap_then_map(self, sc):
        """flatMap + map 链式调用"""
        rdd = sc.parallelize(["a b c", "d e"], num_partitions=2)
        result = (
            rdd.flat_map(lambda s: s.split(" "))
            .map(lambda w: w.upper())
            .collect()
        )
        assert sorted(result) == ["A", "B", "C", "D", "E"]
