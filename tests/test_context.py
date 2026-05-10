"""
测试 SparkContext
TDD Round 5: Spark 入口 — 创建 RDD、读取文件
"""
import pytest
import tempfile
import os
from core.context import SparkContext


@pytest.fixture
def sc():
    ctx = SparkContext("local", "TestApp")
    yield ctx
    ctx.stop()


class TestSparkContext:
    """SparkContext — Spark 应用程序入口"""

    def test_create_context(self):
        """应该能创建和关闭 context"""
        ctx = SparkContext("local[4]", "MyApp")
        assert ctx.master == "local[4]"
        assert ctx.app_name == "MyApp"
        ctx.stop()

    def test_parallelize_default_partitions(self, sc):
        """默认分区数应该是 4"""
        rdd = sc.parallelize([1, 2, 3])
        assert rdd.num_partitions == 4

    def test_parallelize_collect_roundtrip(self, sc):
        """parallelize + collect 应该得到原始数据"""
        data = [10, 20, 30, 40, 50]
        result = sc.parallelize(data, num_partitions=2).collect()
        assert sorted(result) == data

    def test_range_rdd(self, sc):
        """range 应该创建整数范围 RDD"""
        rdd = sc.range(5, num_partitions=2)
        assert sorted(rdd.collect()) == [0, 1, 2, 3, 4]

    def test_range_with_start_stop(self, sc):
        """range(start, stop) 应该正确"""
        rdd = sc.range(10, 15, num_partitions=2)
        assert sorted(rdd.collect()) == [10, 11, 12, 13, 14]

    def test_range_with_step(self, sc):
        """range(start, stop, step) 应该正确"""
        rdd = sc.range(0, 10, step=3, num_partitions=2)
        assert sorted(rdd.collect()) == [0, 3, 6, 9]


class TestTextFile:
    """textFile — 从文件创建 RDD"""

    def test_text_file_reads_lines(self, sc):
        """应该能读取文本文件的每一行"""
        with tempfile.NamedTemporaryFile(mode="w", suffix=".txt", delete=False) as f:
            f.write("hello world\n")
            f.write("spark mini\n")
            f.write("test line\n")
            f.flush()
            path = f.name

        try:
            rdd = sc.text_file(path, num_partitions=2)
            result = sorted(rdd.collect())
            assert result == ["hello world", "spark mini", "test line"]
        finally:
            os.unlink(path)

    def test_text_file_empty(self, sc):
        """空文件应该返回空 RDD"""
        with tempfile.NamedTemporaryFile(mode="w", suffix=".txt", delete=False) as f:
            path = f.name

        try:
            rdd = sc.text_file(path, num_partitions=2)
            assert rdd.collect() == []
        finally:
            os.unlink(path)

    def test_text_file_single_line(self, sc):
        """单行文件"""
        with tempfile.NamedTemporaryFile(mode="w", suffix=".txt", delete=False) as f:
            f.write("only one line")
            path = f.name

        try:
            rdd = sc.text_file(path)
            assert rdd.collect() == ["only one line"]
        finally:
            os.unlink(path)
