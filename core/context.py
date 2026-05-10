"""
SparkContext — Spark 的入口
============================

SparkContext 是一切 Spark 操作的起点:
    - 在真实 Spark 中，它是 Driver 程序与集群的桥梁
    - 负责: 创建 RDD、广播变量、累加器、调度任务
    - 一个 JVM 中只能有一个活跃的 SparkContext

真实 Spark 的启动流程:
    1. new SparkContext(conf)
    2. 创建 SparkEnv（序列化器、RPC、内存管理、块管理器）
    3. 创建 DAGScheduler（构建执行计划）
    4. 创建 TaskScheduler（分配任务到 Executor）
    5. 启动 Executor（在工作节点上运行任务）
    6. 连接集群管理器（Standalone / YARN / Mesos / K8s）

我们的简化:
    - 单机执行，不连接集群
    - 保留核心 API: parallelize, textFile 等
"""

from typing import TypeVar, List, Optional
from core.rdd import RDD, ParallelCollectionRDD
from core.partition import Partition

T = TypeVar("T")


class SparkContext:
    """
    Spark 上下文 — Spark 应用程序的入口

    使用方式:
        sc = SparkContext("local", "MyApp")
        rdd = sc.parallelize([1, 2, 3, 4, 5])
        result = rdd.map(lambda x: x * 2).collect()
        # [2, 4, 6, 8, 10]
    """

    def __init__(self, master: str = "local", app_name: str = "mini-spark"):
        """
        Args:
            master:   集群 URL
                      - "local"     → 单线程
                      - "local[4]"  → 4 线程
                      - "spark://..." → Standalone 集群
                      - "yarn"       → YARN 集群

                      在我们的简化版中，这个参数仅用于展示

            app_name: 应用名称，显示在 Spark UI 上
        """
        self.master = master
        self.app_name = app_name
        self._default_parallelism = 4

        print(f"🏠 mini-spark context initialized")
        print(f"   Master: {master}")
        print(f"   App:    {app_name}")

    def parallelize(self, data: List[T], num_partitions: int = 4) -> RDD[T]:
        """
        将本地集合转为分布式 RDD

        真实 Spark 中:
            - 数据被切分成 numSlices 个分区
            - 分区策略: 按索引范围均分
            - 每个 slice 独立处理，实现并行

        这是最简单的创建 RDD 的方式，适合测试和调试。
        生产中更多用 textFile / kafka 等从外部数据源读取。

        Args:
            data:            本地集合
            num_partitions:  分区数（真实 Spark 叫 numSlices）

        Returns:
            ParallelCollectionRDD
        """
        print(f"📦 parallelize: {len(data)} items → {num_partitions} partitions")
        return ParallelCollectionRDD(self, data, num_partitions)

    def text_file(self, path: str, num_partitions: int = 4) -> RDD[str]:
        """
        从文本文件创建 RDD

        真实 Spark 中:
            - 支持: 本地文件、HDFS、S3、GCS 等
            - 每个文件块(HDFS block ≈ 128MB) → 一个分区
            - 底层用 Hadoop InputFormat 读取
            - 数据是懒加载的，compute() 时才真正读取

        我们的简化:
            - 只支持本地文件
            - 立即读取（不是懒加载）
            - 按行数均分到各分区
        """
        print(f"📂 textFile: {path}")
        with open(path, "r", encoding="utf-8") as f:
            lines = f.read().splitlines()
        return ParallelCollectionRDD(self, lines, num_partitions)

    def range(
        self, start: int, stop: Optional[int] = None, step: int = 1, num_partitions: int = 4
    ) -> RDD[int]:
        """
        创建一个整数范围的 RDD

        等价于 sc.parallelize(range(start, stop, step))
        """
        if stop is None:
            start, stop = 0, start
        data = list(range(start, stop, step))
        return self.parallelize(data, num_partitions)

    def stop(self):
        """
        关闭 SparkContext

        真实 Spark 中这会:
            - 停止所有 Executor
            - 释放集群资源
            - 关闭 Spark UI
        """
        print(f"👋 mini-spark context stopped")
