"""
mini-spark: 一个简化版的 Apache Spark 实现
==========================================

核心概念对应关系:
    真实 Spark              →  mini-spark
    ─────────────────────────────────────
    RDD                     →  RDD (core/rdd.py)
    Partition               →  Partition (core/partition.py)
    SparkContext            →  SparkContext (core/context.py)
    DAG Scheduler           →  简单的图执行 (core/rdd.py)
    Shuffle                 →  ShuffleManager (core/shuffle.py)
    Task / TaskSet          →  内嵌在 RDD.compute() 中
    BlockManager            →  省略（单机内存）

设计原则:
    1. 保持 API 尽量接近真实 Spark（让你学到的直接能用）
    2. 每个类都有详细注释，解释真实 Spark 中对应的设计
    3. 代码量尽量精简，突出核心逻辑
"""
