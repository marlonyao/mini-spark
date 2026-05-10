"""
示例 3: 窄依赖 vs 宽依赖 & Shuffle
====================================

演示 Spark 中最重要的概念:
    - 窄依赖 (Narrow Dependency): 1:1 分区映射，不需要 shuffle
    - 宽依赖 (Wide/Shuffle Dependency): 需要 shuffle 数据

理解这个区别就理解了 Spark 的 Stage 划分。
"""

import sys
import os

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from core.context import SparkContext


def dependency_demo():
    print("=" * 60)
    print("🔗 窄依赖 vs 宽依赖")
    print("=" * 60)

    sc = SparkContext("local", "Dependency")

    # ═══════════════════════════════════════
    # 窄依赖演示
    # ═══════════════════════════════════════
    print("\n--- 窄依赖操作 ---")
    data = [(f"user_{i}", i * 10) for i in range(20)]
    rdd = sc.parallelize(data, num_partitions=4)

    # map: 每个元素独立变换 → 窄依赖
    mapped = rdd.map(lambda kv: (kv[0], kv[1] * 2))
    print(f"map 后: {mapped.collect()[:5]}...")

    # filter: 每个元素独立判断 → 窄依赖
    filtered = rdd.filter(lambda kv: kv[1] > 50)
    print(f"filter 后 (>50): {filtered.collect()}")

    # mapValues: 只改 value → 窄依赖
    val_doubled = rdd.map_values(lambda v: v + 100)
    print(f"mapValues 后: {val_doubled.collect()[:5]}...")

    print("\n💡 窄依赖特点:")
    print("   - 每个分区独立处理，不需要和其他分区交互")
    print("   - 可以 pipeline 执行（在同一个 Task 中链式处理）")
    print("   - 不需要网络传输")

    # ═══════════════════════════════════════
    # 宽依赖演示 (Shuffle)
    # ═══════════════════════════════════════
    print("\n--- 宽依赖操作 (需要 Shuffle) ---")

    sales_data = [
        ("北京", 100), ("上海", 200), ("北京", 150),
        ("广州", 180), ("上海", 120), ("北京", 80),
        ("广州", 220), ("上海", 300), ("广州", 90),
    ]
    sales_rdd = sc.parallelize(sales_data, num_partitions=3)

    # reduceByKey: 需要把相同城市的数据汇集到一起 → shuffle!
    print(f"\n原始数据: {sales_data}")
    print("\n各城市总销售额:")
    city_sales = sales_rdd.reduce_by_key(lambda a, b: a + b)
    for city, total in city_sales.collect():
        print(f"   {city}: {total}")

    # ═══════════════════════════════════════
    # 完整的 DAG 演示
    # ═══════════════════════════════════════
    print("\n--- 完整 DAG 示例 ---")
    print("销售数据 → map(加税) → filter(>150) → reduceByKey → collect")
    print("  [窄依赖]    [窄依赖]    [宽依赖(shuffle)]  [action]")

    taxed = sales_rdd.map(lambda kv: (kv[0], int(kv[1] * 1.13)))  # 加13%税
    big_sales = taxed.filter(lambda kv: kv[1] > 150)
    city_totals = big_sales.reduce_by_key(lambda a, b: a + b)
    result = city_totals.collect()

    print(f"\n含税销售额 >150 的城市汇总:")
    for city, total in sorted(result, key=lambda x: -x[1]):
        print(f"   {city}: {total}")

    print("\n💡 Stage 划分（真实 Spark）:")
    print("   Stage 0: parallelize → map → filter  (窄依赖，pipeline)")
    print("   Stage 1: reduceByKey                  (shuffle 边界)")
    print("   Stage 间的分界线就是 shuffle!")

    sc.stop()


if __name__ == "__main__":
    dependency_demo()
