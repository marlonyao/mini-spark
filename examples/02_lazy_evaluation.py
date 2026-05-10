"""
示例 2: 惰性求值 & Lineage — Spark 的灵魂
==========================================

演示:
    1. Transformation 不会立即执行
    2. 只有 Action 触发计算
    3. RDD 之间的依赖关系（lineage）
"""

import sys
import os

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from core.context import SparkContext


def lazy_evaluation_demo():
    print("=" * 60)
    print("😴 惰性求值 & Lineage 演示")
    print("=" * 60)

    sc = SparkContext("local", "LazyEval")

    data = list(range(1, 21))  # [1, 2, 3, ..., 20]
    rdd = sc.parallelize(data, num_partitions=4)

    # ═══════════════════════════════════════
    # 以下操作全部是惰性的 — 不会执行任何计算
    # ═══════════════════════════════════════

    print("\n--- 构建转换链（全部惰性） ---")

    step1 = rdd.map(lambda x: x * 2)
    print(f"Step 1 (map x2):     {step1.__class__.__name__}")
    # 此时没有任何计算发生！

    step2 = step1.filter(lambda x: x > 10)
    print(f"Step 2 (filter >10): {step2.__class__.__name__}")
    # 还是没有计算！

    step3 = step2.map(lambda x: x ** 2)
    print(f"Step 3 (map x^2):    {step3.__class__.__name__}")
    # 还是没有！

    # ═══════════════════════════════════════
    # Action 触发计算
    # ═══════════════════════════════════════

    print("\n--- Action: take(5) 触发计算 ---")
    result = step3.take(5)
    print(f"结果: {result}")
    # 1*2=2 → 被过滤
    # 2*2=4 → 被过滤
    # 3*2=6 → 被过滤
    # 4*2=8 → 被过滤
    # 5*2=10 → 被过滤
    # 6*2=12 → 保留 → 12^2 = 144
    # 7*2=14 → 保留 → 14^2 = 196
    # ...

    print("\n--- Action: count() 触发计算 ---")
    total = step3.count()
    print(f"满足条件的元素个数: {total}")

    print("\n--- Action: reduce() 触发计算 ---")
    total_sum = step3.reduce(lambda a, b: a + b)
    print(f"元素总和: {total_sum}")

    print("\n💡 关键理解:")
    print("   1. map/filter/flatMap 只是'记账'，记录要做什么")
    print("   2. collect/count/reduce 才真正执行")
    print("   3. 好处: Spark 可以优化整个执行计划（合并操作、减少数据传输）")
    print("   4. 类比: SQL 查询优化器 — 先看完整的查询再决定怎么执行")

    sc.stop()


if __name__ == "__main__":
    lazy_evaluation_demo()
