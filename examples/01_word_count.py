"""
示例 1: Word Count — Spark 的 "Hello World"
============================================

这是 Spark 最经典的入门示例。
统计一个文本中每个单词出现的次数。

Spark 版本:
    sc.textFile("data.txt")
      .flatMap(lambda line: line.split(" "))
      .map(lambda word: (word, 1))
      .reduceByKey(lambda a, b: a + b)
      .collect()

执行计划分析:
    textFile → flatMap → map → reduceByKey → collect()
                                      ↑           ↑
                                  宽依赖     触发执行

    Stage 0: textFile → flatMap → map    (窄依赖，pipeline)
    Stage 1: reduceByKey                  (shuffle)
    collect: 触发执行
"""

import sys
import os

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from core.context import SparkContext


def word_count():
    print("=" * 60)
    print("📝 Word Count — Spark 的 Hello World")
    print("=" * 60)

    sc = SparkContext("local", "WordCount")

    # 模拟一个文档（真实场景用 sc.text_file("path")）
    document = [
        "hello world hello spark",
        "spark is awesome spark",
        "hello spark hello world",
        "world of spark world of data",
        "data is the new oil data data",
    ]

    print("\n--- Step 1: 创建 RDD ---")
    lines = sc.parallelize(document, num_partitions=2)
    print(f"lines RDD: {lines}")

    print("\n--- Step 2: flatMap — 每行拆成单词 (惰性, 未执行) ---")
    words = lines.flat_map(lambda line: line.split(" "))
    print(f"words RDD: {words}")

    print("\n--- Step 3: map — 变成 (word, 1) 对 (惰性, 未执行) ---")
    pairs = words.map(lambda word: (word, 1))
    print(f"pairs RDD: {pairs}")

    print("\n--- Step 4: reduceByKey — 按单词计数 (惰性, 未执行) ---")
    # ⚠️ 注意: 这一步需要 shuffle！
    # 所有相同的 word 会被发到同一个分区，然后累加
    counts = pairs.reduce_by_key(lambda a, b: a + b)
    print(f"counts RDD: {counts}")

    print("\n--- Step 5: collect — 触发实际计算! ---")
    # 到这里才真正执行整个 DAG
    result = counts.collect()

    print("\n📊 结果:")
    for word, count in sorted(result, key=lambda x: -x[1]):
        print(f"   {word:>10s}: {count}")

    print(f"\n💡 一共 {counts.count()} 个不同的单词")
    print(f"💡 总共 {words.count()} 个单词（含重复）")

    sc.stop()


if __name__ == "__main__":
    word_count()
