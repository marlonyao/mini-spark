"""
示例 4: 综合 — 学生成绩分析
============================

一个接近真实场景的例子，综合运用所有核心操作。
"""

import sys
import os
import random

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from core.context import SparkContext


def student_analysis():
    print("=" * 60)
    print("🎓 学生成绩分析 — 综合示例")
    print("=" * 60)

    sc = SparkContext("local", "StudentAnalysis")

    # 模拟数据: (学生名, 科目, 分数)
    records = []
    students = ["张三", "李四", "王五", "赵六", "孙七"]
    subjects = ["数学", "语文", "英语", "物理", "化学"]
    random.seed(42)

    for student in students:
        for subject in subjects:
            score = random.randint(50, 100)
            records.append((student, subject, score))

    print(f"\n生成 {len(records)} 条成绩记录")

    # ═══════════════════════════════════════
    # 1. 每个学生的平均分
    # ═══════════════════════════════════════
    print("\n--- 1. 学生平均分 ---")
    # (学生, 科目, 分数) → (学生, 分数) → reduceByKey 求和 → mapValues 算平均
    rdd = sc.parallelize(records, num_partitions=3)

    avg_scores = (
        rdd.map(lambda r: (r[0], r[2]))           # (学生, 分数)
        .reduce_by_key(lambda a, b: a + b)         # 求总分
        .map_values(lambda total: round(total / len(subjects), 1))  # 算平均
    )

    for student, avg in sorted(avg_scores.collect(), key=lambda x: -x[1]):
        print(f"   {student}: {avg}")

    # ═══════════════════════════════════════
    # 2. 每个科目的最高分
    # ═══════════════════════════════════════
    print("\n--- 2. 各科目最高分 ---")
    subject_max = (
        rdd.map(lambda r: (r[1], r[2]))            # (科目, 分数)
        .reduce_by_key(lambda a, b: max(a, b))     # 取最大值
    )

    for subject, max_score in sorted(subject_max.collect()):
        print(f"   {subject}: {max_score}")

    # ═══════════════════════════════════════
    # 3. 找出不及格(< 60)的记录
    # ═══════════════════════════════════════
    print("\n--- 3. 不及格记录 ---")
    failures = rdd.filter(lambda r: r[2] < 60)
    for record in sorted(failures.collect(), key=lambda x: x[2]):
        print(f"   {record[0]} - {record[1]}: {record[2]}")

    # ═══════════════════════════════════════
    # 4. 成绩排名（按总分降序）
    # ═══════════════════════════════════════
    print("\n--- 4. 总分排名 ---")
    ranking = (
        rdd.map(lambda r: (r[0], r[2]))
        .reduce_by_key(lambda a, b: a + b)
        .sort_by_key(ascending=False)  # 这里按key排序不太对，用 collect + sort
    )

    # 手动排序（真实 Spark 用 sortBy）
    total_scores = ranking.collect()
    for rank, (student, total) in enumerate(sorted(total_scores, key=lambda x: -x[1]), 1):
        print(f"   第{rank}名: {student} — 总分 {total}")

    # ═══════════════════════════════════════
    # 5. 统计信息
    # ═══════════════════════════════════════
    print(f"\n--- 5. 统计 ---")
    all_scores = rdd.map(lambda r: r[2])
    print(f"   总记录数: {all_scores.count()}")
    print(f"   最高分:   {all_scores.reduce(max)}")
    print(f"   最低分:   {all_scores.reduce(min)}")
    print(f"   总平均分: {round(all_scores.reduce(lambda a, b: a + b) / all_scores.count(), 1)}")

    # 不及格人数
    fail_count = rdd.filter(lambda r: r[2] < 60).count()
    print(f"   不及格人次: {fail_count}")

    sc.stop()


if __name__ == "__main__":
    student_analysis()
