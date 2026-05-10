# mini-spark 🚀

> 造一个迷你 Spark 来学习 Spark

一个简化版的 Apache Spark 实现，用约 500 行 Python 代码覆盖 Spark 的核心概念。

## 为什么造轮子？

> "What I cannot create, I do not understand." — Richard Feynman

通过亲手实现，你将真正理解：
- **RDD** 为什么是"弹性"的？弹性在哪里？
- **惰性求值** 到底懒在哪？有什么好处？
- **Shuffle** 为什么是性能杀手？
- **窄依赖 vs 宽依赖** 为什么决定了 Stage 划分？

## 核心概念对应

| 真实 Spark | mini-spark | 文件 |
|-----------|-----------|------|
| RDD | `RDD` 基类 + 6 个子类 | `core/rdd.py` |
| Partition | `Partition` | `core/partition.py` |
| Partitioner | `Partitioner` | `core/partition.py` |
| Shuffle | `ShuffleManager` | `core/shuffle.py` |
| SparkContext | `SparkContext` | `core/context.py` |
| DAGScheduler | 简化为递归计算 | `core/rdd.py` |

## 架构图

```
                    SparkContext
                        │
                   parallelize()
                   text_file()
                   range()
                        │
                        ▼
    ┌───────────────────────────────────────┐
    │              RDD (抽象基类)              │
    │                                       │
    │  Transformation (惰性):                │
    │    map()  → MappedRDD                 │
    │    filter() → FilteredRDD             │
    │    flatMap() → FlatMappedRDD          │
    │    reduceByKey() → ShuffledRDD  ← 宽依赖│
    │    groupByKey() → ShuffledRDD   ← 宽依赖│
    │    distinct() / union()               │
    │                                       │
    │  Action (触发计算):                    │
    │    collect() count() take()           │
    │    reduce() foreach() first()         │
    └───────────────────────────────────────┘
                        │
            ┌───────────┼───────────┐
            ▼           ▼           ▼
        Partition   Partition   Partition
          [0]          [1]          [2]
```

## 快速开始

```bash
# 运行所有测试（TDD 产出，59 个测试）
uv run pytest tests/ -v

# 运行示例
uv run python examples/01_word_count.py
uv run python examples/02_lazy_evaluation.py
uv run python examples/03_dependency.py
uv run python examples/04_student_analysis.py
```

## TDD 开发记录

本项目严格遵循 TDD（测试驱动开发）流程：**红 → 绿 → 重构**

| Round | 模块 | 测试数 | Git Commit |
|-------|------|-------|------------|
| 1 | Partition & Partitioner | 8 | `test: Partition & Partitioner 单元测试` |
| 2 | ShuffleManager | 7 | `test: ShuffleManager 单元测试` |
| 3 | RDD 窄依赖转换 | 16 | `test: RDD 窄依赖转换测试` |
| 4 | RDD Shuffle + Action | 19 | `test: RDD Shuffle + Action 测试` |
| 5 | SparkContext | 9 | `test: SparkContext 单元测试` |
| **总计** | | **59** | |

## 代码导读

建议按以下顺序阅读（也是 TDD 开发顺序）：

1. **`core/partition.py`** (~60行) — 分区是 Spark 并行的基本单位
2. **`core/shuffle.py`** (~80行) — Shuffle 是 Spark 性能的关键
3. **`core/rdd.py`** (~350行) — RDD 是 Spark 的灵魂
   - 先看基类的 transformation / action 方法
   - 再看具体子类（ParallelCollectionRDD → MappedRDD → ShuffledRDD）
4. **`core/context.py`** (~100行) — 入口和 API

每个文件都有详细注释，解释真实 Spark 中对应的设计和优化。

## Spark 核心知识点

### 1. 惰性求值 (Lazy Evaluation)
- `map()`, `filter()`, `flatMap()` 只是"记账"
- 直到 `collect()`, `count()` 等 action 才执行
- 好处：Spark 可以优化整个执行计划

### 2. 窄依赖 vs 宽依赖
- **窄依赖**：每个分区独立处理（map, filter）→ 可 pipeline
- **宽依赖**：需要 shuffle（reduceByKey, groupByKey）→ Stage 边界
- 理解这个就理解了 Spark 的 DAG 调度

### 3. Shuffle
- 最昂贵的操作：磁盘 I/O + 网络传输 + 序列化
- `reduceByKey` vs `groupByKey`：前者有 map-side combine，性能更好
- Shuffle 边界 = Stage 边界

### 4. Lineage（血统）
- 每个 RDD 记住自己是怎么来的
- 分区丢失时可以沿 lineage 链重算
- 这就是 "Resilient" 的含义

## 项目结构

```
mini-spark/
├── core/
│   ├── __init__.py          # 模块说明
│   ├── partition.py         # 分区 + 分区器
│   ├── shuffle.py           # Shuffle 管理
│   ├── rdd.py               # RDD 核心（~350行，最核心的文件）
│   └── context.py           # SparkContext 入口
├── tests/
│   ├── test_partition.py
│   ├── test_shuffle.py
│   ├── test_rdd_transformations.py
│   ├── test_rdd_actions.py
│   └── test_context.py
├── examples/
│   ├── 01_word_count.py     # Spark 的 Hello World
│   ├── 02_lazy_evaluation.py # 惰性求值演示
│   ├── 03_dependency.py     # 窄依赖 vs 宽依赖
│   └── 04_student_analysis.py # 综合示例
├── pyproject.toml
└── README.md
```

## 与真实 Spark 的差异

| 方面 | 真实 Spark | mini-spark |
|------|-----------|-----------|
| 分布式 | 多节点集群 | 单机内存 |
| 序列化 | Java/Kryo 序列化 | Python 对象 |
| 磁盘溢写 | spill to disk | 全内存 |
| DAG 调度 | DAGScheduler 划分 Stage | 递归计算 |
| 延迟调度 | delay scheduling | 无 |
| 内存管理 | Tungsten off-heap | Python GC |
| 多语言 | Scala/Java/Python/R | Python |

## License

MIT — 学习用，玩得开心 🎉
