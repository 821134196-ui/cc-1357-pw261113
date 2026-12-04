# pfdb — 支持时间分区与外键的本地库

`pfdb` 是一个**纯 Python 标准库、零第三方依赖**的嵌入式本地数据库，实现了：

- **时间分区表**：按时间列（`YYYY-MM` 月 / `YYYY-MM-DD` 日）自动切分分区目录；
- **外键与引用索引**：子表外键在事务内校验，引用边集中维护为独立索引；
- **可归档的旧分区**：归档时仍被**活跃表**引用的记录保留在本地 `retained` 区，
  无引用的记录迁入 `archive` 区；两种物理去向都通过**分区目录（catalog shards）路由**，
  对快照读取、点查、外键 JOIN 和重启后的迟到查询完全透明；
- **分区目录 / 引用索引 / 事务提交三者连通**：每次提交用
  `segment 文件 → journal（全量 after-image）→ commit.log 提交标记 → 原子换版
  catalog.json/refs.json` 的协议发布，崩溃后可重做恢复；
- **归档任务持久化与重启续跑**：每个分区的归档/对账都是独立事务并写入任务进度，
  进程被杀后重开即可幂等续跑；
- **两种归档做法的量化对比**：逐行迁移（pointwise） vs 保留少量旧分区（coarse），
  自动核对可见行签名与归档碎片指标。

运行环境：Python ≥ 3.10（开发与验证使用 3.11）。

---

## 1. 任务要求与实现对照

| 任务要求 | 实现位置 | 验证测试 |
|---|---|---|
| 时间分区 + 分区目录 | `pfdb/codec.py`（分区键推导）、`pfdb/engine.py`（分区/shard 目录）、`pfdb/snapshot.py`（按分区归并读取） | `tests/test_01_basics.py` |
| 外键、引用索引 | `pfdb/refs.py`（边索引）、`pfdb/engine.py::plan_mutations`（FK 校验 + 边的增删改，与行变更同一提交） | `tests/test_02_foreign_keys.py` |
| 归档时被活跃表引用的记录留下、其余移动 | `pfdb/archive.py` 的 `pointwise` 策略：按 `RefIndex.referenced_pk_keys(active_tables)` 逐行拆分 retained/archive shard | `tests/test_04_archive_races.py` |
| 迁移去向对快照读取透明 | catalog 的 `shards` 路由 + 不可变 `catalogs/catalog-<tx>.json` 版本镜像 + 不可变 JSONL 段；`Snapshot` 绑定版本 | `tests/test_07_late_queries.py`、`test_02` 中 `test_fk_resolves_through_archive_routing` |
| 分区目录、引用索引、事务提交连通 | `pfdb/engine.py::Database._commit`（journal + commit marker + 原子 rename 发布）、`pfdb/store.py`（fsync/锁） | `tests/test_03_txn_snapshot_recovery.py` |
| 归档期间追加/移除引用 | `ArchiveHooks.after_archived` 在分区批次提交后、对账前插入引用变更；`reconcile` 按最新索引收敛位置 | `tests/test_04_archive_races.py`（含确定性锚点断言） |
| 任务重启 | 任务状态（含每分区 phase）持久化在 catalog；`resume_archive` 续跑；提交窗口崩溃恢复 | `tests/test_05_archive_restart.py`（进程内故障注入）、`tests/test_06_restart_subprocess.py`（子进程 `os._exit(7)` 真杀） |
| 迟到查询 | 归档前快照归档后仍可读、归档中途快照全局一致、归档后重开的新快照路由全部 shard | `tests/test_07_late_queries.py` |
| 对比逐行迁移与保留少量旧分区，核对可见行与归档碎片 | `pfdb/compare.py`、`scripts/run_comparison.py`、`reports/COMPARISON.md`、`reports/comparison.json` | `tests/test_08_strategy_compare.py` |
| 并发写入不丢更新 | 进程内 `RLock` + 跨进程 `flock`，每提交重载 catalog | `tests/test_09_concurrency.py` |

---

## 2. 磁盘布局

```
<root>/
├── LOCK                         # fcntl.flock 跨进程互斥锁
├── catalog.json                 # 当前分区目录：表定义、分区→shards 路由、FK、归档任务状态
├── refs.json                    # 当前外键引用索引（全量镜像）
├── commit.log                   # 仅追加的提交标记 {"txid": N, ...}（提交点）
├── catalogs/catalog-<tx>.json  # 每个已提交版本的不可变 catalog 镜像（快照钉住）
├── refs/refs-<tx>.json          # 每个版本的不可变引用索引镜像
├── journal/<tx>.json            # 事务日志：catalog/refs 全量 after-image + 文件清单
├── data/
│   ├── comments/regular/seg-tx*.jsonl        # 普通表的不可变段
│   └── events/
│       ├── partitions/2026-01/seg-tx*.jsonl # 热分区原始段（旧版本快照仍引用）
│       ├── partitions/2026-02/...
│       └── _retained/2026-01/ret-tx*.jsonl  # pointwise：仍被引用、留在本地的行
└── archive/<archive_name>/events/<pid>/
    └── arc-tx*.jsonl            # 被迁出的行（pointwise 重写 / coarse 整束复制）
```

段文件是 JSONL，每行一条记录：

```json
{"op": "put", "pk": 42, "row": {"id": 42, "ts": "2026-01-15T18:00:00", "label": "event-42"}, "tx": 6}
{"op": "del", "pk": 7, "tx": 9}
```

读路径把一个分区所有 `shards[].files` 的记录按主键做 last-write-wins
（`tx` 与文件内顺序决定胜负），tombstone 删除。**归档从不原地改写段**：
它写出新的 retained/archive 基段，再在同一个提交里把 catalog 分区视图整体
切换到新 shard 列表；旧段与旧 catalog 版本保留，因此旧快照继续可用。

catalog 中一个已归档分区的视图形如：

```json
"2026-01": {
  "state": "archived-pointwise",
  "strategy": "pointwise",
  "archived_tx": 6,
  "shards": [
    {"role": "retained", "dir": "data/events/_retained/2026-01",
     "files": ["data/events/_retained/2026-01/ret-tx0000000006-0.jsonl"], "rows": 78},
    {"role": "archive", "dir": "archive/cmp/events/2026-01",
     "files": ["archive/cmp/events/2026-01/arc-tx0000000006-0.jsonl"], "rows": 122}
  ]
}
```

查询方只认这个逻辑视图，不关心行在热目录、retained 还是 archive。

---

## 3. 事务提交与崩溃恢复

每次写事务（自动提交或 `with db.transaction()`）在全局锁内执行：

1. 从磁盘重载最新 `catalog.json` / `refs.json`（多句柄、多进程安全）；
2. planner 做 schema/PK/FK 校验，计算 `catalog2`、`refs2` 与段文件；
3. 段文件以 `seg-tx<N>-<i>.jsonl` 唯一命名**原子落盘**（temp + fsync + rename），
   此时尚未被 catalog 引用，崩溃只会留下孤儿文件；
4. 写 `journal/<N>.json`（含两个全量 after-image）；
5. 向 `commit.log` 追加 `{"txid": N}` 并 `fsync` —— **原子提交点**；
6. 写不可变 `catalogs/catalog-<N>.json`，原子替换 `catalog.json`、`refs.json`，
   fsync 目录。

打开数据库时 `Database.open` 自动恢复：扫描 `commit.log`，对所有有提交标记但
catalog 版本未到的 txid，用 journal 里的 after-image 重新安装（幂等）。
提交标记之前崩溃的事务一律不可见，其 txid 可被后续事务复用。测试用故障钩子
`db.faults["after_commit_marker" | "after_journal" | "after_catalog_install"]`
精确注入三个崩溃窗口；另有子进程 `os._exit(7)` 的真实杀进程测试。

并发控制：进程内每个 root 一把 `threading.RLock`（可重入、串行化提交），
进程间用 `root/LOCK` 上的 `fcntl.flock(LOCK_EX)`；读快照不持写锁，且 catalog
字典发布后不可变（planner 一律 `deepcopy`）。

---

## 4. 外键与引用索引

`RefIndex` 的结构是 `edges[ref_table][canonical(ref_pk)] -> [edge, ...]`，
每条边记录 `{src_table, src_pk, col, ref_pk}`。它**只记录引用关系，不记录父行
物理位置**——这正是归档迁移对 FK 透明的关键：

- 插入/更新子表行时，在同一事务内校验父行存在（通过当前快照的 shard 路由，
  所以父行在 archive 里也能通过），并增/改边；
- 删除父行时默认 `on_delete="restrict"`，存在边即抛 `IntegrityViolation`；
  支持 `cascade`（在同一事务内展开删除子行及其边）；
- 删除子行、更新 FK 列会在同一提交里移除/迁移边；
- 归档判定只统计来自**活跃表**（`active_ref_tables`，默认取所有声明了指向该表
  FK 的子表）的边。

---

## 5. 归档任务：两种策略

`ArchiveConfig` 指定 `task_id / ref_table / strategy / partitions|cutoff /
active_ref_tables / archive_name / keep_partitions / segment_rows / reconcile`。
任务状态（配置、分区顺序、每分区 `phase` 与计数）持久化在
`catalog["archive_tasks"][task_id]`，每个分区的状态切换与分区视图切换、
引用无关的 catalog 更新在**同一个事务**里提交。

### 5.1 `pointwise`（逐行迁移，本分支的主交付）

对每个候选分区，在一个事务内：

1. 经快照读出该分区当前全部逻辑行（已归并所有历史段）；
2. 取活跃表引用的 PK 集合，逐行判定 `retained` / `archive`；
3. 被引用行重写为 `data/<table>/_retained/<pid>/ret-tx<N>-*.jsonl`，
   未引用行重写为 `archive/<name>/<table>/<pid>/arc-tx<N>-*.jsonl`
   （按 `segment_rows` 分文件）；
4. 原子替换该分区 catalog 视图并把任务进度置为 `archived`。

随后触发 `ArchiveHooks.after_archived(db, task, pid, stats)`——测试在这里
追加/删除引用，或直接抛 `SimulatedCrash` / `os._exit`。

**对账（reconcile）**：钩子之后再开一个事务，用最新引用索引重算每个 PK 的
期望角色，与当前 shard 角色比对；有漂移就用最新行集重写两个基段并换版，
无漂移则只把进度置为 `reconciled`（不产生新碎片）。因此归档期间引用的
增/删最终收敛到强不变量：

> 归档窗口内每行的物理 shard 角色（`retained`/`archive`）
> 当且仅当它在结束时仍被某个活跃表引用。

### 5.2 `coarse`（保留少量旧分区，对比基线）

候选分区按时间排序，最新的 `keep_partitions` 个**整体原样保留**为保留窗口
（catalog 标记 `retention_window`，不动文件）；其余更旧的分区把整组段文件
**原样复制**到 `archive/<name>/<table>/<pid>/`（保留原段文件名与分组，不做
逐行拆分/重写），catalog 把视图角色改为 `archive`。它用更粗的粒度换取更少、
更大的归档文件和更低的迁移重写成本；被迁入归档的行依然通过透明路由可查、
可被 FK 引用。

### 5.3 重启续跑

`resume_archive(db, task_id, hooks=None)` 从 catalog 读回配置与进度：

- 无进度 / `pending`：执行该分区归档（coarse 则决定保留或搬迁）；
- pointwise 停在 `archived`：只补 reconcile；
- 已 `reconciled` / coarse 已 `moved`/`kept-window`：跳过；
- 任务 `completed` 后再调用是纯 no-op（不产生新 txid）。

---

## 6. 快速使用

```python
from pfdb import Database, ArchiveConfig, ArchiveHooks, archive, resume_archive

# 1) 建库：时间分区父表 + 活跃子表外键
db = Database.create("/tmp/my-db")
db.create_table(
    "events",
    [{"name": "id", "type": "int"},
     {"name": "ts", "type": "ts"},
     {"name": "label", "type": "text"}],
    primary_key="id", partition_key="ts", granularity="month",
)
db.create_table(
    "comments",
    [{"name": "id", "type": "int"},
     {"name": "event_id", "type": "int"},
     {"name": "body", "type": "text"}],
    primary_key="id",
    foreign_keys=[{"name": "fk_event", "table": "comments",
                   "column": "event_id", "ref_table": "events"}],
)

# 2) 写入（自动提交）或多语句事务
db.insert_many("events", [
    {"id": 1, "ts": "2026-01-05T10:00:00", "label": "old"},
    {"id": 2, "ts": "2026-06-05T10:00:00", "label": "new"},
])
with db.transaction() as txn:
    txn.insert("comments", {"id": 1, "event_id": 1, "body": "ref"})

# 3) 快照读取（归档前后都可持有）
snap = db.snapshot()
snap.scan("events", partition="2026-01")
snap.join("comments", "event_id", "events")

# 4) 逐行归档旧分区；钩子可在批次间改引用 / 注入崩溃
cfg = ArchiveConfig(task_id="archive-jan-mar", ref_table="events",
                    strategy="pointwise", cutoff="2026-03",
                    active_ref_tables=["comments"], archive_name="main")
report = archive(db, cfg)

# 进程重启后：
db2 = Database.open("/tmp/my-db")
report = resume_archive(db2, "archive-jan-mar")
```

---

## 7. 运行测试与对比

```bash
# 全部 40 个测试（标准库 unittest；也可用 pytest）
bash scripts/run_tests.sh
# 或： python3 -m unittest discover -s tests -p 'test_*.py' -v
# 或： python3 -m pytest tests/ -q

# 生成两种策略的对比报告（reports/comparison.json + reports/COMPARISON.md）
python3 scripts/run_comparison.py

# 子进程真杀重启驱动（被 test_06 自动调用，也可手动跑）
python3 scripts/restart_driver.py seed   /tmp/rdb   # 经 PFDB_CRASH_PID 指定崩溃分区
python3 scripts/restart_driver.py resume /tmp/rdb
python3 scripts/restart_driver.py verify /tmp/rdb
```

测试文件：

| 文件 | 覆盖 |
|---|---|
| `tests/test_01_basics.py` | 分区路由、日/月粒度、CRUD、PK 约束、分区键变更搬迁、重开持久化 |
| `tests/test_02_foreign_keys.py` | FK 校验、事务原子性、restrict/cascade 语义、边随更新迁移、归档后 FK 透明 |
| `tests/test_03_txn_snapshot_recovery.py` | 事务提交、快照隔离、三个崩溃窗口的恢复/回滚 |
| `tests/test_04_archive_races.py` | 归档中加/删引用的确定性交错、reconcile 收敛不变量、关闭对账的漂移透明性、反复 toggle |
| `tests/test_05_archive_restart.py` | 进程内崩溃后续跑、提交标记窗口崩溃恢复、幂等 resume |
| `tests/test_06_restart_subprocess.py` | 子进程 `os._exit(7)` 真杀 → 新进程 resume → verify |
| `tests/test_07_late_queries.py` | 归档前/归档中/归档后快照、重开迟到查询、子表快照隔离 |
| `tests/test_08_strategy_compare.py` | 对比 harness 的可见行等价性与权衡指标断言、确定性 |
| `tests/test_09_concurrency.py` | 8 线程 200 并发提交无丢失、版本号连续、重开一致 |

---

## 8. 对比结果（固定种子 20261205，详见 `reports/COMPARISON.md`）

同一确定性数据集：`events` 6 个月度分区 × 200 = **1200 行**；
`comments` **480** 行外键；归档窗口 2026-01～03 共 **600** 行，
其中 **242** 行被活跃表引用。

| 指标 | 逐行迁移 pointwise | 保留少量旧分区 coarse（保留 2 个最新旧分区） |
|---|---:|---:|
| 归档后全表可见行数 | 1200 ✅ | 1200 ✅ |
| 行集签名 / 分区签名 / 重开一致 | 全部一致 ✅ | 全部一致 ✅ |
| 480 条 FK JOIN 全部解析 | ✅ | ✅ |
| 归档前快照归档后仍可读 | ✅ | ✅ |
| 本地保留行数 | **242**（仅被引用行） | 400（2026-02+03 整分区） |
| 迁入归档行数 | 358 | 200（仅 2026-01 整束） |
| 归档当前视图段文件数 | 3（每月 1 个拆分基段，117–122 行/文件） | **1**（200 行整束） |
| 归档目录物理文件 / 字节 | 3 / 42,186 B | 1 / 23,256 B |
| 碎片指数（活文件/理想文件） | 1.5 | **1.0** |

**核对结论**：

1. **可见行**：两种做法下逻辑行集与原始数据 SHA-256 签名完全一致，
   每个分区行数/签名一致，FK JOIN 与点查无缺失，归档前快照在归档和重启后
   仍读到原始热分区——迁移去向对快照读取透明。
2. **归档碎片**：逐行迁移以分区为单位拆出 retained+archive 两类基段，
   归档碎片略多（3 个中等文件、碎片指数 1.5），但本地足迹最小（242 行），
   且能正确处理归档期间引用的增删并收敛；粗粒度保留 2 个旧分区只搬迁最旧
   一个分区束，归档只有 1 个 200 行的规整大文件、碎片最少，但本地多留
   158 行无引用数据，且不做逐行引用对账（归档行仍可透明访问）。

---

## 9. 设计边界

- 面向**本地单库、单写者**场景：写事务经锁串行化（同进程线程 + 跨进程 flock），
  适合嵌入式库与归档任务；不提供网络服务与多主复制。
- 段为不可变 JSONL + 主键 LWW 归并，未实现后台 compaction；为支撑旧快照，
  被历史 catalog 版本引用的旧段不会自动删除（归档重写产生的前代基段同理）。
  测试与对比的数据规模下文件数与体量都很小；如需回收，可后续增加
  “无任何 catalog 版本/快照引用” 的 GC（当前崩溃产生的未提交孤儿文件本就
  不被任何 catalog 引用）。
- 所有持久化格式均为人类可读 JSON / JSONL，便于审计归档碎片与引用边。
