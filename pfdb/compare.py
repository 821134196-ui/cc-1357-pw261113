"""Compare the two archive approaches on an identical deterministic scenario.

For each strategy the harness:

1. builds the same seeded dataset in an isolated root;
2. pins a pre-archive snapshot and runs the archive;
3. verifies visible rows (pre-archive snapshot, post-archive snapshot and a
   freshly reopened database all agree with the original row set, and FK
   joins still resolve across retained/archive shards);
4. collects physical fragmentation / footprint metrics from the live catalog
   views and from the archive directory on disk;
5. writes ``comparison.json`` and a Chinese Markdown report.
"""

from __future__ import annotations

import json
import math
import shutil
from pathlib import Path
from typing import Any

from .archive import ArchiveConfig, archive
from .codec import canon_key, row_signature
from .engine import Database
from .scenarios import build_comparison_scenario
from .store import read_jsonl


# ---------------------------------------------------------------------------
# Metrics
# ---------------------------------------------------------------------------


def collect_metrics(db: Database, cfg: ArchiveConfig, pids: list[str]) -> dict[str, Any]:
    cat = db.current_catalog()
    tdef = cat["tables"][cfg.ref_table]
    pk_col = tdef["primary_key"]

    metrics: dict[str, Any] = {
        "strategy": cfg.strategy,
        "task_id": cfg.task_id,
        "candidate_partitions": pids,
        "by_partition": {},
        "retained_rows": 0,
        "retained_files": 0,
        "archive_rows": 0,
        "archive_live_files": 0,
        "hot_window_rows": 0,
        "hot_window_files": 0,
        "archive_records_per_file": [],
        "retained_records_per_file": [],
    }

    for pid in pids:
        pv = tdef["partitions"][pid]
        pm: dict[str, Any] = {"state": pv.get("state"), "shards": []}
        for shard in pv.get("shards", []):
            role = shard.get("role")
            file_infos = []
            shard_records = 0
            for rel in shard.get("files", []):
                recs = read_jsonl(db.root / rel)
                shard_records += len(recs)
                file_infos.append({"file": Path(rel).name, "records": len(recs)})
                if role == "archive":
                    metrics["archive_records_per_file"].append(len(recs))
                elif role == "retained":
                    metrics["retained_records_per_file"].append(len(recs))
            pm["shards"].append(
                {
                    "role": role,
                    "dir": shard.get("dir"),
                    "file_count": len(shard.get("files", [])),
                    "records": shard_records,
                    "files": file_infos,
                }
            )
            if role == "retained":
                metrics["retained_rows"] += shard_records
                metrics["retained_files"] += len(shard.get("files", []))
            elif role == "archive":
                metrics["archive_rows"] += shard_records
                metrics["archive_live_files"] += len(shard.get("files", []))
            elif role == "hot":
                metrics["hot_window_rows"] += shard_records
                metrics["hot_window_files"] += len(shard.get("files", []))
        metrics["by_partition"][pid] = pm

    lines = metrics["archive_records_per_file"]
    if lines:
        metrics["archive_rows_per_file_stats"] = {
            "min": min(lines),
            "avg": round(sum(lines) / len(lines), 2),
            "max": max(lines),
            "tiny_files_lt20_rows": sum(1 for n in lines if n < 20),
        }
    else:
        metrics["archive_rows_per_file_stats"] = {
            "min": 0, "avg": 0, "max": 0, "tiny_files_lt20_rows": 0
        }

    # Physical files actually present under the archive area (includes any
    # superseded fragments left by reconciliation rewrites / retries).
    arc_root = db.root / "archive" / cfg.archive_name
    phys_files = sorted(p for p in arc_root.rglob("*.jsonl") if p.is_file()) if arc_root.exists() else []
    metrics["archive_physical_files_on_disk"] = len(phys_files)
    metrics["archive_physical_bytes"] = sum(p.stat().st_size for p in phys_files)
    metrics["archive_physical_rows_on_disk"] = sum(len(read_jsonl(p)) for p in phys_files)

    ret_root = db.root / "data" / cfg.ref_table / "_retained"
    ret_phys = sorted(p for p in ret_root.rglob("*.jsonl") if p.is_file()) if ret_root.exists() else []
    metrics["retained_physical_files_on_disk"] = len(ret_phys)
    metrics["retained_physical_bytes"] = sum(p.stat().st_size for p in ret_phys)

    target = max(1, cfg.segment_rows)
    ideal_files = math.ceil(metrics["archive_rows"] / target) if metrics["archive_rows"] else 0
    metrics["fragmentation_index"] = (
        round(metrics["archive_live_files"] / ideal_files, 3) if ideal_files else 0.0
    )
    metrics["small_file_ratio"] = (
        round(
            metrics["archive_rows_per_file_stats"]["tiny_files_lt20_rows"]
            / max(1, metrics["archive_live_files"]),
            3,
        )
    )
    return metrics


# ---------------------------------------------------------------------------
# Visibility verification
# ---------------------------------------------------------------------------


def verify_visibility(db: Database, expected_events: list[dict[str, Any]],
                      expected_by_pid: dict[str, list[dict[str, Any]]],
                      archive_pids: list[str]) -> dict[str, Any]:
    checks: dict[str, Any] = {}
    expected_sig = row_signature(expected_events)

    snap_after = db.snapshot()
    after_rows = snap_after.scan("events")
    checks["post_archive_signature_match"] = row_signature(after_rows) == expected_sig
    checks["post_archive_count"] = len(after_rows)

    db2 = Database.open(db.root)
    snap_reopen = db2.snapshot()
    reopen_rows = snap_reopen.scan("events")
    checks["reopen_signature_match"] = row_signature(reopen_rows) == expected_sig
    checks["reopen_count"] = len(reopen_rows)

    per_pid = {}
    pid_ok = True
    for pid, expected_rows in expected_by_pid.items():
        got = snap_reopen.scan("events", partition=pid)
        ok = row_signature(got) == row_signature(expected_rows)
        pid_ok = pid_ok and ok
        per_pid[pid] = {"expected": len(expected_rows), "actual": len(got), "match": ok}
    checks["per_partition_match"] = pid_ok
    checks["per_partition"] = per_pid

    comments = snap_reopen.scan("comments")
    joined = snap_reopen.join("comments", "event_id", "events", "id")
    checks["comment_count"] = len(comments)
    checks["fk_join_count"] = len(joined)
    checks["fk_join_all_resolved"] = len(joined) == len(comments)

    # Every archived-window row is reachable by point lookup through routing.
    missing = []
    for pid in archive_pids:
        for r in expected_by_pid[pid]:
            if snap_reopen.get("events", r["id"]) is None:
                missing.append(r["id"])
    checks["point_lookup_missing"] = missing
    checks["all_visible"] = (
        checks["post_archive_signature_match"]
        and checks["reopen_signature_match"]
        and pid_ok
        and checks["fk_join_all_resolved"]
        and not missing
    )
    return checks


# ---------------------------------------------------------------------------
# Comparison entry point
# ---------------------------------------------------------------------------


def _config_for(strategy: str) -> ArchiveConfig:
    if strategy == "pointwise":
        return ArchiveConfig(
            task_id="cmp-pointwise",
            ref_table="events",
            strategy="pointwise",
            cutoff="2026-03",
            active_ref_tables=["comments"],
            archive_name="cmp",
            segment_rows=256,
            reconcile=True,
        )
    return ArchiveConfig(
        task_id="cmp-coarse",
        ref_table="events",
        strategy="coarse",
        cutoff="2026-03",
        active_ref_tables=["comments"],
        archive_name="cmp",
        keep_partitions=2,  # keep Feb + Mar whole; only Jan is relocated
        segment_rows=256,
        reconcile=False,
    )


def build_and_compare(work_dir: str | Path, report_dir: str | Path | None = None,
                      seed: int = 20261205) -> dict[str, Any]:
    work_dir = Path(work_dir)
    work_dir.mkdir(parents=True, exist_ok=True)
    if report_dir is not None:
        report_dir = Path(report_dir)
        report_dir.mkdir(parents=True, exist_ok=True)

    strategies = ["pointwise", "coarse"]
    result: dict[str, Any] = {"seed": seed, "strategies": {}, "equivalence": {}}
    expected_signature = None
    expected_by_pid: dict[str, list[dict[str, Any]]] = {}
    expected_events: list[dict[str, Any]] | None = None

    for strategy in strategies:
        root = work_dir / f"db-{strategy}"
        if root.exists():
            shutil.rmtree(root)
        built = build_comparison_scenario(root, seed=seed)
        db: Database = built["db"]
        info = built["info"]
        pids = info["archive_pids"]

        # Pin a snapshot BEFORE archiving - this object must stay readable after.
        snap_before = db.snapshot()
        expected_events = snap_before.scan("events")
        expected_signature = row_signature(expected_events)
        expected_by_pid = {pid: snap_before.scan("events", partition=pid) for pid in pids}
        before_old_sig = row_signature(
            [r for pid in pids for r in expected_by_pid[pid]]
        )

        cfg = _config_for(strategy)
        report = archive(db, cfg)

        # The pre-archive snapshot must remain fully readable post-archive.
        before_snapshot_rows = snap_before.scan("events")
        before_snapshot_ok = row_signature(before_snapshot_rows) == expected_signature
        before_snapshot_old_ok = (
            row_signature([r for pid in pids for r in snap_before.scan("events", partition=pid)])
            == before_old_sig
        )

        visibility = verify_visibility(db, expected_events, expected_by_pid, pids)
        metrics = collect_metrics(db, cfg, pids)
        metrics["pre_archive_snapshot_still_readable"] = before_snapshot_ok
        metrics["pre_archive_snapshot_old_window_intact"] = before_snapshot_old_ok
        metrics["archive_report"] = report.to_dict()
        metrics["scenario"] = {
            "n_events": info["n_events"],
            "n_comments": info["n_comments"],
            "old_window_rows": info["old_window_rows"],
            "old_referenced_count": info["old_referenced_count"],
        }
        result["strategies"][strategy] = {
            "metrics": metrics,
            "visibility": visibility,
        }

    pw = result["strategies"]["pointwise"]["metrics"]
    co = result["strategies"]["coarse"]["metrics"]
    pw_vis = result["strategies"]["pointwise"]["visibility"]
    co_vis = result["strategies"]["coarse"]["visibility"]
    result["equivalence"] = {
        "expected_event_signature": expected_signature,
        "pointwise_visible_signature_match": pw_vis["reopen_signature_match"],
        "coarse_visible_signature_match": co_vis["reopen_signature_match"],
        "visible_row_sets_identical": bool(
            pw_vis["post_archive_signature_match"]
            and co_vis["post_archive_signature_match"]
            and pw_vis["reopen_signature_match"]
            and co_vis["reopen_signature_match"]
            and pw_vis["per_partition_match"]
            and co_vis["per_partition_match"]
            and pw_vis["fk_join_all_resolved"]
            and co_vis["fk_join_all_resolved"]
        ),
    }
    result["tradeoff"] = {
        "pointwise_retained_rows": pw["retained_rows"],
        "coarse_hot_window_rows": co["hot_window_rows"],
        "pointwise_archive_live_files": pw["archive_live_files"],
        "coarse_archive_live_files": co["archive_live_files"],
        "pointwise_archive_rows": pw["archive_rows"],
        "coarse_archive_rows": co["archive_rows"],
        "pointwise_fragmentation_index": pw["fragmentation_index"],
        "coarse_fragmentation_index": co["fragmentation_index"],
        "claim_pointwise_smaller_local_footprint": pw["retained_rows"] < co["hot_window_rows"],
        "claim_coarse_fewer_archive_fragments": co["archive_live_files"] <= pw["archive_live_files"],
    }

    if report_dir is not None:
        (report_dir / "comparison.json").write_text(
            json.dumps(result, indent=2, ensure_ascii=False, default=str),
            encoding="utf-8",
        )
        (report_dir / "COMPARISON.md").write_text(render_markdown(result), encoding="utf-8")
    return result


# ---------------------------------------------------------------------------
# Markdown report
# ---------------------------------------------------------------------------


def _fmt_stats(stats: dict[str, Any]) -> str:
    return (
        f"min={stats['min']}, avg={stats['avg']}, max={stats['max']}, "
        f"tiny(<20行)={stats['tiny_files_lt20_rows']}"
    )


def render_markdown(result: dict[str, Any]) -> str:
    pw = result["strategies"]["pointwise"]["metrics"]
    co = result["strategies"]["coarse"]["metrics"]
    vpw = result["strategies"]["pointwise"]["visibility"]
    vco = result["strategies"]["coarse"]["visibility"]
    t = result["tradeoff"]

    lines: list[str] = []
    lines.append("# 归档策略对比报告：逐行迁移 vs 保留少量旧分区\n")
    lines.append(f"- 随机种子：`{result['seed']}`（两种策略使用完全相同的确定性数据）")
    sc = pw["scenario"]
    lines.append(
        f"- 数据集：`events` 时间分区表 6 个月度分区共 **{sc['n_events']}** 行；"
        f"`comments` 外键表 **{sc['n_comments']}** 行"
    )
    lines.append(
        f"- 归档窗口：2026-01 / 2026-02 / 2026-03 共 **{sc['old_window_rows']}** 行；"
        f"其中被活跃表 `comments` 引用的旧分区记录 **{sc['old_referenced_count']}** 行"
    )
    lines.append(
        "- 逐行迁移（pointwise）：按引用索引逐行判定，被引用行写入 "
        "`data/events/_retained/<pid>/`，未引用行写入 `archive/cmp/events/<pid>/`，"
        "并在归档后做一次引用对账（reconcile）"
    )
    lines.append(
        "- 保留少量旧分区（coarse）：候选窗口中最新的 2 个分区（2026-02、2026-03）"
        "整体原样保留为保留窗口，仅把最旧的 2026-01 作为完整分区束迁入归档目录\n"
    )

    lines.append("## 1. 可见行核对（透明迁移）\n")
    lines.append("| 检查项 | 逐行迁移 | 保留旧分区 |")
    lines.append("|---|---|---|")
    lines.append(f"| 归档后全表行数 | {vpw['post_archive_count']} | {vco['post_archive_count']} |")
    lines.append(f"| 归档后行集签名与原始一致 | {'✅' if vpw['post_archive_signature_match'] else '❌'} | {'✅' if vco['post_archive_signature_match'] else '❌'} |")
    lines.append(f"| 重开数据库后签名一致 | {'✅' if vpw['reopen_signature_match'] else '❌'} | {'✅' if vco['reopen_signature_match'] else '❌'} |")
    lines.append(f"| 每个分区行数/签名一致 | {'✅' if vpw['per_partition_match'] else '❌'} | {'✅' if vco['per_partition_match'] else '❌'} |")
    lines.append(f"| 外键 JOIN 全部解析（{vpw['comment_count']} 条评论） | {'✅' if vpw['fk_join_all_resolved'] else '❌'} | {'✅' if vco['fk_join_all_resolved'] else '❌'} |")
    lines.append(f"| 归档前快照在归档后仍可读 | {'✅' if pw['pre_archive_snapshot_still_readable'] else '❌'} | {'✅' if co['pre_archive_snapshot_still_readable'] else '❌'} |")
    lines.append(f"| 点查无缺失 | {'✅' if not vpw['point_lookup_missing'] else '❌'} | {'✅' if not vco['point_lookup_missing'] else '❌'} |")
    lines.append("")
    lines.append(
        f"**结论**：两种做法下逻辑可见行完全一致（签名 `{str(result['equivalence']['expected_event_signature'])[:16]}…`），"
        "迁移去向对快照读取、重开后的迟到查询和外键 JOIN 均透明。\n"
    )

    lines.append("## 2. 本地保留量与归档碎片\n")
    lines.append("| 指标 | 逐行迁移 | 保留少量旧分区 |")
    lines.append("|---|---:|---:|")
    lines.append(f"| 本地保留（retained/保留窗口）行数 | {pw['retained_rows']} | {co['hot_window_rows']} |")
    lines.append(f"| 本地保留段文件数 | {pw['retained_files']} | {co['hot_window_files']} |")
    lines.append(f"| 迁入归档的行数 | {pw['archive_rows']} | {co['archive_rows']} |")
    lines.append(f"| 归档当前视图段文件数（活碎片） | {pw['archive_live_files']} | {co['archive_live_files']} |")
    lines.append(f"| 归档目录物理 JSONL 文件数（含历史版本） | {pw['archive_physical_files_on_disk']} | {co['archive_physical_files_on_disk']} |")
    lines.append(f"| 归档目录字节数 | {pw['archive_physical_bytes']} | {co['archive_physical_bytes']} |")
    lines.append(f"| 每归档文件行数分布 | {_fmt_stats(pw['archive_rows_per_file_stats'])} | {_fmt_stats(co['archive_rows_per_file_stats'])} |")
    lines.append(f"| 碎片指数（活文件/理想文件） | {pw['fragmentation_index']} | {co['fragmentation_index']} |")
    lines.append(f"| 小文件占比（<20 行） | {pw['small_file_ratio']} | {co['small_file_ratio']} |")
    lines.append("")

    lines.append("### 逐分区明细\n")
    for strategy, m in (("pointwise", pw), ("coarse", co)):
        lines.append(f"**{strategy}**\n")
        lines.append("| 分区 | 状态 | shard 角色 | 文件数 | 记录数 |")
        lines.append("|---|---|---|---:|---:|")
        for pid, pm in m["by_partition"].items():
            for sh in pm["shards"]:
                lines.append(
                    f"| {pid} | {pm['state']} | {sh['role']} | {sh['file_count']} | {sh['records']} |"
                )
        lines.append("")

    lines.append("## 3. 权衡核对\n")
    lines.append(
        f"- **本地足迹**：逐行迁移只把仍被引用的 **{t['pointwise_retained_rows']}** 行留在本地 "
        f"retained 区；粗粒度保留 2 个完整旧分区则在本地留下 **{t['coarse_hot_window_rows']}** 行"
        f"（含大量已无引用的行）。判定：`pointwise 本地足迹更小 = {t['claim_pointwise_smaller_local_footprint']}`。"
    )
    lines.append(
        f"- **归档碎片**：逐行迁移按分区重写拆分，当前归档视图有 "
        f"**{t['pointwise_archive_live_files']}** 个段文件；整分区束搬迁的粗粒度做法只有 "
        f"**{t['coarse_archive_live_files']}** 个归档段文件、文件更大更规整。"
        f"判定：`coarse 归档碎片更少 = {t['claim_coarse_fewer_archive_fragments']}`。"
    )
    lines.append(
        "- **一致性语义**：两种策略都把分区目录（catalog shards）、引用索引（refs）和事务提交"
        "（journal + commit.log + 原子 catalog 换版）连通；快照绑定不可变 catalog 版本，"
        "因此归档中途的版本、归档后的新快照和重启后的查询看到同一逻辑行集。"
    )
    lines.append(
        "- **运行期引用变动**：逐行迁移配合 reconcile 对账，可收敛归档期间追加/移除引用造成的"
        "位置漂移（见 `tests/test_04_archive_races.py` 与 `tests/test_05_archive_restart.py`）；"
        "粗粒度做法不做逐行对账，但被迁入归档的行仍可通过透明路由被外键解析与快照读取。\n"
    )
    lines.append("## 4. 复现方式\n")
    lines.append("```bash")
    lines.append("bash scripts/run_tests.sh")
    lines.append("python3 scripts/run_comparison.py")
    lines.append("```")
    lines.append("")
    return "\n".join(lines)
