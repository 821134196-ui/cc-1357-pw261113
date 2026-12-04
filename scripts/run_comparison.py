#!/usr/bin/env python3
"""Run the pointwise-vs-coarse archive comparison and write reports.

Usage: python3 scripts/run_comparison.py
Artifacts:
  .work/db-pointwise, .work/db-coarse   (isolated database roots)
  reports/comparison.json                (full machine-readable metrics)
  reports/COMPARISON.md                  (human-readable Chinese report)
"""

from __future__ import annotations

import json
import sys
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPO_ROOT))

from pfdb.compare import build_and_compare  # noqa: E402


def main() -> int:
    work_dir = REPO_ROOT / ".work"
    report_dir = REPO_ROOT / "reports"
    result = build_and_compare(work_dir, report_dir)
    print("=" * 72)
    print("Archive strategy comparison")
    print("=" * 72)
    for strategy in ("pointwise", "coarse"):
        m = result["strategies"][strategy]["metrics"]
        v = result["strategies"][strategy]["visibility"]
        print(
            f"\n[{strategy}] all_visible={v['all_visible']} "
            f"rows={v['post_archive_count']} "
            f"retained_rows={m['retained_rows']} hot_window_rows={m['hot_window_rows']} "
            f"archive_rows={m['archive_rows']} archive_files={m['archive_live_files']} "
            f"frag_index={m['fragmentation_index']}"
        )
    print("\nTradeoff:")
    for k, val in result["tradeoff"].items():
        print(f"  {k}: {val}")
    print("\nEquivalence:", json.dumps(result["equivalence"], ensure_ascii=False))
    print(f"\nWrote {report_dir / 'comparison.json'}")
    print(f"Wrote {report_dir / 'COMPARISON.md'}")
    ok = result["equivalence"]["visible_row_sets_identical"]
    return 0 if ok else 1


if __name__ == "__main__":
    raise SystemExit(main())
