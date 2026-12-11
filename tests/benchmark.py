"""负载与冷查询基准.

负载 (题目要求):
* 100 万条资料, 256 种标签, 每条 1-8 个标签
* 5 万次批量更新
* 含两个稀有标签且最终命中 <= 100 条的冷开查询

计量:
* 冷查询实际从数据文件读入的总字节数 (包装 os.pread, 仅统计库目录文件)
* 查询进程峰值 RSS (/proc/self/status VmHWM)
"""

import argparse
import argparse
import json
import os
import random
import shutil
import subprocess
import sys
import tempfile
import time

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import exhibit_index  # noqa: E402
from exhibit_index import open_store  # noqa: E402

N_MATERIALS = 1_000_000
N_TAGS = 256
N_BATCHES = 50_000
RARE_TAG_A = "rare-alpha"
RARE_TAG_B = "rare-bravo"


def build(store_dir, seed=20261211):
    rng = random.Random(seed)
    if os.path.exists(store_dir):
        shutil.rmtree(store_dir)
    store = open_store(store_dir)

    # 初始装入: 每批 2 万条, 每条 1-8 个普通标签
    t0 = time.time()
    common = [f"t{i:03d}" for i in range(N_TAGS - 2)]  # 留 2 个 ID 给稀有标签
    chunk = 20_000
    material_tags = {}
    next_id = 0
    batch_no = 0
    while next_id < N_MATERIALS:
        changes = {}
        for _ in range(min(chunk, N_MATERIALS - next_id)):
            k = rng.randint(1, 8)
            tags = rng.sample(common, k)
            changes[next_id] = (rng.randint(-1_000_000, 1_000_000), tags)
            material_tags[next_id] = set(tags)
            next_id += 1
        store.apply(changes)
        batch_no += 1
        if batch_no % 10 == 0:
            print(f"  初始装入 {next_id}/{N_MATERIALS} "
                  f"({time.time()-t0:.0f}s)", flush=True)

    # 5 万次批量更新: 每批 5 条, 混合改标签 / 改排序值 / 撤销 / 重建
    t1 = time.time()
    for b in range(N_BATCHES):
        changes = {}
        for _ in range(5):
            mid = rng.randrange(N_MATERIALS)
            roll = rng.random()
            if roll < 0.15:
                changes[mid] = None
                material_tags.pop(mid, None)
            elif roll < 0.30 and mid in material_tags:
                # 重新加回
                k = rng.randint(1, 8)
                tags = rng.sample(common, k)
                changes[mid] = (rng.randint(-1_000_000, 1_000_000), tags)
                material_tags[mid] = set(tags)
            else:
                k = rng.randint(1, 8)
                tags = rng.sample(common, k)
                changes[mid] = (rng.randint(-1_000_000, 1_000_000), tags)
                material_tags[mid] = set(tags)
        store.apply(changes)
        if (b + 1) % 5000 == 0:
            print(f"  批量更新 {b+1}/{N_BATCHES} "
                  f"({time.time()-t1:.0f}s)", flush=True)

    # 稀有标签最后打 (此后不再有覆盖它们的更新), 从存活资料中选
    surviving = sorted(mid for mid in material_tags
                       if material_tags[mid] is not None)
    rare_a_ids = rng.sample(surviving, 60)
    a_set = set(rare_a_ids)
    # 交集刻意控制为 8 条, 其余 B 选自不在 A 的存活资料
    non_a = [mid for mid in surviving if mid not in a_set]
    overlap = rare_a_ids[:8]
    rare_b_ids = overlap + rng.sample(non_a, 52)

    rare = {RARE_TAG_A, RARE_TAG_B}

    def retag(mid, extras):
        # 以内存字典为基础, 但补回此前批次已写入库的稀有标签
        tags = set(material_tags[mid]) | extras
        # 每条最多 8 标签: 超量时只剔除普通标签, 务必保留稀有标签
        while len(tags) > 8:
            ordinary = sorted(t for t in tags if t not in rare)
            tags.discard(ordinary[0])
        material_tags[mid] = set(tags)   # 回写, 供后续批次继承
        return (rng.randint(-1_000_000, 1_000_000), sorted(tags))

    # 交集 8 条: 两批都对同一资料 retag, 因回写内存字典而保留两个稀有标签
    store.apply({mid: retag(mid, {RARE_TAG_A}) for mid in rare_a_ids})
    store.apply({mid: retag(mid, {RARE_TAG_B}) for mid in rare_b_ids})

    head = store.retain()
    store.close()
    print(f"构建完成, 最新版次 {head}, 总耗时 {time.time()-t0:.0f}s")
    return head


def cold_query_subprocess(store_dir, revision):
    """在全新独立进程中计量冷查询 (权威 RSS / 读入量)。"""
    here = os.path.dirname(os.path.abspath(__file__))
    out = subprocess.run(
        [sys.executable, "-I", os.path.join(here, "cold_query.py"),
         store_dir, str(revision)],
        capture_output=True, text=True, check=True)
    return json.loads(out.stdout)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--dir", default=None)
    ap.add_argument("--skip-build", action="store_true")
    args = ap.parse_args()

    base = args.dir or tempfile.mkdtemp(prefix="exhibit-bench-")
    store_dir = os.path.join(base, "store")
    os.makedirs(base, exist_ok=True)

    if not args.skip_build:
        rev_pre = build(store_dir)
    else:
        rev_pre = int(open(os.path.join(base, "revision.txt")).read())

    print("\n=== 独立进程冷查询 (compact 前, 深段栈) ===")
    pre = cold_query_subprocess(store_dir, rev_pre)
    _report(pre)

    # 整理: 合并深段栈并回收孤儿段
    store = open_store(store_dir)
    t0 = time.time()
    store.compact()
    rev_post = store._view_rev
    print(f"\ncompact 完成, 版次 {rev_post}, 耗时 {time.time()-t0:.1f}s")
    store.close()
    with open(os.path.join(base, "revision.txt"), "w") as f:
        f.write(str(rev_post))

    print("\n=== 独立进程冷查询 (compact 后, 单段栈) ===")
    post = cold_query_subprocess(store_dir, rev_post)
    _report(post)

    ok = all(
        d["count"] <= 100 and d["bytes_read"] <= 2 * 1024 * 1024
        and d["rss_kb"] <= 96 * 1024 and d["pages_stable"]
        for d in (pre, post))
    print("\n结论:", "两个版次冷查询均达标" if ok else "未达标")
    return 0 if ok else 1


def _report(d):
    print(f"  命中 {d['count']} 条 (上限 100), 分页稳定={d['pages_stable']}")
    print(f"  实际读入 {d['bytes_read']} 字节 = "
          f"{d['read_mib']:.3f} MiB (上限 2 MiB)")
    print(f"  峰值 RSS {d['rss_kb']} KiB = "
          f"{d['rss_mib']:.1f} MiB (上限 96 MiB)")
    print(f"  读调用 {d['read_calls']} 次, 触达文件 {d['files_touched']}")


if __name__ == "__main__":
    sys.exit(main())
