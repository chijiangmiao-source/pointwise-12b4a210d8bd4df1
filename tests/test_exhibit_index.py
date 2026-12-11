"""exhibit_index 功能回归测试 (不依赖第三方库)。"""

import multiprocessing as mp
import os
import shutil
import subprocess
import sys
import tempfile
import time
import unittest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from exhibit_index import open_store  # noqa: E402


class FunctionalTests(unittest.TestCase):
    def setUp(self):
        self.dir = tempfile.mkdtemp(prefix="exhibit-test-")
        self.store_dir = os.path.join(self.dir, "store")

    def tearDown(self):
        shutil.rmtree(self.dir, ignore_errors=True)

    def test_basic_apply_query_and_pagination(self):
        store = open_store(self.store_dir)
        r1 = store.apply({
            1: (10, ["a", "b"]),
            2: (5, ["a"]),
            3: (10, ["b", "c"]),
            4: (-3, ["a", "b", "c"]),
        })
        self.assertEqual(r1, 1)
        total, ids = store.query(["a"], [], 0, 100)
        self.assertEqual(total, 3)
        self.assertEqual(ids, [4, 2, 1])  # 排序值升序, 同值按资料号

        total, ids = store.query(["a", "b"], [], 0, 100)
        self.assertEqual(total, 2)
        self.assertEqual(ids, [4, 1])

        total, ids = store.query(["a"], ["c"], 0, 100)
        self.assertEqual(total, 2)
        self.assertEqual(ids, [2, 1])

        # 分页无重无漏
        pages = []
        for off in range(0, total + 5):
            n, part = store.query(["a"], ["c"], off, 1)
            pages.extend(part)
        self.assertEqual(pages[:2], [2, 1])

        # 同排序值按资料号
        total, ids = store.query(["b"], [], 0, 100)
        self.assertEqual(ids, [4, 1, 3])
        store.close()

    def test_batch_replaces_labels_atomically(self):
        store = open_store(self.store_dir)
        store.apply({7: (1, ["old1", "old2"])})
        r2 = store.apply({7: (2, ["new1"])})
        total, ids = store.query(["old1"], [], 0, 10)
        self.assertEqual((total, ids), (0, []))
        total, ids = store.query(["new1"], [], 0, 10)
        self.assertEqual(ids, [7])
        # 旧版次仍是批前完整状态
        old = open_store(self.store_dir, revision=1)
        total, ids = old.query(["old1", "old2"], [], 0, 10)
        self.assertEqual(ids, [7])
        total, _ = old.query(["new1"], [], 0, 10)
        self.assertEqual(total, 0)
        self.assertEqual(old.query(["old1"], [], 0, 10)[1], [7])
        old.close()
        store.close()

    def test_revision_pinning_and_revoked_material(self):
        store = open_store(self.store_dir)
        r1 = store.apply({i: (i, ["x"]) for i in range(1, 11)})
        fixed = open_store(self.store_dir, revision=r1)
        rev = fixed.retain()
        self.assertEqual(rev, r1)
        # 后续更新 + 撤销
        store.apply({i: (i + 100, ["y"]) for i in range(1, 6)})
        store.apply({i: None for i in range(6, 11)})
        total, ids = fixed.query(["x"], [], 0, 3)
        self.assertEqual(total, 10)
        all_ids = []
        off = 0
        while True:
            n, part = fixed.query(["x"], [], off, 3)
            if not part:
                break
            all_ids.extend(part)
            off += len(part)
        self.assertEqual(all_ids, list(range(1, 11)))  # 固定版次无重无漏
        fixed.release(rev)              # 与 retain 配对
        fixed.release(rev)              # 与打开时的自动保留配对
        with self.assertRaises(KeyError):
            fixed.release(rev)          # 超额释放 -> 未知版次
        fixed.close()
        # 最新版次: 1-5 变成 y, 6-10 已撤销
        self.assertEqual(store.query(["x"], [], 0, 100)[0], 0)
        self.assertEqual(store.query(["y"], [], 0, 100)[1],
                         list(range(1, 6)))
        store.close()

    def test_tombstone_and_readd(self):
        store = open_store(self.store_dir)
        store.apply({9: (1, ["p"])})
        store.apply({9: None})
        self.assertEqual(store.query(["p"], [], 0, 10), (0, []))
        store.apply({9: (2, ["q"])})
        self.assertEqual(store.query(["q"], [], 0, 10), (1, [9]))
        self.assertEqual(store.query(["p"], [], 0, 10), (0, []))
        store.close()

    def test_compact_preserves_state_and_protects_pins(self):
        store = open_store(self.store_dir)
        for i in range(1, 20):
            store.apply({i: (i % 5, [f"t{i % 4}"])})
        store.apply({5: None})
        before = store.query([], [], 0, 1000)
        rev_before = store.retain()
        t0_before = store.query(["t0"], [], 0, 1000)
        store.compact()
        after = store.query([], [], 0, 1000)
        self.assertEqual(before, after)
        self.assertEqual(store.query(["t0"], [], 0, 1000), t0_before)
        # 被保留的旧版次仍可读
        pinned = open_store(self.store_dir, revision=rev_before)
        self.assertEqual(pinned.query([], [], 0, 1000), before)
        pinned.close()
        store.release(rev_before)
        # 再次 compact 后未保留版次的段被回收
        store.apply({100: (9999, ["t0"])})
        store.compact()
        total, ids = store.query([], [], 0, 1000)
        self.assertIn(100, ids)
        self.assertEqual(total, len(before[1]) + 1)
        store.close()

    def test_limit_zero_and_duplicate_query_tags(self):
        store = open_store(self.store_dir)
        store.apply({i: (i, ["a", "b"]) for i in range(1, 6)})
        total, ids = store.query(["a", "a"], ["b", "b"], 0, 10)
        self.assertEqual((total, ids), (0, []))
        total, ids = store.query(["a"], [], 0, 0)  # limit=0 只要总数
        self.assertEqual(total, 5)
        self.assertEqual(ids, [])
        total, ids = store.query([], [], 10, 10)  # 偏移超出
        self.assertEqual((total, ids), (5, []))
        # 偏移翻页无重无漏
        seen = []
        for off in range(0, 5, 2):
            _n, part = store.query(["a"], [], off, 2)
            seen.extend(part)
        self.assertEqual(seen, [1, 2, 3, 4, 5])
        store.close()

    def test_fixed_revision_survives_compact_of_later_data(self):
        store = open_store(self.store_dir)
        r1 = store.apply({i: (i, ["x"]) for i in range(1, 11)})
        pinned = open_store(self.store_dir, revision=r1)
        rev = pinned.retain()
        # 大量后续变更后整理, 旧版次受锁保护仍完整
        for i in range(11, 40):
            store.apply({i: (i, ["y"])})
        store.apply({3: None})
        store.compact()
        total, ids = pinned.query(["x"], [], 0, 100)
        self.assertEqual((total, ids), (10, list(range(1, 11))))
        pinned.release(rev)
        pinned.release(r1)
        pinned.close()
        store.close()

    def test_validation_and_keyerror(self):
        store = open_store(self.store_dir)
        with self.assertRaises(ValueError):
            store.apply({})
        with self.assertRaises(ValueError):
            store.apply({-1: (1, ["a"])})
        with self.assertRaises(ValueError):
            store.apply({1: (1, [])})
        with self.assertRaises(ValueError):
            store.apply({1: (1, ["a", "a"])})
        with self.assertRaises(ValueError):
            store.apply({1: "bad"})
        with self.assertRaises(ValueError):
            store.query(["a"], [], -1, 10)
        with self.assertRaises(ValueError):
            store.query(["a"], [], 0, -1)
        with self.assertRaises(KeyError):
            open_store(self.store_dir, revision=99)
        store.close()
        with self.assertRaises(ValueError):
            store.query([], [], 0, 10)

    def test_return_value_contract(self):
        store = open_store(self.store_dir)
        r1 = store.apply({1: (1, ["a"])})
        r2 = store.apply({2: (2, ["b"])})
        self.assertEqual((r1, r2), (1, 2))
        self.assertIsNone(store.compact())
        pin = store.retain()
        self.assertEqual(pin, store._view_rev)
        self.assertIsNone(store.release(pin))
        self.assertIsNone(store.close())

    def test_readonly_rejects_mutations(self):
        store = open_store(self.store_dir)
        store.apply({1: (1, ["a"])})
        ro = open_store(self.store_dir, revision=1)
        with self.assertRaises(ValueError):
            ro.apply({2: (1, ["b"])})
        with self.assertRaises(ValueError):
            ro.compact()
        ro.close()
        store.close()

    def test_unknown_required_tag(self):
        store = open_store(self.store_dir)
        store.apply({1: (1, ["a"])})
        self.assertEqual(store.query(["nope"], [], 0, 10), (0, []))
        self.assertEqual(store.query(["a"], ["nope"], 0, 10), (1, [1]))
        store.close()

    def test_reopen_persistence(self):
        store = open_store(self.store_dir)
        store.apply({i: (i, ["g" + str(i % 3)]) for i in range(50)})
        store.close()
        store = open_store(self.store_dir)
        total, ids = store.query(["g0"], [], 0, 100)
        self.assertEqual(ids, [i for i in range(50) if i % 3 == 0])
        store.close()

    def test_multi_process_writers_and_reader(self):
        store = open_store(self.store_dir)
        store.close()

        ctx = mp.get_context("spawn") if sys.platform == "win32" \
            else mp.get_context("fork")

        def worker(worker_id):
            s = open_store(self.store_dir)
            for j in range(20):
                mid = worker_id * 1000 + j
                s.apply({mid: (mid, [f"w{worker_id}", "common"])})
            s.close()

        procs = [ctx.Process(target=worker, args=(w,)) for w in range(4)]
        for p in procs:
            p.start()
        for p in procs:
            p.join(timeout=120)
            self.assertEqual(p.exitcode, 0)

        store = open_store(self.store_dir)
        total, ids = store.query(["common"], [], 0, 1000)
        self.assertEqual(total, 80)
        self.assertEqual(len(ids), 80)
        self.assertEqual(ids, sorted(ids))
        for w in range(4):
            self.assertEqual(
                store.query([f"w{w}"], [], 0, 1000)[0], 20)
        store.compact()
        self.assertEqual(store.query(["common"], [], 0, 1000)[0], 80)
        store.close()

    def test_crash_restart_atomicity(self):
        """用子进程写批次, 随机 SIGKILL, 重开校验所有可见版次完整。"""
        writer = os.path.join(self.dir, "crash_writer.py")
        with open(writer, "w") as f:
            f.write(CRASH_WRITER)
        proc = subprocess.Popen(
            [sys.executable, "-I", writer, self.store_dir],
            stdout=subprocess.PIPE, stderr=subprocess.PIPE)
        time.sleep(2.0)
        proc.kill()
        proc.wait()
        proc.communicate()  # 关闭管道, 避免 ResourceWarning
        # 重开: HEAD 引用的每个版次都必须完整, 且无半套标签关系
        store = open_store(self.store_dir)
        head = store._head_rev
        self.assertGreater(head, 0)
        # 段日志中不得存在超过 HEAD 的孤儿 (未确认批次不可见)
        self.assertTrue(all(rev <= head for rev, *_ in store._seglog))
        # 临时文件统一在 tmp/, 重开后应被清空
        tmp_dir = os.path.join(self.store_dir, "tmp")
        if os.path.isdir(tmp_dir):
            self.assertEqual(os.listdir(tmp_dir), [])
        for rev in range(1, head + 1):
            snap = open_store(self.store_dir, revision=rev)
            total, ids = snap.query(["keep"], ["drop"], 0, 10000)
            # 不变量: 所有带 keep 的资料都不带 drop (每批二选一整体提交)
            self.assertEqual(total, len(ids))
            for mid in ids:
                self.assertEqual(
                    snap.query(["keep", "drop"], [], 0, 1)[0], 0)
            snap.close()
        store.close()


CRASH_WRITER = r'''
import os, sys, time
sys.path.insert(0, "__PKGDIR__")
from exhibit_index import open_store

store_dir = sys.argv[1]
store = open_store(store_dir)
i = 0
while True:
    changes = {}
    for k in range(25):
        mid = i * 25 + k
        if mid % 7 == 0:
            changes[mid] = None if mid % 14 == 0 else (mid, ["drop"])
        else:
            changes[mid] = (mid, ["keep", "tag%d" % (mid % 5)])
    store.apply(changes)
    i += 1
    if i % 37 == 0:
        time.sleep(0.01)
'''.replace("__PKGDIR__",
            os.path.dirname(os.path.dirname(os.path.abspath(__file__))))


if __name__ == "__main__":
    unittest.main(verbosity=2)
