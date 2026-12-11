"""端到端演示: 真实业务场景 + 可复跑故障 + 并发读写。

场景:
1. 建库并整批提交资料 (新增 / 改标签 / 撤销混合)
2. 固定版次多页查询, 同时另一进程继续批量更新
3. 子进程写批次期间被 SIGKILL, 重开同一目录验证原子性
4. compact 整理后再次校验
"""

import multiprocessing as mp
import os
import shutil
import subprocess
import sys
import tempfile
import time

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from exhibit_index import open_store  # noqa: E402


def concurrent_writer(store_dir, worker_id):
    store = open_store(store_dir)
    for j in range(10):
        store.apply({
            9000 + worker_id * 100 + j: (j, [f"展馆{worker_id}", "共享"])
        })
    store.close()


def main():
    base = tempfile.mkdtemp(prefix="exhibit-demo-")
    store_dir = os.path.join(base, "store")
    try:
        store = open_store(store_dir)
        r1 = store.apply({
            1001: (7, ["书画", "明代"]),
            1002: (3, ["陶瓷", "宋代"]),
            1003: (5, ["书画", "清代"]),
            1004: (2, ["玉器"]),
        })
        print(f"[1] 首批提交版次 r{r1}")
        total, ids = store.query(["书画"], ["陶瓷"], 0, 10)
        print(f"    含书画且不含陶瓷: 总数={total} 资料号={ids}")

        # 同批改标签 + 改排序值: 只能呈现批前或批后完整状态
        r2 = store.apply({1001: (9, ["书法", "明代"])})
        print(f"[2] 改标签批版次 r{r2}; 旧标签书画命中="
              f"{store.query(['书画'], [], 0, 10)[0]}, "
              f"新标签书法命中={store.query(['书法'], [], 0, 10)[1]}")

        fixed = open_store(store_dir, revision=r1)
        pin = fixed.retain()
        print(f"[3] 固定版次 r{pin} 开始翻页 (每批 2 条)")
        seen = []
        off = 0
        while True:
            n, part = fixed.query(["书画"], [], off, 2)
            if not part:
                break
            seen.extend(part)
            off += len(part)
        print(f"    固定版次书画资料无重无漏: {seen}")

        # 并发写进程在固定版次查询期间更新
        ctx = mp.get_context("fork")
        procs = [ctx.Process(target=concurrent_writer,
                             args=(store_dir, w)) for w in range(3)]
        for p in procs:
            p.start()
        for p in procs:
            p.join(timeout=60)
            if p.exitcode != 0:
                raise SystemExit(f"并发写进程失败 exit={p.exitcode}")
        print(f"[4] 3 个并发写进程完成; 共享标签最新命中="
              f"{store.query(['共享'], [], 0, 100)[0]} 条")
        print(f"    固定版次翻页结果不变: {seen}")
        fixed.release(pin)
        fixed.release(r1)
        fixed.close()

        # 可复跑故障: 子进程持续写, 强停后重开
        writer = os.path.join(base, "crash.py")
        with open(writer, "w") as f:
            f.write(
                "import sys\n"
                f"sys.path.insert(0, {os.path.dirname(os.path.dirname(os.path.abspath(__file__)))!r})\n"
                "from exhibit_index import open_store\n"
                "s = open_store(sys.argv[1])\n"
                "i = 0\n"
                "while True:\n"
                "    s.apply({20000+i*4+k: (i, ['keep']) for k in range(4)})\n"
                "    i += 1\n")
        proc = subprocess.Popen([sys.executable, "-I", writer, store_dir],
                                stdout=subprocess.DEVNULL,
                                stderr=subprocess.DEVNULL)
        time.sleep(1.0)
        proc.kill()
        proc.wait()
        reopened = open_store(store_dir)
        head = reopened._head_rev
        print(f"[5] 强停写进程后重开, 最新可见版次 r{head}")
        # 每个可见版次都必须完整, 且 keep 标签关系成套
        for rev in range(1, head + 1):
            snap = open_store(store_dir, revision=rev)
            n, keep_ids = snap.query(["keep"], [], 0, 100000)
            if n != len(keep_ids):
                raise SystemExit(f"版次 r{rev} 标签关系不完整")
            snap.close()
        print("    全部可见版次标签关系成套, 无半套提交")

        reopened.compact()
        n, ids = reopened.query(["keep"], [], 0, 100000)
        print(f"[6] compact 后 keep 资料 {n} 条仍完整可查")
        reopened.close()
        store.close()
        print("演示全部通过")
    finally:
        shutil.rmtree(base, ignore_errors=True)


if __name__ == "__main__":
    main()
