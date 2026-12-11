"""独立进程冷查询计量: 打印实际读入字节数与峰值 RSS。

用法: python3 cold_query.py <store_dir> <revision>
进程启动即安装 os.pread 包装, 因此包含打开库与查询的全部数据文件读入。
"""

import json
import os
import resource
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from exhibit_index import open_store  # noqa: E402

RARE_TAG_A = "rare-alpha"
RARE_TAG_B = "rare-bravo"


def main():
    store_dir = os.path.abspath(sys.argv[1])
    revision = int(sys.argv[2])
    real_pread = os.pread
    meter = {"bytes": 0, "calls": 0, "files": set()}

    def metered(fd, n, off):
        try:
            path = os.readlink(f"/proc/self/fd/{fd}")
        except OSError:
            path = ""
        data = real_pread(fd, n, off)
        if path.startswith(store_dir):
            meter["bytes"] += len(data)
            meter["calls"] += 1
            meter["files"].add(os.path.relpath(path, store_dir))
        return data

    os.pread = metered
    store = open_store(store_dir, revision=revision)
    count, ids = store.query([RARE_TAG_A, RARE_TAG_B], [], 0, 100)
    rss_kb = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    # 再翻几页, 验证固定版次分页稳定
    pages = []
    for off in range(0, max(count, 1), 10):
        _n, part = store.query([RARE_TAG_A, RARE_TAG_B], [], off, 10)
        pages.extend(part)
    store.close()
    result = {
        "count": count,
        "ids": ids,
        "pages_concat": pages,
        "pages_stable": (pages == ids and len(pages) == len(set(pages))),
        "bytes_read": meter["bytes"],
        "read_calls": meter["calls"],
        "files_touched": sorted(meter["files"]),
        "rss_kb": rss_kb,
        "rss_mib": rss_kb / 1024,
        "read_mib": meter["bytes"] / 1024 / 1024,
    }
    print(json.dumps(result, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
