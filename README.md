# exhibit_index

本地磁盘标引库（纯 Python 标准库实现，无第三方依赖）。多个展馆可共用同一目录索引，
按资料号保存可变标签集合与整数排序值，支持整批原子提交、条件查询、稳定分页、
固定版次只读快照与段整理。

## 公开接口

```python
from exhibit_index import open_store

store = open_store(path)                  # 读写方式打开（不存在则创建）
rev = store.apply({                       # 整批提交, 返回提交版次
    1001: (7, ["书画", "明代"]),          # 资料号 -> (整数排序值, 标签列表)
    1002: (3, ["陶瓷"]),
    1003: None,                           # None 表示撤销资料
})
total, ids = store.query(                 # 含全部 required 且不含任一 excluded
    required=["书画"], excluded=["陶瓷"],
    offset=0, limit=20,
)                                        # -> (总数, 当前页资料号列表)

fixed = open_store(path, revision=rev)    # 固定版次, 只读
pin = fixed.retain()                      # 固定当前版次并返回版次号
fixed.release(pin)                       # 释放保留
store.compact()                          # 整理段文件
store.close()                            # 关闭
```

### 语义约定

* `apply(changes)`：字典非空；资料号为 `[0, 2^63)` 整数；排序值为 64 位有符号整数；
  每条 1–8 个非空、批内不重复的标签字符串；标签总数上限 256。参数非法抛 `ValueError`。
* `query(required, excluded, offset, limit)`：`offset`、`limit` 为非负整数，否则 `ValueError`。
  未知所需标签必然零命中；未知排除标签忽略。结果按 `(排序值, 资料号)` 升序，
  同排序值由资料号定序，固定版次连续翻页无重无漏，含已撤销资料的旧版次同样稳定。
* `open_store(path, revision=r)`：`r` 为非负整数，返回只读库；版次未知抛 `KeyError`。
* `retain()` 返回固定的版次号；`release(r)` 释放本进程的一次保留，未知版次抛 `KeyError`。
* `compact()`、`close()`、成功的 `release()` 返回 `None`。

## 崩溃与并发

* 每次提交生成不可变段，先写数据与段日志，最后以原子 rename 切换 `HEAD`。
  写进程在任何阶段被强停：已确认版次完整可查，未确认批次整体不可见，不会出现半套标签关系。
* 写进程之间用 `flock` 串行；读者只在打开 / 固定版次时短暂取共享锁，不阻塞批量更新。
* 版次保留用 `pins/r<版次>.lock` 锁文件实现；进程退出或被强停时内核自动释放，
  `compact()` 只回收无任何保留版次引用的旧段。

## 磁盘布局

段按段号分桶（每桶 256 段）存放，根目录始终只含固定的少量条目，
避免单目录随批次数堆积数十万文件导致打开变慢。

```
HEAD                 当前版次与下一个段号 (原子替换)
seglog               版次 -> 段号、资料号区间 的追加日志
tags.json            标签名 -> 1 字节 ID 映射
seg/B/seg-N.mat      分桶 B 内段 N 的资料记录 (定长头 + 标签 ID, 稀疏索引)
seg/B/seg-N.post-T   分桶 B 内标签 T 在段 N 的有序资料号倒排表
tagseg/T             标签 T 出现在哪些段
tmp/                 提交 / 整理期间的临时文件 (崩溃重开时清空)
pins/r<R>.lock       版次 R 的保留锁
LOCK                 写互斥 / 读共享锁
```

## 测试与基准

```bash
python3 -B -m unittest discover -s tests           # 功能 / 并发 / 崩溃回归
python3 -B tests/benchmark.py --dir <目录>          # 100 万资料 / 5 万批次负载
python3 -I tests/cold_query.py <库目录> <版次>      # 独立进程冷查询计量
```
