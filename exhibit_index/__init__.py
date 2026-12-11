"""exhibit_index - 本地磁盘标引库.

按资料号保存可变的标签集合与整数排序值, 支持:

* 多进程可共享的磁盘库: :func:`open_store`
* 整批原子提交的资料新增 / 改标签改排序值 / 撤销: ``apply``
* 同时包含全部所需标签且不含任一排除标签的条件查询,
  按 (排序值, 资料号) 稳定分页: ``query``
* 固定版次只读快照与版次保留 / 释放: ``retain`` / ``release``
* 段整理: ``compact``

实现要点:

* 每次提交产生一个不可变段 (``*.mat`` 资料记录 + ``*.post-*`` 倒排表),
  段日志与每标签段清单先落盘, 再以原子 rename 切换 ``HEAD``;
  崩溃后未被 HEAD 引用的段永远不可见, 已确认版次完整可查。
* 每条资料记录内嵌完整标签 ID 集合; 查询在某个版次对应的不可变段栈上
  做 "新段覆盖旧段" 合并。同一资料在一批中的标签变更整体位于同一条
  段记录内, 因此只会呈现批前或批后的完整状态。
* 段文件只读、不可变, 固定版次的翻页结果确定且无重无漏。
* 写进程之间用 ``flock`` 互斥; 读者只在打开 / 固定版次时短暂取锁,
  其余时间不阻塞写进程。
"""

from __future__ import annotations

import array
import bisect
import fcntl
import heapq
import json
import os
import struct
import tempfile
from collections import OrderedDict

__all__ = ["open_store"]

# ---------------------------------------------------------------------------
# 磁盘格式常量
# ---------------------------------------------------------------------------

_MAT_STRIDE = 128            # 稀疏索引每个块覆盖的记录数
_MAT_HEADER = struct.Struct("<Q")               # 8 字节: stride
_MAT_FOOTER = struct.Struct("<QQ")              # 16 字节: 索引偏移, 索引条数
_MAT_HEAD = struct.Struct("<QqBB6x")            # 24 字节: 资料号, 排序值, 标签数, flags
_MAT_IDX_ENTRY = struct.Struct("<QQ")           # 16 字节: 资料号, 记录偏移
_POST_HEADER = struct.Struct("<Q")              # 8 字节: 倒排表条数
_LOG_REC = struct.Struct("<IIQQ")               # 24 字节: rev, segnum, idmin, idmax
_TAGSEG_REC = struct.Struct("<II")              # 8 字节: rev, segnum
_HEAD_REC = struct.Struct("<QQ")                # 16 字节: rev, 下一个 segnum
_U32 = struct.Struct("<I")

_FLAG_TOMBSTONE = 1
_U64_MAX = (1 << 64) - 1
_MAX_ID = 1 << 63
_MIN_VALUE = -(1 << 63)
_MAX_VALUE = (1 << 63) - 1
_MAX_TAGS = 256
_FD_CACHE = 48
_READ_CHUNK = 1 << 16
_SEG_BUCKET = 256            # 每个分桶子目录容纳的段数


def _record_size(tag_count):
    """资料记录 8 字节对齐: 24 字节定长头 + 标签 ID 字节 + 填充。"""
    raw = _MAT_HEAD.size + tag_count
    return (raw + 7) & ~7


def _parse_material_block(data):
    """解析一个记录块, 产出 (id, value, flags, tag_ids 元组)。

    块由稀疏索引的记录偏移界定, 必然在记录边界上; 末尾若有不足一条
    记录的残余 (理论上不应出现), 直接停止而非报错。
    """
    pos = 0
    out = []
    n = len(data)
    while pos + _MAT_HEAD.size <= n:
        material_id, sort_value, tag_count, flags = struct.unpack_from(
            "<QqBB6x", data, pos)
        rec_size = _record_size(tag_count)
        if pos + rec_size > n:
            break
        tags = tuple(data[pos + _MAT_HEAD.size:
                          pos + _MAT_HEAD.size + tag_count])
        out.append((material_id, sort_value, flags, tags))
        pos += rec_size
    return out


# ---------------------------------------------------------------------------
# 小工具
# ---------------------------------------------------------------------------

def _fsync_dir(path):
    fd = os.open(path, os.O_RDONLY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def _atomic_write(path, data):
    directory = os.path.dirname(path) or "."
    os.makedirs(directory, exist_ok=True)
    fd, tmp = tempfile.mkstemp(dir=directory, prefix=".tmp-")
    try:
        try:
            os.write(fd, data)
            os.fsync(fd)
        finally:
            os.close(fd)
        os.replace(tmp, path)
        _fsync_dir(directory)
    except BaseException:
        try:
            os.unlink(tmp)
        except OSError:
            pass
        raise


def _is_int(x):
    return isinstance(x, int) and not isinstance(x, bool)


def _read_exact(fd, size, offset):
    """从 fd 的 offset 处恰好读 size 字节, 短读视为文件损坏。"""
    data = os.pread(fd, size, offset)
    if len(data) != size:
        raise ValueError("标引库数据文件不完整或已损坏")
    return data


def _chunks(data, size):
    for i in range(0, len(data), size):
        yield data[i:i + size]


# ---------------------------------------------------------------------------
# 不可变段
# ---------------------------------------------------------------------------

class _SegRef:
    """段栈中的轻量引用: 打开库时无需为每个段实例化完整对象或 stat 文件。"""

    __slots__ = ("num", "rev", "idmin", "idmax")

    def __init__(self, num, rev, idmin, idmax):
        self.num = num
        self.rev = rev
        self.idmin = idmin
        self.idmax = idmax


class _Segment:
    __slots__ = ("num", "rev", "idmin", "idmax", "mat_path", "post_path",
                 "_mat_meta", "_post_count")

    def __init__(self, num, rev, idmin, idmax, mat_path, post_path):
        self.num = num
        self.rev = rev
        self.idmin = idmin
        self.idmax = idmax
        self.mat_path = mat_path
        self.post_path = post_path
        self._mat_meta = None      # (stride, index_offset, index_count)
        self._post_count = {}      # tagid -> count

    def material_meta(self, store):
        if self._mat_meta is None:
            fd = store._open_data(self.mat_path)
            total = os.fstat(fd).st_size
            if total < _MAT_HEADER.size + _MAT_FOOTER.size:
                raise ValueError("标引库数据文件不完整或已损坏")
            index_offset, index_count = _MAT_FOOTER.unpack(
                _read_exact(fd, _MAT_FOOTER.size, total - _MAT_FOOTER.size))
            stride = _MAT_HEADER.unpack(
                _read_exact(fd, _MAT_HEADER.size, 0))[0]
            self._mat_meta = (stride, index_offset, index_count)
        return self._mat_meta

    def post_count(self, store, tagid):
        count = self._post_count.get(tagid)
        if count is not None:
            return count
        path = self.post_path % tagid
        if not os.path.exists(path):
            self._post_count[tagid] = 0
            return 0
        fd = store._open_data(path)
        count = _POST_HEADER.unpack(
            _read_exact(fd, _POST_HEADER.size, 0))[0]
        self._post_count[tagid] = count
        return count

    def post_iter(self, store, tagid):
        """流式产出某标签倒排表中的资料号 (升序)。"""
        count = self.post_count(store, tagid)
        if count == 0:
            return
        path = self.post_path % tagid
        remaining = count
        offset = _POST_HEADER.size
        while remaining:
            take = min(remaining, _READ_CHUNK // 4)
            fd = store._open_data(path)   # 每次读重取, 避免 fd 被缓存淘汰
            data = _read_exact(fd, take * 4, offset)
            for value in array.array("I", data):
                yield value
            remaining -= take
            offset += take * 4

    def lookup(self, store, material_id):
        """返回 (排序值, flags, tags); 段内不存在返回 None。"""
        stride, index_offset, index_count = self.material_meta(store)
        if index_count == 0:
            return None
        idx = store._mat_index(self)
        block = bisect.bisect_right(idx[0::2], material_id) - 1
        if block < 0:
            return None
        start = idx[block * 2 + 1]
        end = index_offset if block + 1 == index_count \
            else idx[(block + 1) * 2 + 1]
        fd = store._open_data(self.mat_path)
        data = _read_exact(fd, end - start, start)
        for mid, value, flags, tags in _parse_material_block(data):
            if mid == material_id:
                return value, flags, tags
            if mid > material_id:
                return None
        return None

    def material_iter(self, store):
        """流式产出段内全部资料记录 (id, value, flags, tags), 按 id 升序。"""
        stride, index_offset, index_count = self.material_meta(store)
        idx = store._mat_index(self)
        # 以稀疏索引块为单位读取, 块边界即记录边界, 不会切断变长记录。
        # 每次读都重新取 fd: 多路归并时 FD 缓存可能淘汰本段的描述符,
        # 缓存局部 fd 会在被关闭后读到失效 / 被复用的描述符。
        for block in range(index_count):
            start = idx[block * 2 + 1]
            end = index_offset if block + 1 == index_count \
                else idx[(block + 1) * 2 + 1]
            if end <= start:
                continue
            fd = store._open_data(self.mat_path)
            data = _read_exact(fd, end - start, start)
            yield from _parse_material_block(data)


# ---------------------------------------------------------------------------
# 库对象
# ---------------------------------------------------------------------------

class _Store:
    # 进程内 (path, revision) -> 共享持有者数; 同进程多句柄只加一次 flock
    _process_pins = {}
    def __init__(self, path, revision):
        self.path = os.path.abspath(os.fspath(path))
        self._lock_fd = None
        self._fd_cache = OrderedDict()
        self._closed = False
        self._segments = {}          # segnum -> _Segment
        self._mat_index_cache = {}   # segnum -> array(Q) 稀疏索引
        self._tagseg_cache = {}      # tagid -> [(rev, segnum), ...]
        self._my_pins = {}           # 本句柄持有的版次引用计数
        self._pin_fds = {}           # revision -> 版次锁文件描述符
        self._frozen = revision is not None  # retain 后冻结, 不随 HEAD 漂移
        self._load(revision)

    # -- 路径与文件描述符 --------------------------------------------------

    def _name(self, *parts):
        return os.path.join(self.path, *parts)

    def _bucket_dir(self, segnum):
        """段按号分桶, 避免单目录堆积数十万文件。"""
        return self._name("seg", f"{segnum // _SEG_BUCKET:05d}")

    def _mat_path(self, segnum):
        return os.path.join(self._bucket_dir(segnum),
                            f"seg-{segnum:06d}.mat")

    def _post_path(self, segnum, tagid):
        return os.path.join(self._bucket_dir(segnum),
                            f"seg-{segnum:06d}.post-{tagid:03d}")

    def _tmp_path(self, name):
        return self._name("tmp", name)

    def _open_data(self, path):
        fd = self._fd_cache.get(path)
        if fd is not None:
            self._fd_cache.move_to_end(path)
            return fd
        fd = os.open(path, os.O_RDONLY)
        self._fd_cache[path] = fd
        while len(self._fd_cache) > _FD_CACHE:
            _, old = self._fd_cache.popitem(last=False)
            os.close(old)
        return fd

    def _mat_index(self, segment):
        idx = self._mat_index_cache.get(segment.num)
        if idx is not None:
            return idx
        stride, index_offset, index_count = segment.material_meta(self)
        if index_count:
            fd = self._open_data(segment.mat_path)
            data = _read_exact(fd, index_count * _MAT_IDX_ENTRY.size,
                               index_offset)
            idx = array.array("Q", data)
        else:
            idx = array.array("Q")
        self._mat_index_cache[segment.num] = idx
        return idx

    # -- 锁 ----------------------------------------------------------------

    def _lock(self, exclusive):
        f = open(self._name("LOCK"), "a+b")
        fcntl.flock(f.fileno(),
                    fcntl.LOCK_EX if exclusive else fcntl.LOCK_SH)
        return f

    # -- 版次保留 (flock 锁文件; 进程退出 / 强停时内核自动释放) ------------

    def _pin_path(self, revision):
        return self._name("pins", f"r{revision}.lock")

    def _pin(self, revision):
        count = self._my_pins.get(revision, 0)
        if count > 0:
            self._my_pins[revision] = count + 1
            return
        os.makedirs(self._name("pins"), exist_ok=True)
        key = (self.path, revision)
        shared = _Store._process_pins.get(key)
        if shared is not None:
            # 同进程的其他句柄已持有该版次锁, 共享之
            _Store._process_pins[key] = shared + 1
            self._my_pins[revision] = 1
            return
        fd = os.open(self._pin_path(revision),
                     os.O_RDWR | os.O_CREAT, 0o644)
        try:
            fcntl.flock(fd, fcntl.LOCK_EX)
        except BaseException:
            os.close(fd)
            raise
        self._my_pins[revision] = 1
        self._pin_fds[revision] = fd
        _Store._process_pins[key] = 1

    def _unpin(self, revision, amount=1):
        count = self._my_pins.get(revision, 0) - amount
        if count > 0:
            self._my_pins[revision] = count
            return
        self._my_pins.pop(revision, None)
        key = (self.path, revision)
        shared = _Store._process_pins.get(key, 1) - 1
        if shared > 0:
            # 同进程仍有其他句柄持有, 保留锁文件
            _Store._process_pins[key] = shared
            return
        _Store._process_pins.pop(key, None)
        fd = self._pin_fds.pop(revision, None)
        if fd is not None:
            fcntl.flock(fd, fcntl.LOCK_UN)
            os.close(fd)

    def _is_revision_pinned(self, revision):
        """探测某版次是否仍被任何 (含本) 进程保留。"""
        if revision in self._my_pins:
            return True
        path = self._pin_path(revision)
        if not os.path.exists(path):
            return False
        try:
            fd = os.open(path, os.O_RDONLY)
        except FileNotFoundError:
            return False
        try:
            try:
                fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError:
                return True
            fcntl.flock(fd, fcntl.LOCK_UN)
            return False
        finally:
            os.close(fd)

    def _reap_orphan_segments(self, referenced_segnums):
        """删除分桶目录中段号不被段日志引用的孤儿段 (mat 与 post)。"""
        seg_root = self._name("seg")
        try:
            bucket_names = os.listdir(seg_root)
        except FileNotFoundError:
            return
        for bucket_name in bucket_names:
            bdir = os.path.join(seg_root, bucket_name)
            try:
                names = os.listdir(bdir)
            except FileNotFoundError:
                continue
            for name in names:
                # 文件名形如 seg-NNNNNN.mat 或 seg-NNNNNN.post-TTT
                if not name.startswith("seg-"):
                    continue
                try:
                    num = int(name[4:10])
                except ValueError:
                    continue
                if num not in referenced_segnums:
                    try:
                        os.unlink(os.path.join(bdir, name))
                    except FileNotFoundError:
                        pass
            # 桶内已无段文件则删除空目录
            try:
                if not os.listdir(bdir):
                    os.rmdir(bdir)
            except OSError:
                pass

    def _reap_stale_pin_files(self):
        """删除已无任何进程持锁的版次锁文件, 防止 pins/ 无限累积。"""
        pin_dir = self._name("pins")
        try:
            names = os.listdir(pin_dir)
        except FileNotFoundError:
            return
        for name in names:
            if not name.startswith("r") or not name.endswith(".lock"):
                continue
            try:
                rev = int(name[1:-5])
            except ValueError:
                continue
            if rev in self._my_pins:
                continue
            path = os.path.join(pin_dir, name)
            try:
                fd = os.open(path, os.O_RDONLY)
            except FileNotFoundError:
                continue
            try:
                try:
                    fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
                except BlockingIOError:
                    continue  # 仍被其他进程持有
                fcntl.flock(fd, fcntl.LOCK_UN)
            finally:
                os.close(fd)
            try:
                os.unlink(path)
            except FileNotFoundError:
                pass

    def _read_whole(self, path):
        """用 pread 一次性读入整文件, 便于统一计量实际磁盘读入。"""
        fd = os.open(path, os.O_RDONLY)
        try:
            size = os.fstat(fd).st_size
            if size == 0:
                return b""
            return os.pread(fd, size, 0)
        finally:
            os.close(fd)

    def _read_head(self):
        try:
            data = self._read_whole(self._name("HEAD"))
        except FileNotFoundError:
            return 0, 1
        if len(data) != _HEAD_REC.size:
            raise ValueError("标引库 HEAD 文件损坏")
        return _HEAD_REC.unpack(data)

    def _read_seglog(self, head_rev, truncate):
        path = self._name("seglog")
        try:
            data = self._read_whole(path)
        except FileNotFoundError:
            return []
        usable = (len(data) // _LOG_REC.size) * _LOG_REC.size
        entries = [_LOG_REC.unpack(raw)
                   for raw in _chunks(data[:usable], _LOG_REC.size)
                   if _LOG_REC.unpack(raw)[0] <= head_rev]
        packed = b"".join(_LOG_REC.pack(*e) for e in entries)
        if truncate and packed != data:
            with open(path, "wb") as f:
                f.write(packed)
                f.flush()
                os.fsync(f.fileno())
            _fsync_dir(self.path)
        return entries

    def _read_tags(self):
        try:
            data = self._read_whole(self._name("tags.json"))
        except FileNotFoundError:
            return [], {}
        names = json.loads(data.decode("utf-8"))
        if not isinstance(names, list) or len(names) > _MAX_TAGS:
            raise ValueError("标引库 tags.json 损坏")
        return names, {name: i for i, name in enumerate(names)}

    # -- 打开 / 恢复 -------------------------------------------------------

    def _load(self, fixed_revision):
        os.makedirs(self.path, exist_ok=True)
        readonly = fixed_revision is not None
        self.readonly = readonly
        lock = self._lock(exclusive=not readonly)
        try:
            # 崩溃恢复: 临时文件统一在 tmp/ 子目录, 清理它无需扫描海量段文件
            tmp_dir = self._name("tmp")
            try:
                for name in os.listdir(tmp_dir):
                    try:
                        os.unlink(os.path.join(tmp_dir, name))
                    except OSError:
                        pass
            except FileNotFoundError:
                pass

            head_rev, next_segnum = self._read_head()
            if fixed_revision is not None:
                if not _is_int(fixed_revision) or fixed_revision < 0:
                    raise ValueError("revision 必须为非负整数")
                if fixed_revision > head_rev:
                    raise KeyError(fixed_revision)
            log = self._read_seglog(head_rev, truncate=not readonly)
            self._head_rev = head_rev
            self._next_segnum = next_segnum
            self._seglog = log
            self.tag_names, self.tag_map = self._read_tags()

            view = head_rev if fixed_revision is None else fixed_revision
            # 段栈只保存轻量引用; 完整段对象在查询真正读文件时惰性创建,
            # 因此打开库与深栈规模无关, 不逐段 stat / 实例化。
            stack = [_SegRef(num, rev, idmin, idmax)
                     for rev, num, idmin, idmax in reversed(log)
                     if rev <= view]
            self._view_rev = view
            self._view_stack = stack
        finally:
            fcntl.flock(lock.fileno(), fcntl.LOCK_UN)
            lock.close()
        # 仅固定版次 (只读) 句柄自动保留该版次; 读写句柄看最新版次,
        # 不自动固定, 否则 compact 会因自固定而无法回收任何旧段。
        if readonly:
            self._pin(view)

    def _make_segment(self, num, rev, idmin, idmax):
        mat_path = self._mat_path(num)
        # _Segment.post_path 仍用 % tagid 模板, 这里给出带占位符的串
        bucket = self._bucket_dir(num)
        post_tpl = os.path.join(bucket, f"seg-{num:06d}.post-%03d")
        seg = _Segment(num, rev, idmin, idmax, mat_path, post_tpl)
        self._segments[num] = seg
        return seg

    def _ensure_segment(self, ref):
        """把轻量段引用升级为完整段对象 (带缓存)。"""
        seg = self._segments.get(ref.num)
        if seg is None:
            seg = self._make_segment(ref.num, ref.rev, ref.idmin, ref.idmax)
        return seg

    def _tag_segments(self, tagid):
        cached = self._tagseg_cache.get(tagid)
        if cached is not None:
            return cached
        path = self._name("tagseg", f"{tagid:03d}")
        out = []
        try:
            data = self._read_whole(path)
        except FileNotFoundError:
            self._tagseg_cache[tagid] = out
            return out
        known = {s.num for s in self._view_stack}
        for i in range(0, (len(data) // _TAGSEG_REC.size) *
                       _TAGSEG_REC.size, _TAGSEG_REC.size):
            rev, num = _TAGSEG_REC.unpack(data[i:i + _TAGSEG_REC.size])
            if rev <= self._view_rev and num in known:
                out.append((rev, num))
        out.sort()
        self._tagseg_cache[tagid] = out
        return out

    # -- 写入 --------------------------------------------------------------

    def apply(self, changes):
        if self._closed:
            raise ValueError("库已关闭")
        if self.readonly:
            raise ValueError("当前库固定在只读版次, 不能提交修改")
        if not isinstance(changes, dict) or not changes:
            raise ValueError("changes 必须为非空字典")

        # 完整参数校验 (先于任何磁盘操作)
        norm = []
        new_tag_names = set()
        for material_id, spec in changes.items():
            if not _is_int(material_id) or not (0 <= material_id < _MAX_ID):
                raise ValueError("资料号必须为 [0, 2^63) 范围内的整数")
            if spec is None:
                norm.append((material_id, None, None))
                continue
            if not isinstance(spec, (tuple, list)) or len(spec) != 2:
                raise ValueError(
                    "变更值必须为 None 或 (整数排序值, 标签字符串列表)")
            sort_value, tags = spec
            if not _is_int(sort_value) or \
                    not (_MIN_VALUE <= sort_value <= _MAX_VALUE):
                raise ValueError("排序值必须为 64 位有符号整数")
            if not isinstance(tags, (list, tuple)) or not (1 <= len(tags) <= 8):
                raise ValueError("标签列表必须包含 1 到 8 个标签字符串")
            tag_set = set()
            for tag in tags:
                if not isinstance(tag, str) or not tag:
                    raise ValueError("标签必须为非空字符串")
                if "\x00" in tag:
                    raise ValueError("标签不能包含 NUL 字符")
                if tag in tag_set:
                    raise ValueError("同一批次内标签不可重复")
                tag_set.add(tag)
                if tag not in self.tag_map:
                    new_tag_names.add(tag)
            norm.append((material_id, sort_value, tuple(sorted(tag_set))))

        lock = self._lock(exclusive=True)
        try:
            head_rev, next_segnum = self._read_head()
            tag_names, tag_map = self._read_tags()
            fresh_new = {t for t in new_tag_names if t not in tag_map}
            if len(tag_names) + len(fresh_new) > _MAX_TAGS:
                raise ValueError(f"标签总数不能超过 {_MAX_TAGS} 种")
            for name in sorted(fresh_new):
                tag_map[name] = len(tag_names)
                tag_names.append(name)

            new_rev = head_rev + 1
            segnum = next_segnum
            bucket = self._bucket_dir(segnum)
            os.makedirs(bucket, exist_ok=True)
            os.makedirs(self._name("tmp"), exist_ok=True)
            mat_path = self._mat_path(segnum)
            post_tpl = os.path.join(bucket, f"seg-{segnum:06d}.post-%03d")
            tmp_mat = self._tmp_path(
                f"seg-tmp-{os.getpid()}-{segnum}.mat")

            norm.sort(key=lambda item: item[0])
            idmin = norm[0][0]
            idmax = norm[-1][0]
            postings = {}  # tagid -> array(I), 按资料号升序追加

            fd = os.open(tmp_mat, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o644)
            try:
                os.write(fd, _MAT_HEADER.pack(_MAT_STRIDE))
                index = []
                offset = _MAT_HEADER.size
                for record_no, (material_id, sort_value, tags) in enumerate(norm):
                    if record_no % _MAT_STRIDE == 0:
                        index.append((material_id, offset))
                    if tags is None:
                        blob = struct.pack("<QqBB6x", material_id, 0, 0,
                                           _FLAG_TOMBSTONE)
                    else:
                        tag_ids = [tag_map[t] for t in tags]
                        blob = struct.pack("<QqBB6x", material_id,
                                           sort_value, len(tag_ids), 0)
                        blob += bytes(tag_ids)
                        pad = _record_size(len(tag_ids)) - len(blob)
                        if pad:
                            blob += b"\x00" * pad
                        for tid in tag_ids:
                            postings.setdefault(tid, array.array("I")).append(
                                material_id)
                    os.write(fd, blob)
                    offset += len(blob)
                index_offset = offset
                for material_id, rec_offset in index:
                    os.write(fd, _MAT_IDX_ENTRY.pack(material_id, rec_offset))
                os.write(fd, _MAT_FOOTER.pack(index_offset, len(index)))
                os.fsync(fd)
            finally:
                os.close(fd)

            written_post = sorted(postings)
            try:
                for tid in written_post:
                    ids = postings[tid]
                    tmp_post = self._tmp_path(
                        f"post-{segnum:06d}-{tid:03d}.tmp-{os.getpid()}")
                    with open(tmp_post, "wb") as f:
                        f.write(_POST_HEADER.pack(len(ids)))
                        f.write(ids.tobytes())
                        f.flush()
                        os.fsync(f.fileno())
                    os.replace(tmp_post, post_tpl % tid)
                os.replace(tmp_mat, mat_path)
                _fsync_dir(bucket)
            except BaseException:
                try:
                    os.unlink(tmp_mat)
                except OSError:
                    pass
                raise

            # 段日志与每标签段清单; 此时若崩溃, HEAD 未切换 => 整批不可见
            with open(self._name("seglog"), "ab") as f:
                f.write(_LOG_REC.pack(new_rev, segnum, idmin, idmax))
                f.flush()
                os.fsync(f.fileno())
            os.makedirs(self._name("tagseg"), exist_ok=True)
            for tid in written_post:
                with open(self._name("tagseg", f"{tid:03d}"), "ab") as f:
                    f.write(_TAGSEG_REC.pack(new_rev, segnum))
                    f.flush()
                    os.fsync(f.fileno())
            if fresh_new:
                _atomic_write(
                    self._name("tags.json"),
                    json.dumps(tag_names, ensure_ascii=False,
                               separators=(",", ":")).encode("utf-8"))
            _atomic_write(self._name("HEAD"),
                          _HEAD_REC.pack(new_rev, segnum + 1))
        finally:
            fcntl.flock(lock.fileno(), fcntl.LOCK_UN)
            lock.close()

        # 进程内状态前移到新版次
        self._head_rev = new_rev
        self._next_segnum = segnum + 1
        self.tag_names = tag_names
        self.tag_map = tag_map
        self._seglog.append((new_rev, segnum, idmin, idmax))
        # 段栈插入轻量引用; 同时实例化并缓存, 供本句柄后续查询直接命中
        self._make_segment(segnum, new_rev, idmin, idmax)
        self._view_stack.insert(0, _SegRef(segnum, new_rev, idmin, idmax))
        self._tagseg_cache.clear()
        self._view_rev = new_rev
        return new_rev

    # -- 版次保留 ----------------------------------------------------------

    def retain(self):
        if self._closed:
            raise ValueError("库已关闭")
        rev = self._view_rev
        self._pin(rev)
        self._frozen = True          # 固定版次: 之后查询不再随并发提交漂移
        return rev

    def release(self, revision):
        if self._closed:
            raise ValueError("库已关闭")
        if not _is_int(revision):
            raise ValueError("revision 必须为非负整数")
        if revision not in self._my_pins:
            raise KeyError(revision)
        self._release_local(revision)
        # 读写句柄在本句柄不再持有任何版次保留后, 恢复跟随最新版次
        if not self.readonly and not self._my_pins:
            self._frozen = False
        return None

    def _release_local(self, revision):
        # 与一次 retain 对应: 内部计数减一, 归零即释放锁文件
        self._unpin(revision, 1)

    # -- 整理 --------------------------------------------------------------

    def compact(self):
        if self._closed:
            raise ValueError("库已关闭")
        if self.readonly:
            raise ValueError("当前库固定在只读版次, 不能执行整理")
        lock = self._lock(exclusive=True)
        try:
            head_rev, next_segnum = self._read_head()
            if head_rev == 0:
                return None
            log = self._read_seglog(head_rev, truncate=True)
            tag_names, tag_map = self._read_tags()

            # 快速路径: 段栈已是单段 (此前 compact 已合并), 无需重新归并,
            # 仅清理分桶目录中不被段日志引用的孤儿段文件。
            referenced = {num for _rev, num, _i, _x in log}
            if len(referenced) == 1:
                self._reap_orphan_segments(referenced)
                self._reap_stale_pin_files()
                _fsync_dir(self.path)
                return None

            # 当前仍被任何进程保留的版次 (flock 锁文件探测)
            protected_revs = {
                rev for rev in {e[0] for e in log} | {head_rev}
                if self._is_revision_pinned(rev)
            }
            # 段栈轻量引用升级为完整段 (compact 需逐段读取, 此时才实例化)
            old_stack = [
                self._ensure_segment(
                    _SegRef(num, rev, idmin, idmax))
                for rev, num, idmin, idmax in reversed(log)
            ]

            new_rev = head_rev + 1
            segnum = next_segnum
            bucket = self._bucket_dir(segnum)
            os.makedirs(bucket, exist_ok=True)
            os.makedirs(self._name("tmp"), exist_ok=True)
            tmp_mat = self._tmp_path(f"seg-tmp-{os.getpid()}-{segnum}.mat")
            mat_path = self._mat_path(segnum)
            post_tpl = os.path.join(bucket, f"seg-{segnum:06d}.post-%03d")

            # k 路归并全部段, 新段 (age 小) 覆盖旧段, 丢弃墓碑
            records = []           # (id, value, tag_ids 元组)
            postings = {}          # tagid -> array(I)
            idmin, idmax = _U64_MAX, 0
            heap = []
            for age, seg in enumerate(old_stack):
                it = iter(seg.material_iter(self))
                try:
                    first = next(it)
                except StopIteration:
                    continue
                heap.append([first[0], age, it, first])
            heapq.heapify(heap)
            while heap:
                material_id = heap[0][0]
                best_age = None
                best_record = None
                while heap and heap[0][0] == material_id:
                    entry = heapq.heappop(heap)
                    if best_age is None or entry[1] < best_age:
                        best_age = entry[1]
                        best_record = entry[3]
                    try:
                        nxt = next(entry[2])
                        entry[0] = nxt[0]
                        entry[3] = nxt
                        heapq.heappush(heap, entry)
                    except StopIteration:
                        pass
                mid, value, flags, tags = best_record
                if flags & _FLAG_TOMBSTONE:
                    continue
                records.append((mid, value, tags))
                idmin = min(idmin, mid)
                idmax = max(idmax, mid)
                for tid in tags:
                    postings.setdefault(tid, array.array("I")).append(mid)

            # 写新资料段
            fd = os.open(tmp_mat, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o644)
            try:
                os.write(fd, _MAT_HEADER.pack(_MAT_STRIDE))
                index = []
                offset = _MAT_HEADER.size
                for record_no, (material_id, sort_value, tags) in enumerate(records):
                    if record_no % _MAT_STRIDE == 0:
                        index.append((material_id, offset))
                    blob = struct.pack("<QqBB6x", material_id, sort_value,
                                       len(tags), 0) + bytes(tags)
                    pad = _record_size(len(tags)) - len(blob)
                    if pad:
                        blob += b"\x00" * pad
                    os.write(fd, blob)
                    offset += len(blob)
                index_offset = offset
                for material_id, rec_offset in index:
                    os.write(fd, _MAT_IDX_ENTRY.pack(material_id, rec_offset))
                os.write(fd, _MAT_FOOTER.pack(index_offset, len(index)))
                os.fsync(fd)
            finally:
                os.close(fd)

            written_post = sorted(postings)
            for tid in written_post:
                ids = postings[tid]
                tmp_post = self._tmp_path(
                    f"post-{segnum:06d}-{tid:03d}.tmp-{os.getpid()}")
                with open(tmp_post, "wb") as f:
                    f.write(_POST_HEADER.pack(len(ids)))
                    f.write(ids.tobytes())
                    f.flush()
                    os.fsync(f.fileno())
                os.replace(tmp_post, post_tpl % tid)
            os.replace(tmp_mat, mat_path)
            _fsync_dir(bucket)

            # 受保护版次: 任何被保留版次可见的段都不能删
            keep_segnums = set()
            for rev, num, _imin, _imax in log:
                if any(rev <= p for p in protected_revs):
                    keep_segnums.add(num)
            keep_segnums.add(segnum)
            new_idmin = idmin if records else _U64_MAX
            new_idmax = idmax if records else 0

            with open(self._name("seglog"), "ab") as f:
                f.write(_LOG_REC.pack(new_rev, segnum, new_idmin, new_idmax))
                f.flush()
                os.fsync(f.fileno())
            os.makedirs(self._name("tagseg"), exist_ok=True)
            for tid in written_post:
                with open(self._name("tagseg", f"{tid:03d}"), "ab") as f:
                    f.write(_TAGSEG_REC.pack(new_rev, segnum))
                    f.flush()
                    os.fsync(f.fileno())
            _atomic_write(self._name("HEAD"),
                          _HEAD_REC.pack(new_rev, segnum + 1))

            # 重建段日志 (仅保留受保护版次需要的历史 + 新段)
            new_log = [(rev, num, imin, imax)
                       for rev, num, imin, imax in log
                       if num in keep_segnums]
            new_log.append((new_rev, segnum, new_idmin, new_idmax))
            _atomic_write(self._name("seglog"),
                          b"".join(_LOG_REC.pack(*e) for e in new_log))

            # 重建每标签段清单
            kept = {e[1] for e in new_log}
            tag_dir = self._name("tagseg")
            for name in os.listdir(tag_dir):
                path = os.path.join(tag_dir, name)
                entries = []
                with open(path, "rb") as f:
                    data = f.read()
                for i in range(0, (len(data) // _TAGSEG_REC.size) *
                               _TAGSEG_REC.size, _TAGSEG_REC.size):
                    rev, num = _TAGSEG_REC.unpack(
                        data[i:i + _TAGSEG_REC.size])
                    if num in kept:
                        entries.append((rev, num))
                entries = sorted(set(entries))
                if entries:
                    _atomic_write(
                        path, b"".join(_TAGSEG_REC.pack(*e) for e in entries))
                else:
                    os.unlink(path)

            # 删除不再受保护的旧段文件; 按分桶目录遍历, 每个桶只含少量段
            drop_nums = {num for _r, num, _i, _x in log
                         if num not in keep_segnums}
            if drop_nums:
                drop_by_bucket = {}
                for num in drop_nums:
                    drop_by_bucket.setdefault(num // _SEG_BUCKET, set()).add(num)
                for bucket_id, nums in drop_by_bucket.items():
                    bdir = self._name("seg", f"{bucket_id:05d}")
                    prefixes = tuple(f"seg-{num:06d}." for num in nums)
                    try:
                        names = os.listdir(bdir)
                    except FileNotFoundError:
                        continue
                    for name in names:
                        if name.startswith(prefixes):
                            try:
                                os.unlink(os.path.join(bdir, name))
                            except FileNotFoundError:
                                pass
            # 兜底清扫: 删去任何不被新段日志引用的孤儿段 (如上次中断遗留)
            self._reap_orphan_segments(kept)
            self._reap_stale_pin_files()
            _fsync_dir(self.path)
        finally:
            fcntl.flock(lock.fileno(), fcntl.LOCK_UN)
            lock.close()

        # 重新装载内存状态 (段栈回到轻量引用, 完整段缓存清空)
        self._segments.clear()
        self._mat_index_cache.clear()
        self._tagseg_cache.clear()
        self._seglog = self._read_seglog(new_rev, truncate=False)
        self._head_rev = new_rev
        self._next_segnum = segnum + 1
        self._view_rev = new_rev
        self._view_stack = [
            _SegRef(num, rev, idmin, idmax)
            for rev, num, idmin, idmax in reversed(self._seglog)
            if rev <= new_rev
        ]
        return None

    # -- 查询 --------------------------------------------------------------

    def _refresh_if_changed(self):
        """读写句柄感知其他进程的并发提交; 固定 / 冻结版次不漂移。"""
        if self.readonly or self._frozen:
            return
        head_rev, _next = self._read_head()
        if head_rev == self._view_rev:
            return
        log = self._read_seglog(head_rev, truncate=False)
        tag_names, tag_map = self._read_tags()
        stack = [_SegRef(num, rev, idmin, idmax)
                 for rev, num, idmin, idmax in reversed(log)
                 if rev <= head_rev]
        self._seglog = log
        self._head_rev = head_rev
        self.tag_names = tag_names
        self.tag_map = tag_map
        self._view_rev = head_rev
        self._view_stack = stack
        self._tagseg_cache.clear()

    def query(self, required, excluded, offset, limit):
        if self._closed:
            raise ValueError("库已关闭")
        if not isinstance(required, (list, tuple, set)) or \
                not isinstance(excluded, (list, tuple, set)):
            raise ValueError("required / excluded 必须为标签字符串序列")
        for tag in list(required) + list(excluded):
            if not isinstance(tag, str) or not tag:
                raise ValueError("标签必须为非空字符串")
        if not _is_int(offset) or offset < 0:
            raise ValueError("offset 必须为非负整数")
        if not _is_int(limit) or limit < 0:
            raise ValueError("limit 必须为非负整数")

        self._refresh_if_changed()

        req_ids, exc_ids = set(), set()
        for tag in required:
            tid = self.tag_map.get(tag)
            if tid is None:
                return 0, []          # 未知所需标签 => 必然无命中
            req_ids.add(tid)
        for tag in excluded:
            tid = self.tag_map.get(tag)
            if tid is not None:
                exc_ids.add(tid)

        stack = self._view_stack

        if req_ids:
            # 候选段 = 同时含全部所需标签的段 (按段栈新 -> 旧)
            candidate_sets = []
            for tid in req_ids:
                entries = self._tag_segments(tid)
                segnums = {num for _rev, num in entries}
                if not segnums:
                    return 0, []
                candidate_sets.append(segnums)
            common = set.intersection(*candidate_sets)
            if not common:
                return 0, []
            # 仅对真正含所需标签的段升级为完整段 (冷查询下数量极少)
            ordered = [self._ensure_segment(seg)
                       for seg in stack if seg.num in common]

            # 选全局最稀有所需标签作为驱动 (倒排总条数最小)
            driver = min(
                req_ids,
                key=lambda tid: sum(seg.post_count(self, tid)
                                    for seg in ordered))

            seen = set()
            survivors = []
            for seg in ordered:
                for material_id in seg.post_iter(self, driver):
                    if material_id in seen:
                        continue
                    seen.add(material_id)
                    # 解析该资料在版次快照中的最新状态 (跨段覆盖)
                    record = None
                    for ref in stack:
                        if material_id < ref.idmin or \
                                material_id > ref.idmax:
                            continue
                        found = self._ensure_segment(ref).lookup(
                            self, material_id)
                        if found is not None:
                            record = found
                            break
                    if record is None:
                        continue
                    sort_value, flags, tags = record
                    if flags & _FLAG_TOMBSTONE:
                        continue
                    tag_set = set(tags)
                    if not req_ids.issubset(tag_set):
                        continue
                    if tag_set & exc_ids:
                        continue
                    survivors.append((sort_value, material_id))
        else:
            # 无所需标签: 对段栈做 k 路归并 (全量查询, 需升级所有段)
            heap = []
            for age, ref in enumerate(stack):
                seg = self._ensure_segment(ref)
                it = iter(seg.material_iter(self))
                try:
                    first = next(it)
                except StopIteration:
                    continue
                heap.append([first[0], age, it, first])
            heapq.heapify(heap)
            survivors = []
            while heap:
                material_id = heap[0][0]
                best_age = None
                best_record = None
                while heap and heap[0][0] == material_id:
                    entry = heapq.heappop(heap)
                    if best_age is None or entry[1] < best_age:
                        best_age = entry[1]
                        best_record = entry[3]
                    try:
                        nxt = next(entry[2])
                        entry[0] = nxt[0]
                        entry[3] = nxt
                        heapq.heappush(heap, entry)
                    except StopIteration:
                        pass
                _mid, sort_value, flags, tags = best_record
                if flags & _FLAG_TOMBSTONE:
                    continue
                if set(tags) & exc_ids:
                    continue
                survivors.append((sort_value, material_id))

        survivors.sort(key=lambda pair: (pair[0], pair[1]))
        total = len(survivors)
        page = [mid for _value, mid in survivors[offset:offset + limit]] \
            if limit else []
        return total, page

    # -- 关闭 --------------------------------------------------------------

    def close(self):
        if self._closed:
            return None
        self._closed = True
        for rev, count in list(self._my_pins.items()):
            self._unpin(rev, count)
        self._my_pins.clear()
        for fd in self._fd_cache.values():
            try:
                os.close(fd)
            except OSError:
                pass
        self._fd_cache.clear()
        return None

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, tb):
        self.close()


def open_store(path, revision=None):
    """打开 (或创建) 一个本地标引库。

    ``revision`` 为 None 时以读写方式打开当前最新版次;
    给定整数版次时以只读方式固定在该版次, 未知版次抛出 KeyError。
    """
    if not isinstance(path, (str, os.PathLike)):
        raise ValueError("path 必须为路径字符串")
    if revision is not None and (not _is_int(revision) or revision < 0):
        raise ValueError("revision 必须为 None 或非负整数")
    return _Store(path, revision)
