#!/usr/bin/env python
# -*- coding: utf-8 -*-
# @Author     :wukan
# @License    :(C) Copyright 2022
# @Date       :2022-04-11
import errno
import hashlib
import os
import pathlib
import pickle
import stat
import tempfile
from typing import Optional

from loguru import logger

FILE_SUFFIX = '.parquet'  # 文件后缀名
TEMP_SUFFIX = '.tmp'  # 临时文件后缀名
KEY_SEP_ID = '__'  # 文件名分隔符。注意:KEY中不要出现__否则无法区分。KEY中出现双下划线的概率比单下载线的概率低很多
START_SEP_END = '__'  # 文件名分隔符。用于区分开始时间与结束时间。
OLD_DATA_DAY = 86400 * 10  # N天前的老数据认为不再更新，不需要重复下载。最长放9天


def _init_temp_dir(base_dir: Optional[pathlib.Path] = None) -> pathlib.Path:
    """Create and validate a user-private cache directory (0o700 on POSIX)."""
    if base_dir is not None:
        root = pathlib.Path(base_dir)
    elif os.environ.get('DDUMP_TEMP_DIR'):
        root = pathlib.Path(os.environ['DDUMP_TEMP_DIR'])
    else:
        root = pathlib.Path(tempfile.gettempdir())

    if hasattr(os, 'getuid'):
        target = root / f'ddump-{os.getuid()}'
        try:
            os.mkdir(target, 0o700)
        except FileExistsError:
            pass
        st = os.lstat(target)
        if stat.S_ISLNK(st.st_mode) or not stat.S_ISDIR(st.st_mode):
            raise PermissionError(f'Cache directory is not a regular directory: {target}')
        if st.st_uid != os.getuid():
            raise PermissionError(f'Cache directory is not owned by current user: {target}')
        if stat.S_IMODE(st.st_mode) & 0o077:
            os.chmod(target, 0o700)
            st = os.lstat(target)
            if stat.S_IMODE(st.st_mode) & 0o077:
                raise PermissionError(f'Cache directory has insecure permissions: {target}')
        return target

    target = root / 'ddump'
    target.mkdir(parents=True, exist_ok=True)
    return target


TEMP_DIR = _init_temp_dir()  # C:\Users\Kan\AppData\Local\Temp\ddump
logger.info(TEMP_DIR)


def get_key(func_name: str, args, kwargs, ext: str) -> pathlib.Path:
    # 将参数转换为字符串
    d = dict(func_name=func_name, args=args, kwargs=kwargs)

    # 计算 MD5
    return TEMP_DIR / (hashlib.md5(pickle.dumps(d)).hexdigest() + ext)


def write_obj(obj, path: pathlib.Path) -> None:
    path = pathlib.Path(path)
    fd, tmp_name = tempfile.mkstemp(dir=path.parent, prefix='.ddump_', suffix='.tmp')
    try:
        if hasattr(os, 'chmod'):
            os.chmod(tmp_name, 0o600)
        with os.fdopen(fd, 'wb') as f:
            pickle.dump(obj, f)
        os.replace(tmp_name, path)
    except Exception:
        pathlib.Path(tmp_name).unlink(missing_ok=True)
        raise


def read_obj(path: pathlib.Path):
    path = pathlib.Path(path)
    flags = os.O_RDONLY | getattr(os, 'O_BINARY', 0) | getattr(os, 'O_NOFOLLOW', 0)
    try:
        fd = os.open(path, flags)
    except FileNotFoundError:
        return None
    except OSError as exc:
        if exc.errno == errno.ELOOP:
            raise PermissionError(f'Refusing to load symlinked cache file: {path}') from exc
        raise

    try:
        st = os.fstat(fd)
        if not stat.S_ISREG(st.st_mode):
            raise PermissionError(f'Cache file is not a regular file: {path}')
        if hasattr(os, 'getuid'):
            if st.st_uid != os.getuid():
                raise PermissionError(f'Cache file is not owned by current user: {path}')
            if stat.S_IMODE(st.st_mode) & 0o022:
                raise PermissionError(f'Cache file is writable by group/other: {path}')
        with os.fdopen(fd, 'rb') as f:
            fd = -1
            return pickle.load(f)
    finally:
        if fd >= 0:
            os.close(fd)


def remove_obj(path: str) -> None:
    pathlib.Path(path).unlink(missing_ok=True)
