import os
import pathlib
import pickle
import stat
import sys
import tempfile
import unittest

from ddump import common


class TestCacheSecurity(unittest.TestCase):
    @unittest.skipIf(not hasattr(os, "getuid"), "POSIX ownership/mode checks only")
    def test_temp_dir_is_user_scoped_and_private(self):
        shared_dir = pathlib.Path(tempfile.gettempdir()) / "ddump"
        self.assertNotEqual(common.TEMP_DIR, shared_dir)
        st = os.lstat(common.TEMP_DIR)
        self.assertTrue(stat.S_ISDIR(st.st_mode))
        self.assertFalse(stat.S_ISLNK(st.st_mode))
        self.assertEqual(st.st_uid, os.getuid())
        self.assertEqual(stat.S_IMODE(st.st_mode) & 0o077, 0)

    def test_write_and_read_obj_roundtrip_private_mode(self):
        with tempfile.TemporaryDirectory() as td:
            p = pathlib.Path(td) / "sample.tmp"
            payload = {"a": [1, 2, 3]}
            common.write_obj(payload, p)
            if hasattr(os, "getuid"):
                mode = stat.S_IMODE(os.lstat(p).st_mode)
                self.assertEqual(mode & 0o077, 0)
            self.assertEqual(common.read_obj(p), payload)

    @unittest.skipIf(not hasattr(os, "getuid"), "POSIX mode/symlink checks only")
    def test_read_obj_rejects_symlink_and_group_writable_file(self):
        with tempfile.TemporaryDirectory() as td:
            td_path = pathlib.Path(td)
            target = td_path / "real.tmp"
            with open(target, "wb") as f:
                pickle.dump({"ok": True}, f)
            os.chmod(target, 0o600)

            link = td_path / "link.tmp"
            os.symlink(target, link)
            with self.assertRaises(PermissionError):
                common.read_obj(link)

            os.chmod(target, 0o666)
            with self.assertRaises(PermissionError):
                common.read_obj(target)

    @unittest.skipIf(not hasattr(os, "getuid"), "POSIX symlink checks only")
    def test_init_temp_dir_rejects_symlink(self):
        with tempfile.TemporaryDirectory() as td:
            td_path = pathlib.Path(td)
            real = td_path / "real_dir"
            real.mkdir()
            fake = td_path / f"ddump-{os.getuid()}"
            os.symlink(real, fake)
            with self.assertRaises(PermissionError):
                common._init_temp_dir(td_path)


if __name__ == "__main__":
    unittest.main()
