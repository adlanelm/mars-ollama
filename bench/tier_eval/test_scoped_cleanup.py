"""Run within delegated_scope.py; verifies actual kernel timeout and OOM cleanup."""
import os
import pathlib
import subprocess
import sys
import time
import unittest
import uuid

from bounded_capture import run
from owned_monitor import configure_limits, oom_counts

PARENT = os.environ.get('TIER_DELEGATED_PARENT')
EXEC = str(pathlib.Path(__file__).with_name('scoped_exec.py').resolve())


@unittest.skipUnless(PARENT, 'requires delegated cgroup')
class ScopedCleanup(unittest.TestCase):
    def setUp(self):
        self.group = pathlib.Path(PARENT) / ('tier-cleanup-test-' + uuid.uuid4().hex)
        self.group.mkdir()
        configure_limits(self.group, 64 * 1024**2, 32, 100000)
        (self.group / 'memory.swap.max').write_text('0')

    def tearDown(self):
        (self.group / 'cgroup.kill').write_text('1')
        deadline = time.monotonic() + 5
        while 'populated 1' in (self.group / 'cgroup.events').read_text():
            if time.monotonic() >= deadline:
                self.fail('cgroup remains populated')
            time.sleep(.05)
        self.group.rmdir()
        self.assertFalse(self.group.exists())

    def command(self, code):
        return [sys.executable, EXEC, str(self.group), sys.executable, '-c', code]

    def test_timeout(self):
        with self.assertRaises(subprocess.TimeoutExpired):
            run(self.command('import subprocess,time; subprocess.Popen(["sleep","30"], start_new_session=True); time.sleep(30)'), timeout=1)

    def test_oom(self):
        before = oom_counts(self.group)
        p = run(self.command('a=[]\nwhile True: a.append(bytearray(1024*1024))'), timeout=15)
        after = oom_counts(self.group)
        self.assertNotEqual(p.returncode, 0)
        self.assertNotEqual(after, before, (before, after))


if __name__ == '__main__':
    unittest.main()
