import io
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch
import owned_monitor as m


class MonitorTests(unittest.TestCase):
    def setUp(self):
        self.good = dict(available=8*m.GIB, gtt_used=1, gtt_total=20*m.GIB,
                         vram_used=1, vram_total=16*m.GIB, psi=0, gpu_busy_percent=0)

    def test_thresholds(self):
        self.assertIsNone(m.violation(self.good))
        for k, v, reason in [('available', 5*m.GIB-1, 'low-memory'),
                              ('gtt_used', 10*m.GIB+1, 'high-gtt'),
                              ('psi', 10.1, 'high-psi'),
                              ('vram_used', 15*m.GIB, 'low-vram')]:
            with self.subTest(k=k):
                self.assertEqual(m.violation(dict(self.good, **{k: v})), reason)

    def test_missing_telemetry_fails(self):
        with tempfile.TemporaryDirectory() as d:
            with self.assertRaises(OSError): m.sample(Path(d), Path(d))

    def test_identity_limits_and_oom_guards(self):
        with tempfile.TemporaryDirectory() as d:
            root = Path(d)
            (root/'0000:03:00.0').mkdir()
            (root/'device').symlink_to(root/'0000:03:00.0')
            m.verify_pci(root, '0000:03:00.0')
            with self.assertRaises(ValueError): m.verify_pci(root, '0000:04:00.0')
            for name in ('memory.max', 'pids.max', 'cpu.max'):
                (root/name).touch()
            m.configure_limits(root, 1024, 4, 50000)
            self.assertEqual((root/'cpu.max').read_text(), '50000 100000')
            with self.assertRaises(ValueError): m.configure_limits(root, 0, 4, 50000)
            (root/'memory.events').write_text('oom 1\noom_kill 2\n')
            self.assertEqual(m.oom_counts(root), (1, 2))
            (root/'memory.events').write_text('oom 1\n')
            with self.assertRaises(KeyError): m.oom_counts(root)

    def test_abort_kills_only_owned_cgroup(self):
        # Emulate kernel cgroup control files; no real process or GPU is touched.
        with tempfile.TemporaryDirectory() as d:
            root = Path(d)
            real_mkdir, real_rmdir = Path.mkdir, Path.rmdir
            killed = []
            def mkdir(path, *a, **kw):
                real_mkdir(path, *a, **kw)
                for name, value in [('cgroup.procs', ''), ('cgroup.kill', ''), ('memory.current', '42')]:
                    (path/name).write_text(value)
            def rmdir(path):
                killed.append((path/'cgroup.kill').read_text())
                for item in path.iterdir(): item.unlink()
                real_rmdir(path)
            class Child:
                def poll(self): return None
                def wait(self, timeout): return -9
            low = dict(self.good, available=1)
            log = io.StringIO()
            with patch.object(Path, 'mkdir', mkdir), patch.object(Path, 'rmdir', rmdir), \
                 patch.object(m, 'sample', side_effect=[self.good, low]), \
                 patch.object(m.subprocess, 'Popen', return_value=Child()):
                rc = m.run(root, root, log, 10, .01, ['dummy'])
            self.assertEqual(rc, 1)
            self.assertEqual(killed, ['1'])
            self.assertIn('low-memory', log.getvalue())
            self.assertEqual(list(root.iterdir()), [])

if __name__ == '__main__': unittest.main()
