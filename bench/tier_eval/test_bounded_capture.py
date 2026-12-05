import os
import pathlib
import subprocess
import sys
import tempfile
import unittest

from bounded_capture import CaptureLimitExceeded, run


class BoundedCaptureTests(unittest.TestCase):
    def test_output_overflow(self):
        with self.assertRaises(CaptureLimitExceeded):
            run([sys.executable, '-c', 'import os; os.write(1, b"x" * 100000)'], timeout=3, limit=1024)

    def test_timeout_kills_process_group(self):
        with tempfile.TemporaryDirectory() as d:
            pidfile = pathlib.Path(d) / 'pid'
            code = ('import subprocess,time; p=subprocess.Popen(["sleep","30"]); '
                    f'open({str(pidfile)!r},"w").write(str(p.pid)); time.sleep(30)')
            with self.assertRaises(subprocess.TimeoutExpired):
                run([sys.executable, '-c', code], timeout=1)
            pid = int(pidfile.read_text())
            # A killed orphan may briefly remain as a zombie until reaped by init.
            stat = pathlib.Path(f'/proc/{pid}/stat')
            if stat.exists():
                self.assertEqual(stat.read_text().split(') ')[1][0], 'Z')

    def test_captures_both_streams(self):
        p = run([sys.executable, '-c', 'import sys; print("out"); print("err",file=sys.stderr)'], timeout=3)
        self.assertEqual((p.returncode, p.stdout, p.stderr), (0, 'out\n', 'err\n'))


if __name__ == '__main__':
    unittest.main()
