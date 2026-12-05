"""CPU-only actual Agent transport and kernel cgroup smoke; requires delegation."""
import http.server
import io
import json
import os
import pathlib
import threading
import time
import unittest
from unittest import mock

import pi_model_runner

from pi_model_runner import Agent
from test_pi_guest_mock import GUEST


@unittest.skipUnless(os.environ.get('TIER_DELEGATED_PARENT'), 'requires delegated scope')
class RealScope(unittest.TestCase):
    def test_agent_to_scripted_upstream_and_cleanup(self):
        fake = {}
        script = GUEST.split('s = http.server.HTTPServer')[0].replace("request['model'] == 'mock'", "request['model'] == 'tier-owned-model'")
        start = script.index("('bash', {'command':")
        end = script.index('})]', start) + 2
        script = script[:start] + "('bash', {'command': 'test -f output.txt'})" + script[end:]
        exec(script, fake)
        upstream = http.server.HTTPServer(('127.0.0.1', 0), fake['Handler'])
        threading.Thread(target=upstream.serve_forever, daemon=True).start()
        agent = Agent(pathlib.Path(os.environ['TIER_DELEGATED_PARENT']))
        output = io.StringIO()
        try:
            proc = agent.start(upstream.server_port, output)
            self.assertEqual((agent.group / 'memory.max').read_text().strip(), str(512 * 1024**2))
            self.assertEqual((agent.group / 'pids.max').read_text().strip(), '64')
            self.assertEqual(proc.wait(timeout=45), 0)
            agent.finish()
            self.assertEqual(json.loads(output.getvalue())['status'], 'passed', output.getvalue())
        finally:
            agent.close()
            if 'proc' in locals() and proc.stdout:
                proc.stdout.close()
            upstream.shutdown()
            upstream.server_close()
        self.assertFalse(agent.group.exists())

    def test_tmpfs_is_memory_charged_and_oom_is_reported(self):
        agent = Agent(pathlib.Path(os.environ['TIER_DELEGATED_PARENT']))
        code = "f=open('/work/flood','wb',buffering=0); b=b'x'*1048576\nwhile True: f.write(b)"
        proc = None
        try:
            with mock.patch.object(pi_model_runner, 'GUEST', code):
                proc = agent.start(9, io.StringIO())
            self.assertEqual((agent.group / 'memory.swap.max').read_text().strip(), '0')
            proc.wait(timeout=30)
            self.assertNotEqual(proc.returncode, 0)
        finally:
            try:
                with self.assertRaisesRegex(RuntimeError, 'agent cgroup OOM'):
                    agent.close()
            finally:
                if proc:
                    proc.stdout.close()
        self.assertFalse(agent.group.exists())

    def test_detached_descendant_cleanup(self):
        agent = Agent(pathlib.Path(os.environ['TIER_DELEGATED_PARENT']))
        code = "import subprocess,time; subprocess.Popen(['sleep','60'], start_new_session=True); time.sleep(60)"
        proc = None
        pids = []
        try:
            with mock.patch.object(pi_model_runner, 'GUEST', code):
                proc = agent.start(9, io.StringIO())
            deadline = time.monotonic() + 10
            while time.monotonic() < deadline:
                pids = [int(x) for x in (agent.group / 'cgroup.procs').read_text().split()]
                if len(pids) >= 2:
                    break
                time.sleep(.05)
            self.assertGreaterEqual(len(pids), 2)
        finally:
            agent.close()
            if proc:
                proc.wait(timeout=5)
                proc.stdout.close()
        self.assertFalse(agent.group.exists())
        for pid in pids:
            stat = pathlib.Path(f'/proc/{pid}/stat')
            if stat.exists():
                self.assertEqual(stat.read_text().split(') ')[1][0], 'Z')

if __name__ == '__main__':
    unittest.main()
