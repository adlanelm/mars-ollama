"""CPU-only ownership and fail-closed checks; not GPU authorization."""
import io
import json
import subprocess
import unittest
from unittest.mock import patch
import docker_guard


class Lifecycle(unittest.TestCase):
    def test_removes_only_created_container_on_oom(self):
        calls = []
        cid = 'a' * 64
        def docker(*args, **kwargs):
            calls.append(args)
            if args[0] == 'create':
                return subprocess.CompletedProcess(args, 0, cid + '\n', '')
            if args[0] == 'inspect':
                return subprocess.CompletedProcess(args, 0, json.dumps({'Running': False, 'OOMKilled': True, 'ExitCode': 137}), '')
            return subprocess.CompletedProcess(args, 0, '', '')
        with patch.object(docker_guard, 'docker', side_effect=docker), patch.object(docker_guard, 'verify_pci'), patch.object(docker_guard, 'sample', return_value={}), patch.object(docker_guard, 'violation', return_value=None):
            with self.assertRaisesRegex(RuntimeError, 'container-oom'):
                docker_guard.run('local-image', ['/bin/true'], 5, io.StringIO(), None, 'pci')
        self.assertIn(('rm', '-f', cid), calls)
        self.assertEqual(sum(call[0] == 'rm' for call in calls), 1)

    def test_missing_telemetry_never_creates_container(self):
        with patch.object(docker_guard, 'docker') as docker, patch.object(docker_guard, 'verify_pci'), patch.object(docker_guard, 'sample', side_effect=OSError('missing telemetry')):
            with self.assertRaises(OSError):
                docker_guard.run('local-image', ['/bin/true'], 5, io.StringIO(), None, 'pci')
            docker.assert_not_called()
