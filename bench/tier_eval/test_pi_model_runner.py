import io
import json
import pathlib
import tempfile
import unittest
from unittest import mock

import model_runner
import pi_model_runner


class CleanupTests(unittest.TestCase):
    def test_partial_agent_start_removes_group(self):
        with tempfile.TemporaryDirectory() as tmp:
            agent = pi_model_runner.Agent(pathlib.Path(tmp))
            def configure(group, *args):
                (group/'cgroup.kill').write_text('0')
                (group/'cgroup.events').write_text('populated 0')
                raise RuntimeError('limit setup failed')
            with mock.patch.object(pi_model_runner, 'configure_limits', configure):
                with self.assertRaisesRegex(RuntimeError, 'limit setup'):
                    agent.start(1234, io.StringIO())
            # Simulate the virtual cgroup files disappearing on rmdir.
            group = agent.group
            original = pathlib.Path.rmdir
            def rmdir(path):
                for child in path.iterdir(): child.unlink()
                original(path)
            with mock.patch.object(pathlib.Path, 'rmdir', rmdir): agent.close()
            self.assertFalse(group.exists())

    def test_preflight_failure_closes_agent_and_removes_owned_name(self):
        agent = mock.Mock()
        with mock.patch.object(model_runner, 'verify_pci', side_effect=RuntimeError('bad pci')), mock.patch.object(model_runner, 'docker') as docker:
            docker.return_value = mock.Mock(returncode=1, stderr='No such container')
            result = model_runner.run(io.StringIO(), agent=agent)
        self.assertEqual(result['status'], 'failed')
        agent.close.assert_called_once()
        self.assertTrue(docker.call_args.args[2].startswith('tier-model-'))

    def test_resource_abort_kills_worker_and_cleans_owned_resources(self):
        agent = mock.Mock()
        worker = agent.start.return_value
        worker.poll.return_value = None
        cid = 'a' * 64
        state = json.dumps({'Running': True, 'OOMKilled': False})
        def docker(*args, **kwargs):
            outputs = {'create': cid, 'port': '127.0.0.1:1234', 'inspect': state, 'top': 'PID\n', 'rm': ''}
            return mock.Mock(stdout=outputs.get(args[0], ''), stderr='', returncode=0)
        samples = [{'gpu_busy_percent': 0}, {'gpu_busy_percent': 0}, {'gpu_busy_percent': 0}]
        with mock.patch.object(model_runner, 'verify_pci'), mock.patch.object(model_runner, 'sample', side_effect=samples), mock.patch.object(model_runner, 'violation', side_effect=[None, None, 'resource-limit']), mock.patch.object(model_runner, 'active_clients', return_value=False), mock.patch.object(model_runner, 'gpu_model_servers', return_value=[]), mock.patch.object(model_runner, 'gpu_holders', return_value=set()), mock.patch.object(model_runner, 'docker', side_effect=docker) as d, mock.patch.object(model_runner, 'request'), mock.patch.object(model_runner.os, 'killpg') as kill, mock.patch.object(model_runner.time, 'sleep'):
            result = model_runner.run(io.StringIO(), agent=agent)
        self.assertIn('resource-limit', result['error'])
        kill.assert_called_once()
        worker.wait.assert_called_once()
        agent.close.assert_called_once()
        self.assertIn(mock.call('rm', '-f', cid, check=False), d.call_args_list)

    def test_cleanup_failure_forces_failed_result(self):
        agent = mock.Mock()
        agent.close.side_effect = RuntimeError('cleanup failed')
        with mock.patch.object(model_runner, 'verify_pci', side_effect=RuntimeError('bad pci')), mock.patch.object(model_runner, 'docker') as docker:
            docker.return_value = mock.Mock(returncode=1, stderr='No such container')
            result = model_runner.run(io.StringIO(), agent=agent)
        self.assertIn('cleanup failed', result['cleanup_error'])
        self.assertEqual(result['status'], 'failed')

if __name__ == '__main__': unittest.main()
