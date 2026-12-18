import json
import unittest
from unittest.mock import patch
import gsq_candidate_runner as runner


class DoclingLogClassifierTests(unittest.TestCase):
    def test_known_read_only_access_lines(self):
        for line in ('INFO:     172.18.0.1:60542 - "GET /health HTTP/1.1" 200 OK',
                     'INFO:     172.18.0.1:60542 - "GET /v1/models HTTP/1.1" 404 Not Found'):
            self.assertTrue(runner.docling_read_only_log(line), line)

    def test_conversion_and_unknown_lines_fail_closed(self):
        for line in ('INFO:     172.18.0.1:123 - "POST /v1/convert/file HTTP/1.1" 200 OK',
                     'INFO:     172.18.0.1:123 - "GET /health?convert=1 HTTP/1.1" 200 OK',
                     'INFO:     172.18.0.1:123 - "GET /v1/models HTTP/1.1" 200 OK',
                     'INFO: conversion started',
                     'INFO:     172.18.0.1:123 - "GET /health HTTP/1.1" 200 OK extra'):
            self.assertFalse(runner.docling_read_only_log(line), line)


class LifecycleTests(unittest.TestCase):
    def test_restore_when_activity_check_aborts(self):
        paused = {'value': False}
        calls = []
        def run(args, **kw):
            calls.append(args)
            if args[1] == 'pause': paused['value'] = True
            if args[1] == 'unpause': paused['value'] = False
        def docker(*args):
            if args[0] == 'ps': return ''
            return json.dumps([{'State': {'Paused': paused['value'], 'Running': True, 'Restarting': False}}])
        with patch.object(runner, 'quiet_before_pause'), patch.object(runner.activity, 'docker', side_effect=docker), patch.object(runner.subprocess, 'run', side_effect=run), patch.object(runner.activity, 'check_activity', side_effect=RuntimeError('competing job')):
            with self.assertRaisesRegex(RuntimeError, 'competing job'): runner.run()
        self.assertFalse(paused['value'])
        self.assertIn(['docker','unpause','docling-proxy'], calls)
        self.assertFalse(any(c[1] == 'run' for c in calls))

    def test_no_pause_when_quiet_check_fails(self):
        with patch.object(runner, 'quiet_before_pause', side_effect=RuntimeError('busy')), patch.object(runner.subprocess, 'run') as command:
            with self.assertRaisesRegex(RuntimeError, 'busy'): runner.run()
            command.assert_not_called()

    def test_candidate_removal_failure_still_restores(self):
        paused={'value':False}
        def command(args, **kw):
            if args[1]=='pause': paused['value']=True
            if args[1]=='unpause': paused['value']=False
            if args[1]=='run': raise RuntimeError('launch failed')
            if args[1]=='rm': raise RuntimeError('cleanup failed')
            return unittest.mock.Mock(stdout='',stderr='')
        def docker(*args):
            if args[0]=='ps': return ''
            return json.dumps([{'State':{'Paused':paused['value'],'Running':True,'Restarting':False}}])
        with patch.object(runner,'quiet_before_pause'), patch.object(runner.activity,'check_activity'), patch.object(runner.activity,'docker',side_effect=docker), patch.object(runner.subprocess,'run',side_effect=command):
            with self.assertRaisesRegex(RuntimeError,'cleanup failed'): runner.run()
        self.assertFalse(paused['value'])

    def test_successful_lifecycle_removes_candidate_then_restores(self):
        paused = {'value': False}
        calls = []
        def command(args, **kw):
            calls.append(args[1])
            if args[1] == 'pause': paused['value'] = True
            if args[1] == 'unpause': paused['value'] = False
            return unittest.mock.Mock(stdout='', stderr='')
        def docker(*args):
            if args[0] == 'ps': return ''
            return json.dumps([{'State': {'Paused': paused['value'], 'Running': True, 'Restarting': False}}])
        runner.stop.clear(); runner.stats['abort'] = None
        with patch.object(runner, 'quiet_before_pause'), patch.object(runner.activity, 'check_activity'), patch.object(runner.activity, 'docker', side_effect=docker), patch.object(runner.subprocess, 'run', side_effect=command), patch.object(runner.threading, 'Thread'), patch.object(runner.urllib.request, 'urlopen', return_value=unittest.mock.Mock(status=200)), patch.object(runner, 'trials') as trials:
            runner.run()
        trials.assert_called_once()
        self.assertLess(calls.index('rm'), calls.index('unpause'))
        self.assertFalse(paused['value'])

    def test_guard_failure_kills_candidate(self):
        runner.stop.clear(); runner.stats['abort']=None
        with patch('builtins.open', side_effect=OSError('telemetry failed')), patch.object(runner.subprocess,'run') as command:
            runner.guard()
        self.assertIn('telemetry failed', runner.stats['abort'])
        command.assert_called_once_with(['docker','kill',runner.name],capture_output=True,timeout=10)
        runner.stats['abort']=None

if __name__ == '__main__': unittest.main()
