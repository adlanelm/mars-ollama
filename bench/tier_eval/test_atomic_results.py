import json
import pathlib
import tempfile
import unittest
from unittest import mock

from task_runner import write_result_atomic


class AtomicResultsTest(unittest.TestCase):
    def test_complete_and_no_overwrite(self):
        with tempfile.TemporaryDirectory() as d:
            path = pathlib.Path(d) / 'result.json'
            write_result_atomic(path, {'status': 'failed'})
            with self.assertRaises(FileExistsError):
                write_result_atomic(path, {'status': 'passed'})
            self.assertEqual(json.loads(path.read_text()), {'status': 'failed'})
            self.assertEqual(list(path.parent.iterdir()), [path])

    def test_failure_does_not_publish_partial_result(self):
        with tempfile.TemporaryDirectory() as d:
            path = pathlib.Path(d) / 'result.json'
            with mock.patch('task_runner.json.dump', side_effect=ValueError('bad')):
                with self.assertRaises(ValueError):
                    write_result_atomic(path, {})
            self.assertEqual(list(path.parent.iterdir()), [])


if __name__ == '__main__':
    unittest.main()
