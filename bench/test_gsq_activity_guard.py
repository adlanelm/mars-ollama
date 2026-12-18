import io
import json
import unittest
from unittest.mock import patch

import gsq_activity_guard as guard


class ActivityGuardTests(unittest.TestCase):
    def test_inflight_empty_snapshot_and_stream_failure(self):
        event = {"type": "inflight", "data": json.dumps({"operation": "snapshot"})}
        with patch.object(guard.urllib.request, "urlopen", return_value=io.BytesIO(b'data:' + json.dumps(event).encode() + b'\n')):
            self.assertEqual(guard.inflight_snapshot(), [])
        with patch.object(guard.urllib.request, "urlopen", return_value=io.BytesIO(b'')):
            with self.assertRaises(RuntimeError):
                guard.inflight_snapshot()

    def test_llama_rejects_aux_requests_and_new_model(self):
        with patch.object(guard, "inflight_snapshot", return_value=[{"model": "bge-reranker-v2-m3"}]):
            with self.assertRaises(RuntimeError):
                guard.check_llama()
        with patch.object(guard, "inflight_snapshot", return_value=[]), patch.object(guard, "get_json", return_value={"running": [{"model": "qwen4", "state": "ready"}]}):
            with self.assertRaises(RuntimeError):
                guard.check_llama()

    def test_comfy_failure_and_active_admission_fail_closed(self):
        running = json.dumps({"Names": "comfyui", "State": "running"})
        with patch.object(guard, "docker", return_value=running), patch.object(guard, "get_json", side_effect=OSError("unreachable")):
            with self.assertRaises(OSError):
                guard.check_comfy()
        responses = [{"queue_running": [], "queue_pending": []}, {"admitting": 1, "waiting": 0}]
        with patch.object(guard, "docker", return_value=running), patch.object(guard, "get_json", side_effect=responses):
            with self.assertRaises(RuntimeError):
                guard.check_comfy()

    def test_docling_pause_required(self):
        for paused in (False, True):
            state = [{"State": {"Running": True, "Paused": paused, "Restarting": False}}]
            with patch.object(guard, "docker", return_value=json.dumps(state)):
                if paused:
                    guard.check_docling_paused()
                else:
                    with self.assertRaises(RuntimeError):
                        guard.check_docling_paused()


if __name__ == "__main__":
    unittest.main()
