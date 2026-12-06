import json
import pathlib
import unittest

import yaml

ROOT = pathlib.Path(__file__).resolve().parents[1]


class RetainedModels(unittest.TestCase):
    def test_deployment_references_retained_models(self):
        config = yaml.safe_load((ROOT / 'llama-swap/config.yaml').read_text())
        removed = {'flint-40b-a2.5b', 'qwen3.6-35b-a3b', 'qwen3.8-27b', 'qwen3.8-27b-pi', 'inkling-2-mini'}
        self.assertFalse(removed & config['models'].keys())
        self.assertFalse(removed & set(config['routing']['router']['settings']['groups']['chat']['members']))
        self.assertIn('qwen3.8-27b-gsq', (ROOT / 'pi/agents/looker.md').read_text())
        models = json.loads((ROOT / 'pi/models.json').read_text())['providers']['mars']['models']
        self.assertFalse(removed & {m['id'] for m in models})
        self.assertEqual(json.loads((ROOT / 'pi/settings.json').read_text())['defaultModel'], 'qwen4-35b-a3b')

    def test_projector_is_pinned_and_inkling_assets_retained(self):
        entries = yaml.safe_load((ROOT / 'llama-swap/models.lock.yaml').read_text())['models']
        paths = {(m.get('repo'), f['name']) for m in entries for f in m['files']}
        self.assertIn(('unsloth/Qwen3.8-27B-GGUF', 'mmproj-F16.gguf'), paths)
        self.assertTrue(any(m['id'] == 'inkling-2-mini' for m in entries))
        self.assertTrue(any(m['id'] == 'inkling-2-mini-pi-lora' for m in entries))
        self.assertFalse(any(m['id'] in {'qwen3.8-27b', 'qwen3.8-27b-pi-lora', 'flint-40b-a2.5b', 'qwen3.6-35b-a3b'} for m in entries))

if __name__ == '__main__':
    unittest.main()
