"""Exercise benchmark worktree and target isolation without compiling Rust."""

import json
import os
from pathlib import Path
import subprocess
import tempfile
import unittest


SCRIPT = Path(__file__).with_name("check_rocksdb_performance.sh")


class BenchmarkGateTest(unittest.TestCase):
    def test_reference_and_candidate_use_distinct_targets(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            shim = root / "bin"
            shim.mkdir()
            log = root / "cargo.jsonl"
            programs = {
                "uname": '#!/bin/sh\n[ "$1" = -s ] && echo Linux || echo aarch64\n',
                "rustc": '#!/bin/sh\necho "rustc test"\n',
                "git": '''#!/bin/sh
case "$*" in
  "rev-parse HEAD") echo candidate-sha ;;
  *"rev-parse HEAD") echo eab8473e4d4e9f0bfecde6013862ff18a7a676a9 ;;
  "worktree add --detach "*) mkdir -p "$4/compatibility"; echo '{}' > "$4/compatibility/native-quota-v1.json" ;;
esac
''',
                "jq": '#!/bin/sh\n[ "$1" != -n ] || echo "{}"\n',
                "cargo": '''#!/usr/bin/env python3
import json, os, pathlib, sys
with open(os.environ['MOCK_CARGO_LOG'], 'a') as f:
    f.write(json.dumps({'args': sys.argv[1:], 'target': os.environ['CARGO_TARGET_DIR'], 'cwd': os.getcwd()}) + '\\n')
if sys.argv[1] == 'bench':
    pathlib.Path(sys.argv[sys.argv.index('--output') + 1]).write_text('{}')
''',
            }
            for name, text in programs.items():
                path = shim / name
                path.write_text(text)
                path.chmod(0o755)
            (root / "compatibility").mkdir()
            (root / "compatibility/native-quota-v1.json").write_text("{}")
            env = dict(os.environ, PATH=f"{shim}:{os.environ['PATH']}", RUNNER_TEMP=tmp,
                       MOCK_CARGO_LOG=str(log))
            subprocess.run(["bash", str(SCRIPT)], cwd=root, env=env, check=True)
            calls = [json.loads(line) for line in log.read_text().splitlines()]
            self.assertEqual([call["args"][0] for call in calls], ["bench", "clean", "bench"])
            baseline, clean, candidate = calls
            self.assertEqual(baseline["target"], clean["target"])
            self.assertNotEqual(baseline["target"], candidate["target"])
            self.assertEqual(candidate["target"], str(root / "target"))
            self.assertEqual(baseline["args"][1:8], candidate["args"][1:8])
            self.assertIn("--baseline", candidate["args"])
            self.assertTrue((root / "target/native-quota-performance/baseline.json").is_file())
            self.assertTrue((root / "target/native-quota-performance/candidate.json").is_file())


if __name__ == "__main__":
    unittest.main()
