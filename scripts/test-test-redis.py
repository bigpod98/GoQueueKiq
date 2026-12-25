"""Offline tests for test-redis.sh with a fake container runtime and Go."""
import os
from pathlib import Path
import subprocess
import tempfile
import unittest

SCRIPT = Path(__file__).with_name('test-redis.sh')

# Each stand-in appends its call to $LOG. PROBE is the shell code that a
# readiness probe runs; it sees the number of earlier probes as $probes.
RUNTIME = '''#!/bin/sh
probes=$(grep --count '^exec ' "$LOG")
echo "$*" >>"$LOG"
case $1 in
  run) [ -z "${RUN_FAILS:-}" ] || exit 125; echo container-id ;;
  exec) eval "$PROBE" ;;
  inspect) [ -n "${STATE:-}" ] || exit 1; echo "$STATE" ;;
  port) echo 127.0.0.1:49153 ;;
esac
'''
GO = '''#!/bin/sh
echo "go $* $KIQ_TEST_REDIS_URL" >>"$LOG"
exit "${GO_EXIT:-0}"
'''
SLEEP = '''#!/bin/sh
[ -z "${SIGNAL:-}" ] || kill -s "$SIGNAL" "$PPID"
'''
TESTS = 'go test -race -count=1 ./... redis://127.0.0.1:49153/0'
REMOVAL = 'rm --force container-id'


class RedisScriptTests(unittest.TestCase):
    def run_script(self, probe, **settings):
        with tempfile.TemporaryDirectory() as directory:
            log = Path(directory, 'log')
            log.touch()
            for name, content in {'runtime': RUNTIME, 'go': GO, 'sleep': SLEEP}.items():
                path = Path(directory, name)
                path.write_text(content)
                path.chmod(0o755)
            env = dict(os.environ, PATH=directory + os.pathsep + os.environ['PATH'],
                       CONTAINER_RUNTIME='runtime', LOG=str(log), PROBE=probe, **settings)
            result = subprocess.run([SCRIPT], env=env, capture_output=True, text=True, timeout=60)
            return result, log.read_text().splitlines()

    def test_ready_redis_runs_tests_then_removes_container(self):
        for probe in ['echo PONG', '[ "$probes" -lt 3 ] || echo PONG', '[ "$probes" -lt 49 ] || echo PONG']:
            with self.subTest(probe=probe):
                result, calls = self.run_script(probe)
                self.assertEqual((result.returncode, result.stderr), (0, ''))
                self.assertEqual(calls[-2:], [TESTS, REMOVAL])

    def test_test_failure_is_reported_and_container_removed(self):
        result, calls = self.run_script('echo PONG', GO_EXIT='7')
        self.assertEqual(result.returncode, 7)
        self.assertEqual(calls[-2:], [TESTS, REMOVAL])

    def test_never_ready_redis_fails_without_running_tests(self):
        for probe in ['exit 1', 'echo PONG; exit 1', 'echo "NOAUTH secret"', 'echo secret; echo secret >&2; exit 1']:
            for state in ['running', '']:
                with self.subTest(probe=probe, state=state):
                    result, calls = self.run_script(probe, STATE=state)
                    self.assertEqual(result.returncode, 1)
                    self.assertIn('Redis did not answer PING after 50 probes', result.stderr)
                    self.assertIn(f'container state: {state or "removed"}', result.stderr)
                    self.assertNotIn('secret', result.stdout + result.stderr)
                    self.assertEqual(sum(call.startswith('exec ') for call in calls), 50)
                    self.assertFalse(any(call.startswith('go ') for call in calls))
                    self.assertEqual(calls[-1], REMOVAL)

    def test_interrupted_wait_stops_and_removes_container(self):
        for signal, status in [('INT', 130), ('TERM', 143)]:
            with self.subTest(signal=signal):
                result, calls = self.run_script('exit 1', SIGNAL=signal)
                self.assertEqual(result.returncode, status)
                self.assertEqual(sum(call.startswith('exec ') for call in calls), 1)
                self.assertFalse(any(call.startswith('go ') for call in calls))
                self.assertEqual(calls[-1], REMOVAL)

    def test_failed_start_removes_nothing(self):
        result, calls = self.run_script('echo PONG', RUN_FAILS='1')
        self.assertEqual(result.returncode, 125)
        self.assertEqual([call.split()[0] for call in calls], ['run'])


if __name__ == '__main__':
    unittest.main()
