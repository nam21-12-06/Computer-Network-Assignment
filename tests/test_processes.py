"""Tracker va hai peer chay bang ba Python process rieng."""
import os
import subprocess
import sys
import unittest


class ProcessTests(unittest.TestCase):
    def test_tracker_and_two_independent_peers(self):
        root = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
        env = dict(os.environ, PYTHONPATH=root, PYTHONUNBUFFERED="1")
        processes = []
        tracker = subprocess.Popen([sys.executable, "start_tracker_app.py", "--server-ip", "127.0.0.1", "--server-port", "0"], cwd=root, env=env, stdout=subprocess.PIPE, stderr=subprocess.PIPE, universal_newlines=True)
        processes.append(tracker)
        try:
            ready = tracker.stdout.readline().strip()
            self.assertTrue(ready.startswith("TRACKER_READY"), ready)
            url = "http://127.0.0.1:" + ready.split()[-1]
            args = [sys.executable, "tests/peer_worker.py", url]
            receiver = subprocess.Popen(args + ["receiver"], cwd=root, env=env, stdout=subprocess.PIPE, stderr=subprocess.PIPE, universal_newlines=True)
            processes.append(receiver)
            self.assertEqual(receiver.stdout.readline().strip(), "READY")
            sender = subprocess.Popen(args + ["sender"], cwd=root, env=env, stdout=subprocess.PIPE, stderr=subprocess.PIPE, universal_newlines=True)
            processes.append(sender)
            output, errors = sender.communicate(timeout=15)
            self.assertEqual(sender.returncode, 0, errors)
            self.assertIn("PASS", output)
            output, errors = receiver.communicate(timeout=15)
            self.assertEqual(receiver.returncode, 0, errors)
            self.assertIn("PASS", output)
        finally:
            for process in reversed(processes):
                if process.poll() is None:
                    process.terminate()
                # Python 3.6 khong cho communicate() lan hai tren pipe da dong.
                if not process.stdout.closed:
                    process.communicate(timeout=5)
                else:
                    process.wait(timeout=5)
