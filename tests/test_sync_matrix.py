import json
import os
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock, patch

from flask import Flask
from scripts.sync_base import SyncRunner
from scripts.sync_matrix import build_matrix, select_rows, species_ids


def row(i, bem="BEM5"):
    return SimpleNamespace(id=i, bem=bem)


class MatrixTests(unittest.TestCase):
    def test_natural_order_and_stable_batches(self):
        rows = [row(240, "BEM10"), row(241, None), row(242, "BEM2"), row(243, "P3")]
        rows.extend(row(i, " bem5 ") for i in range(1, 240))
        jobs = build_matrix(rows)
        self.assertEqual(jobs, build_matrix(reversed(rows)))
        self.assertEqual(
            [job["label"] for job in jobs],
            ["BEM2", *[f"BEM5 lote {n}" for n in range(1, 6)], "BEM10", "P3", "sem_grupo"],
        )
        self.assertEqual([job["count"] for job in jobs[1:6]], [50, 50, 50, 50, 39])
        ids = [int(i) for job in jobs for i in job["ids"].split(",")]
        self.assertEqual(sorted(ids), list(range(1, 244)))

    def test_only_bem5_is_split(self):
        self.assertEqual(len(build_matrix([row(i, "BEM8") for i in range(106)])), 1)
        self.assertEqual(len(build_matrix([row(i) for i in range(100)])), 2)
        self.assertEqual(build_matrix([]), [])

    @patch.dict(os.environ, {"BEM": "bem5, sem_grupo", "BEM_ID": "1,2,3"}, clear=True)
    def test_manual_filters(self):
        rows = select_rows([row(1), row(2, "P2"), row(3, "")], species_ids())
        self.assertEqual([r.id for r in rows], [1, 3])
        with self.assertRaises(ValueError):
            select_rows([row(2, "P2")], species_ids())

    @patch.dict(os.environ, {"SYNC_MODE": "batch"}, clear=True)
    def test_invalid_or_missing_ids_never_trigger_full_sync(self):
        for value in ("", "abc", "0", "-1", "1,,2"):
            os.environ["BEM_ID"] = value
            with self.assertRaises(ValueError):
                species_ids()
        with self.assertRaises(ValueError):
            select_rows([row(1)], [1, 2])


class RunnerTests(unittest.TestCase):
    def setUp(self):
        env = {"SYNC_MODE": "batch", "SYNC_INDEX": "0", "BEM_ID": "1,2"}
        self.enterContext(patch.dict(os.environ, env, clear=True))
        self.runner = SyncRunner(Flask(__name__))
        self.runner.get_species_rows = Mock(return_value=[row(1), row(2)])
        self.runner.sync_species = Mock(return_value=(1, 0, True))
        self.runner._log = Mock()
        self.redis = Mock()
        self.redis.sismember.return_value = False
        self.lock = self.redis.lock.return_value
        self.runner._get_redis = Mock(return_value=self.redis)

    def test_plan_uses_eligible_rows_without_sync_or_lock(self):
        with tempfile.TemporaryDirectory() as folder:
            output = Path(folder) / "output"
            os.environ.update(SYNC_MODE="plan", GITHUB_OUTPUT=str(output))
            self.runner.run()
            values = dict(line.split("=", 1) for line in output.read_text().splitlines())
            self.assertEqual(values["count"], "1")
            self.assertEqual(json.loads(values["matrix"])["include"][0]["ids"], "1,2")
            self.runner.sync_species.assert_not_called()
            self.runner._get_redis.assert_not_called()

    @patch("scripts.sync_base.time.sleep")
    def test_retry_skips_completed_species_and_pauses(self, sleep):
        os.environ["SYNC_INDEX"] = "1"
        self.runner._is_done = Mock(side_effect=[True, False])
        self.runner.run()
        sleep.assert_called_once_with(60)
        self.runner.sync_species.assert_called_once()
        self.assertEqual(self.runner.sync_species.call_args.args[0].id, 2)

    def test_fatal_failure_stops_batch_and_releases_lock(self):
        self.runner.sync_species.side_effect = PermissionError("403")
        self.runner.is_fatal_error = Mock(return_value=True)
        with self.assertRaises(PermissionError):
            self.runner.run()
        self.runner.sync_species.assert_called_once()
        self.lock.release.assert_called_once()

    def test_partial_failure_finishes_batch_but_fails_job(self):
        self.runner.sync_species.side_effect = [ValueError(), (1, 0, True)]
        with self.assertRaises(RuntimeError):
            self.runner.run()
        self.assertEqual(self.runner.sync_species.call_count, 2)

    def test_incomplete_species_fails_job(self):
        self.runner.sync_species.return_value = (0, 0, False)
        with self.assertRaises(TimeoutError):
            self.runner.run()
        self.lock.release.assert_called_once()

    def test_busy_lock_does_not_run_or_release_another_owner(self):
        self.lock.acquire.return_value = False
        with self.assertRaisesRegex(RuntimeError, "TTL restante"):
            self.runner.run()
        self.runner.sync_species.assert_not_called()
        self.lock.release.assert_not_called()

    def test_lost_lock_stops_before_checkpoint_or_next_species(self):
        self.lock.owned.side_effect = [True, False]
        with self.assertRaisesRegex(RuntimeError, "Lock Redis perdido"):
            self.runner.run()
        self.runner.sync_species.assert_called_once()
        self.redis.sadd.assert_not_called()

    def test_renewal_failure_stops_batch(self):
        from threading import Event

        from redis.exceptions import RedisError

        attempted = Event()

        def fail():
            attempted.set()
            raise RedisError()

        self.lock.reacquire.side_effect = fail
        self.runner._lock_ttl = 0.04
        with self.assertRaisesRegex(RuntimeError, "Lock Redis perdido"):
            with self.runner._sync_lock(self.redis):
                self.assertTrue(attempted.wait(2))
        self.lock.release.assert_called_once()
