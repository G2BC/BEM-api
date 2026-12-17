import time
import unittest
from types import SimpleNamespace
from unittest.mock import patch

from scripts import sync_mushroom_observer as mo

MISSING = {
    "code": "API2::ObjectNotFoundByString",
    "details": 'Name "Agaricus meijeri" does not exist, or someone has deleted it.',
}


class MushroomSyncTests(unittest.TestCase):
    def setUp(self):
        self.runner = mo.MushroomSyncRunner(None)
        self.row = SimpleNamespace(
            id=1, scientific_name="Agaricus meijeri", mushroom_observer_name_id=None
        )
        self.fetch = self.enterContext(patch.object(mo, "_fetch_page"))
        self.delete = self.enterContext(patch.object(mo, "_delete_stale"))
        self.upsert = self.enterContext(patch.object(mo, "_upsert", return_value=1))

    def test_missing_name_warns_and_preserves_existing_observations(self):
        self.fetch.return_value = {"errors": [MISSING]}
        with patch.object(mo, "_log") as log:
            self.assertEqual(self.runner.sync_species(self.row, time.time()), (0, 0, True))
        self.assertIn("[AVISO]", log.call_args.args[0])
        self.assertIn(self.row.scientific_name, log.call_args.args[0])
        self.upsert.assert_not_called()
        self.delete.assert_not_called()

    def test_other_or_mixed_errors_still_fail(self):
        for errors in (
            [dict(MISSING, details='Location "Brazil" does not exist.')],
            [dict(MISSING, code="UnexpectedError")],
            [MISSING, {"code": "UnexpectedError"}],
        ):
            with self.subTest(errors=errors):
                self.fetch.return_value = {"errors": errors}
                with self.assertRaisesRegex(RuntimeError, "Erro da API MO"):
                    self.runner.sync_species(self.row, time.time())
        self.delete.assert_not_called()

    def test_incomplete_pagination_still_fails_without_deletion(self):
        self.fetch.side_effect = [
            {"results": [{"id": 1, "latitude": 1, "longitude": 2}], "number_of_pages": 2},
            {"errors": [MISSING]},
        ]
        with self.assertRaisesRegex(RuntimeError, "Erro da API MO"):
            self.runner.sync_species(self.row, time.time())
        self.upsert.assert_called_once()
        self.delete.assert_not_called()
