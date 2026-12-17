import io
import tempfile
import unittest
from contextlib import redirect_stdout
from pathlib import Path
from unittest.mock import patch

from app.extensions import db
from app.models.species import Species
from flask import Flask
from openpyxl import Workbook
from scripts import import_species_type_country as importer


class ImportTypeCountryTests(unittest.TestCase):
    def setUp(self):
        app = Flask(__name__)
        app.config["SQLALCHEMY_DATABASE_URI"] = "sqlite://"
        db.init_app(app)
        self.enterContext(patch.object(importer, "app", app))
        directory = self.enterContext(tempfile.TemporaryDirectory())
        self.path = Path(directory) / "countries.xlsx"
        self.enterContext(
            patch.multiple(
                importer,
                EXCEL_PATH=self.path,
                SHEET="Fungi",
                TAXONOMY_SHEET="Taxonomy",
                DRY_RUN=False,
            )
        )
        with app.app_context():
            Species.__table__.create(db.engine)
            for i, (mb_id, name) in enumerate(
                [(123, "Alpha"), (234, "Beta"), (234, "Gamma"), (345, None), (345, None)], 1
            ):
                db.session.add(
                    Species(
                        id=i,
                        mycobank_index_fungorum_id=mb_id,
                        scientific_name=name,
                        type_country="Brasil",
                    )
                )
            db.session.commit()

    def run_import(self, *rows):
        book = Workbook()
        fungi = book.active
        fungi.title = "Fungi"
        taxonomy = book.create_sheet("Taxonomy")
        fungi.append(["MycoBankID", "CountryType"])
        taxonomy.append(["MycoBankID", "Taxon"])
        for fungi_id, country, taxonomy_id, name in rows:
            fungi.append([fungi_id, country])
            taxonomy.append([taxonomy_id, name])
        book.save(self.path)
        book.close()
        output = io.StringIO()
        with redirect_stdout(output):
            importer.main()
        return output.getvalue()

    def countries(self):
        with importer.app.app_context():
            return [s.type_country for s in Species.query.order_by(Species.id)]

    def test_fractional_id_does_not_overwrite_or_claim_integer_id(self):
        log = self.run_import(
            (123.9, "Argentina", 123.9, "Alpha"),
            ("123.00000000000000001", "Peru", "123.00000000000000001", "Alpha"),
            (123, "Chile", 123, "Alpha"),
        )
        self.assertEqual(self.countries()[0], "Chile")
        self.assertIn("IGNORADOS (MYCOBANKID INVALIDO): 2", log)

    def test_duplicate_requires_a_nonempty_matching_name(self):
        for name in (None, "   ", "Unrelated"):
            with self.subTest(name=name):
                self.run_import((345, "Argentina", 345, name))
                self.assertEqual(self.countries(), ["Brasil"] * 5)

    def test_duplicate_with_unique_match_updates_only_that_species(self):
        self.run_import((234, "Peru", 234, "Gamma"))
        self.assertEqual(self.countries(), ["Brasil", "Brasil", "Peru", "Brasil", "Brasil"])

    def test_missing_id_in_both_sheets_skips_only_that_row(self):
        log = self.run_import((None, "Argentina", None, "Beta"), (123, "Chile", 123, "Alpha"))
        self.assertIn("IGNORADOS (MYCOBANKID INVALIDO): 1", log)
        self.assertEqual(self.countries(), ["Chile"] + ["Brasil"] * 4)

    def test_sheet_mismatch_aborts_before_writing(self):
        for left, right in [(234, None), (None, 234), (234, 345)]:
            with self.subTest(left=left, right=right):
                with self.assertRaisesRegex(ValueError, "desalinhado"):
                    self.run_import((123, "Chile", 123, "Alpha"), (left, "Peru", right, "Beta"))
                self.assertEqual(self.countries(), ["Brasil"] * 5)

    def test_dry_run_and_repeated_import(self):
        rows = [("123.0", "Chile", 123, "Alpha"), (234, None, 234, "Gamma")]
        with patch.object(importer, "DRY_RUN", True):
            self.run_import(*rows)
        self.assertEqual(self.countries(), ["Brasil"] * 5)
        self.run_import(*rows)
        self.assertEqual(self.countries(), ["Chile"] + ["Brasil"] * 4)
        self.assertIn("ATUALIZADOS: 0", self.run_import(*rows))
