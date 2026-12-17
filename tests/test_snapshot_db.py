import io
import json
import unittest
from contextlib import redirect_stdout
from unittest.mock import patch

from app.extensions import db
from app.models.species import Species
from app.models.species_similarity import SpeciesSimilarity
from flask import Flask
from openpyxl import load_workbook
from scripts import snapshot_db


class SnapshotTests(unittest.TestCase):
    def setUp(self):
        app = Flask(__name__)
        app.config.update(
            SQLALCHEMY_DATABASE_URI="sqlite://",
            MINIO_ENDPOINT="https://storage.invalid",
            MINIO_ACCESS_KEY="fake-access",
            MINIO_SECRET_KEY="fake-secret",
            MINIO_SECURE=True,
        )
        db.init_app(app)
        self.enterContext(patch.object(snapshot_db, "app", app))
        with app.app_context():
            tables = [t for t in db.metadata.sorted_tables if "request" not in t.name]
            db.metadata.create_all(db.engine, tables=tables)
            db.session.add_all(
                [
                    Species(id=1, scientific_name="Alpha", is_visible=True),
                    Species(id=2, scientific_name="Hidden", is_visible=False),
                    Species(id=3, scientific_name="Beta", is_visible=True),
                    SpeciesSimilarity(species_id=1, similar_species_id=2),
                    SpeciesSimilarity(species_id=1, similar_species_id=3),
                    SpeciesSimilarity(species_id=3, similar_species_id=2),
                ]
            )
            db.session.commit()

    @patch.dict("os.environ", BEM_DB_VERSION="7")
    @patch.object(snapshot_db, "Minio")
    def test_public_files_and_logs(self, minio):
        output = io.StringIO()
        with redirect_stdout(output):
            snapshot_db.main()
        for value in ("fake-access", "fake-secret"):
            self.assertNotIn(value, output.getvalue())
        minio.assert_called_once_with(
            "storage.invalid", access_key="fake-access", secret_key="fake-secret", secure=True
        )
        uploads = minio.return_value.put_object.call_args_list
        self.assertEqual(len(uploads), 4)
        files = {call.args[1]: call.args[2].getvalue() for call in uploads}
        for lang, section, field in (
            ("pt", "Características", "Espécies similares (BEM_ID)"),
            ("en", "Characteristics", "Similar species (BEM_ID)"),
        ):
            with self.subTest(lang=lang):
                prefix = f"v7/{lang}/bem"
                payload = json.loads(files[prefix + ".json"])
                self.assertEqual(payload["total_records"], 2)
                self.assertEqual([s["BEM_ID"] for s in payload["data"]], [1, 3])
                self.assertEqual([s[section][field] for s in payload["data"]], [["3"], []])

                book = load_workbook(io.BytesIO(files[prefix + ".xlsx"]), read_only=True)
                try:
                    self.assertEqual(len(book.worksheets), 3)
                    for sheet in book:
                        self.assertEqual([r[0] for r in list(sheet.values)[1:]], [1, 3])
                    headers, *rows = book[section].values
                    column = headers.index(field)
                    self.assertEqual([r[column] for r in rows], ["3", None])
                finally:
                    book.close()
