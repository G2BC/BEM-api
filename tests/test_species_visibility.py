import secrets
import unittest
from datetime import timedelta
from unittest.mock import patch

from app import create_app
from app.config import Config
from app.extensions import db
from app.models.distribution import Distribution
from app.models.observation import Observation
from app.models.species import Species
from app.models.species_characteristics import SpeciesCharacteristics
from app.models.species_similarity import SpeciesSimilarity
from app.services.cache_service import CacheService
from app.services.ncbi_service import NCBIService
from flask_jwt_extended import create_access_token

PUBLIC = (None, "researcher")
STAFF = ("curator", "admin")


class SpeciesVisibilityTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        with (
            patch.object(Config, "SQLALCHEMY_DATABASE_URI", "sqlite://"),
            patch("app.sentry_sdk.init"),
        ):
            cls.app = create_app()
        cls.app.config.update(
            TESTING=True,
            API_KEY="test",
            JWT_SECRET_KEY=secrets.token_hex(32),
            NCBI_EMAIL="test@example.org",
            NCBI_API_KEY="test",
        )
        with cls.app.app_context():
            # Request tables use PostgreSQL-specific JSON defaults and are unrelated here.
            tables = [t for t in db.metadata.sorted_tables if "request" not in t.name]
            db.metadata.create_all(db.engine, tables=tables)
            area = Distribution(slug="BA", label_pt="Bahia", label_en="Bahia")
            for i, name in enumerate(["Alpha beta", "Hidden example", "Other visible"], 1):
                db.session.add(
                    Species(
                        id=i,
                        scientific_name=name,
                        is_visible=i != 2,
                        bem=f"BEM{i}",
                        type_country="Chile" if i == 2 else "Brasil",
                        ncbi_taxonomy_id=100 + i,
                        brazilian_type="T",
                        characteristics=SpeciesCharacteristics(conservation_status="EN"),
                        distributions=[area],
                        observations=[Observation(id=i, source="bold", external_id=str(i))],
                    )
                )
            db.session.add_all(
                SpeciesSimilarity(species_id=1, similar_species_id=i) for i in (2, 3)
            )
            db.session.commit()

    def setUp(self):
        self.client = self.app.test_client()

    def get(self, path, role=None, status=200, **jwt_options):
        headers = {"X-API-Key": "test"}
        if role:
            with self.app.app_context():
                token = create_access_token(
                    identity="1", additional_claims={"role": role}, **jwt_options
                )
            headers["Authorization"] = f"Bearer {token}"
        response = self.client.get("/species" + path, headers=headers)
        self.assertEqual(response.status_code, status, (path, role, response.json))
        return response.json

    def test_species_and_similarities_by_role(self):
        for role in PUBLIC + STAFF:
            with self.subTest(role=role):
                staff = role in STAFF
                ids = [2, 3] if staff else [3]
                unfiltered = self.get("", role)
                self.assertEqual(unfiltered["total"], 3 if staff else 2)
                items = self.get("?is_visible=true", role)["items"]
                self.assertEqual([item["id"] for item in items], [1, 3])
                self.assertEqual(items[0]["similar_species_ids"], ids)
                for item in [items[0], self.get("/1", role), self.get("/by-name/Alpha+beta", role)]:
                    links = item["species_characteristics"]["similar_species"]
                    self.assertEqual([link["id"] for link in links], ids)
                    if not staff:
                        self.assertNotIn("Hidden example", str(item))
                for path in ("/2", "/by-name/Hidden+example"):
                    self.get(path, role, 200 if staff else 404)
                filtered = self.get("?is_visible=false", role)
                self.assertEqual([s["id"] for s in filtered["items"]], [2] if staff else [1, 3])

    def test_options_by_role(self):
        for role in PUBLIC + STAFF:
            with self.subTest(role=role):
                for option, field, hidden in (
                    ("species", "id", 2),
                    ("countries", "value", "Chile"),
                    ("bem", "value", "BEM2"),
                ):
                    values = [x[field] for x in self.get(f"/options/{option}", role)]
                    self.assertEqual(hidden in values, role in STAFF)
                self.assertEqual(
                    [x["id"] for x in self.get("/options/species?exclude_species_id=1", role)],
                    [2, 3] if role in STAFF else [3],
                )

    def test_statistics_by_role(self):
        for role in PUBLIC + STAFF:
            with self.subTest(role=role):
                count = 3 if role in STAFF else 2
                stats = self.get("/statistics", role)
                self.assertEqual(
                    stats,
                    dict.fromkeys(
                        [
                            "edible_brazil_species",
                            "observations",
                            "extinction_risk_species",
                            "brazilian_type_species",
                        ],
                        count,
                    ),
                )
                area = self.get("/distribution-statistics", role)["BA"]
                self.assertEqual(area["occurrences_count"], count)
                self.assertEqual("BEM2" in area["classifications_count"], role in STAFF)

    @patch.object(CacheService, "get", return_value='{"total":1,"observations":[]}')
    def test_observations_check_visibility_before_cache(self, cache):
        for role in PUBLIC:
            self.get("/2/observations", role, 404)
            self.get("/999/observations", role, 404)
        cache.assert_not_called()
        for role in STAFF:
            self.assertEqual(self.get("/2/observations", role)["total"], 1)
        self.assertEqual(self.get("/1/observations")["total"], 1)

    @patch.object(CacheService, "set")
    @patch.object(CacheService, "get", return_value=None)
    def test_observations_cache_miss(self, cache, store):
        self.get("/2/observations", status=404)
        cache.assert_not_called()
        store.assert_not_called()
        self.assertEqual(self.get("/1/observations?source=bold")["total"], 1)
        self.assertEqual(self.get("/2/observations", "curator")["total"], 1)

    @patch.object(NCBIService, "_fetch_from_ncbi")
    @patch.object(CacheService, "get_json", return_value={"cached": True})
    def test_ncbi_checks_visibility_before_cache_and_remote_lookup(self, cache, fetch):
        for path in ("/2/ncbi", "/by-name/Hidden+example/ncbi"):
            for role in PUBLIC:
                self.get(path, role, 404)
        cache.assert_not_called()
        for role in STAFF:
            self.assertTrue(self.get("/2/ncbi", role)["cached"])
            self.assertTrue(self.get("/by-name/Hidden+example/ncbi", role)["cached"])
        self.assertTrue(self.get("/by-name/Alpha+beta/ncbi")["cached"])
        fetch.assert_not_called()

    @patch.object(CacheService, "set_json")
    @patch.object(CacheService, "get_json", return_value=None)
    @patch.object(NCBIService, "_fetch_from_ncbi", return_value={"result": "ok"})
    def test_ncbi_cache_miss_uses_matching_taxon(self, fetch, cache, store):
        self.get("/by-name/Hidden+example/ncbi", "researcher", 404)
        fetch.assert_not_called()
        cache.assert_not_called()
        self.assertEqual(self.get("/by-name/Alpha+beta/ncbi")["result"], "ok")
        fetch.assert_called_once_with(101, "test@example.org", "test")
        store.assert_called_once()

    def test_disabled_ncbi_does_not_skip_visibility_check(self):
        with patch.dict(self.app.config, NCBI_API_KEY=""):
            self.get("/2/ncbi", status=404)
            self.assertEqual(self.get("/1/ncbi"), {})

    def test_expired_staff_token_is_rejected(self):
        self.get("/2", "admin", 401, expires_delta=timedelta(seconds=-60))

    def test_search_wildcards_are_literal(self):
        for char in ("%25", "_", "%5C"):
            self.assertEqual(self.get(f"?search={char}")["items"], [])
            self.assertEqual(self.get(f"/options/species?search={char}"), [])
            self.get(f"/by-name/Alpha{char}beta", status=404)
