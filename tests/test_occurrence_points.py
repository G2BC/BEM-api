"""Occurrence points of the distribution map (BEM-78): visibility and OCCURRENCE_POINTS_POLICY.

The cases run on in-memory SQLite, like the other test modules, so CI runs them. One class
needs PostgreSQL (see OccurrencePointsPostgreSQLTests) and runs only against a throwaway
database whose name ends in "_test":

    TEST_DATABASE_URL=postgresql://.../bem_test python -m unittest discover -s tests -v
"""

import os
import unittest
from datetime import date
from unittest.mock import patch

from app import create_app
from app.config import Config, _occurrence_points_policy
from app.extensions import db
from app.models.observation import Observation
from app.models.species import Species
from app.models.species_characteristics import SpeciesCharacteristics
from app.services.species_occurrence_points_service import SpeciesOccurrencePointsService

from tests.support import TEST_API_KEY, assert_test_database, configure_test_app

THREATENED_LAT, THREATENED_LON = -12.345678, -38.123456


def create_tables():
    # Request tables use PostgreSQL-specific JSON defaults and are unrelated here.
    tables = [t for t in db.metadata.sorted_tables if "request" not in t.name]
    db.metadata.create_all(db.engine, tables=tables)


class OccurrencePointsFixture:
    """Seed and helpers shared by the SQLite and PostgreSQL classes.

    Ids are given explicitly: SQLite only generates INTEGER primary keys, and these are
    BIGINT (same as test_species_visibility.py).
    """

    _ids = {"species": 0, "observation": 0}

    @classmethod
    def _next_id(cls, kind):
        cls._ids[kind] += 1
        return cls._ids[kind]

    @classmethod
    def _species(cls, name, bem, visible=True, status=None):
        species = Species(
            id=cls._next_id("species"), scientific_name=name, bem=bem, is_visible=visible
        )
        db.session.add(species)
        db.session.flush()
        db.session.add(SpeciesCharacteristics(species_id=species.id, conservation_status=status))
        return species

    @classmethod
    def _point(cls, species, external_id, lat, lon, **extra):
        values = {
            "source": "inaturalist",
            "quality_grade": "research",
            "observed_on": date(2024, 5, 17),
            "photo_url": f"https://example.org/photo/{external_id}.jpg",
            "url": f"https://example.org/obs/{external_id}",
        }
        values.update(extra)
        point = Observation(
            id=cls._next_id("observation"),
            species_id=species.id,
            external_id=external_id,
            latitude=lat,
            longitude=lon,
            **values,
        )
        db.session.add(point)
        db.session.flush()
        return point.id

    @classmethod
    def _seed(cls):
        cls._ids = {"species": 0, "observation": 0}
        common = cls._species("Commonus edulis", "BEM1", status="LC")
        threatened = cls._species("Rarus minimus", "BEM2", status=" en ")
        hidden = cls._species("Hiddenus secretus", "BEM3", visible=False)
        poisonous = cls._species("Toxicus terribilis", "P1")
        cls.common_id = cls._point(common, "c1", -23.5, -46.6)
        cls.common_obscured_id = cls._point(common, "c2", -22.9, -43.2, location_obscured=True)
        cls.no_coordinates_id = cls._point(common, "c3", None, None)
        cls.threatened_id = cls._point(threatened, "t1", THREATENED_LAT, THREATENED_LON)
        cls.threatened_near_id = cls._point(threatened, "t2", -12.41, -38.29)
        cls.hidden_id = cls._point(hidden, "h1", -10.0, -40.0)
        cls.poisonous_id = cls._point(poisonous, "p1", -15.0, -47.0)
        db.session.commit()

    def setUp(self):
        self.client = self.app.test_client()

    def _use_policy(self, policy):
        self.app.config["OCCURRENCE_POINTS_POLICY"] = policy

    def _list(self):
        response = self.client.get(
            "/species/occurrence-points", headers={"X-API-Key": TEST_API_KEY}
        )
        self.assertEqual(response.status_code, 200)
        body = response.get_json()
        points = [dict(zip(body["columns"], row, strict=True)) for row in body["rows"]]
        clusters = [
            dict(zip(body["cluster_columns"], row, strict=True)) for row in body["clusters"]
        ]
        for item in points + clusters:
            item["species"] = body["species"][item["species"]]
        return body, {p["id"]: p for p in points}, clusters

    def _detail(self, observation_id):
        return self.client.get(
            f"/species/occurrence-points/{observation_id}", headers={"X-API-Key": TEST_API_KEY}
        )

    def _assert_no_location(self, body):
        """No field that leads to the exact place: record page, photo or coordinates."""
        for field in ("url", "photo_url", "lat", "lon"):
            self.assertIsNone(body[field], field)
        text = str(body)
        self.assertNotIn("example.org", text)
        self.assertNotIn("12.345678", text)
        self.assertNotIn("38.123456", text)


class OccurrencePointsSQLiteTests(OccurrencePointsFixture, unittest.TestCase):
    """Every case, on in-memory SQLite (the pattern of test_species_visibility.py)."""

    @classmethod
    def setUpClass(cls):
        with (
            patch.object(Config, "SQLALCHEMY_DATABASE_URI", "sqlite://"),
            patch("app.sentry_sdk.init"),
        ):
            cls.app = create_app()
        cls.app.config.update(
            TESTING=True, API_KEY=TEST_API_KEY, REDIS_URL="", OCCURRENCE_POINTS_POLICY="all"
        )
        cls.ctx = cls.app.app_context()
        cls.ctx.push()
        create_tables()
        cls._seed()

    @classmethod
    def tearDownClass(cls):
        db.session.remove()
        cls.ctx.pop()

    # --- visibility, whatever the policy ---------------------------------------------

    def test_list_excludes_hidden_poisonous_and_points_without_coordinates(self):
        for policy in self.app.config["OCCURRENCE_POINTS_POLICIES"]:
            with self.subTest(policy=policy):
                self._use_policy(policy)
                body, points, clusters = self._list()
                names = set(body["species"])
                self.assertNotIn("Hiddenus secretus", names)
                self.assertNotIn("Toxicus terribilis", names)
                for missing in (self.hidden_id, self.poisonous_id, self.no_coordinates_id):
                    self.assertNotIn(missing, points)

    def test_detail_of_hidden_species_returns_404(self):
        for policy in self.app.config["OCCURRENCE_POINTS_POLICIES"]:
            with self.subTest(policy=policy):
                self._use_policy(policy)
                self.assertEqual(self._detail(self.hidden_id).status_code, 404)

    def test_detail_of_p1_p2_species_returns_404(self):
        for policy in self.app.config["OCCURRENCE_POINTS_POLICIES"]:
            with self.subTest(policy=policy):
                self._use_policy(policy)
                self.assertEqual(self._detail(self.poisonous_id).status_code, 404)

    def test_detail_of_unknown_or_coordinate_less_point_returns_404(self):
        self._use_policy("all")
        self.assertEqual(self._detail(999_999).status_code, 404)
        self.assertEqual(self._detail(self.no_coordinates_id).status_code, 404)

    def test_detail_404_is_bilingual(self):
        self._use_policy("all")
        body = self._detail(self.hidden_id).get_json()
        self.assertTrue(body["message_pt"])
        self.assertTrue(body["message_en"])

    # --- list, one test per policy ---------------------------------------------------

    def test_list_policy_all(self):
        self._use_policy("all")
        body, points, clusters = self._list()
        self.assertEqual(body["policy"], "all")
        self.assertEqual(clusters, [])
        threatened = points[self.threatened_id]
        self.assertEqual((threatened["lat"], threatened["lon"]), (THREATENED_LAT, THREATENED_LON))
        self.assertFalse(threatened["obscured"])
        self.assertTrue(points[self.common_obscured_id]["obscured"])
        self.assertNotIn("url", body["columns"])
        self.assertNotIn("photo_url", body["columns"])

    def test_list_policy_hide_threatened(self):
        self._use_policy("hide_threatened")
        body, points, clusters = self._list()
        self.assertNotIn(self.threatened_id, points)
        self.assertNotIn(self.threatened_near_id, points)
        self.assertNotIn("Rarus minimus", body["species"])
        self.assertEqual(clusters, [])
        self.assertIn(self.common_id, points)

    def test_list_policy_round(self):
        self._use_policy("round")
        body, points, clusters = self._list()
        threatened = points[self.threatened_id]
        self.assertEqual((threatened["lat"], threatened["lon"]), (-12.3, -38.1))
        self.assertTrue(threatened["obscured"])
        self.assertEqual(clusters, [])
        common = points[self.common_id]
        self.assertEqual((common["lat"], common["lon"]), (-23.5, -46.6))
        self.assertFalse(common["obscured"])

    def test_list_policy_clusters_only(self):
        self._use_policy("clusters_only")
        body, points, clusters = self._list()
        self.assertNotIn(self.threatened_id, points)
        self.assertNotIn(self.threatened_near_id, points)
        self.assertEqual(
            clusters, [{"species": "Rarus minimus", "lat": -12.0, "lon": -38.0, "count": 2}]
        )
        self.assertIn(self.common_id, points)

    # --- detail, one test per policy -------------------------------------------------

    def test_detail_policy_all(self):
        self._use_policy("all")
        response = self._detail(self.threatened_id)
        self.assertEqual(response.status_code, 200)
        body = response.get_json()
        self.assertEqual(body["url"], "https://example.org/obs/t1")
        self.assertEqual(body["photo_url"], "https://example.org/photo/t1.jpg")
        self.assertEqual((body["lat"], body["lon"]), (THREATENED_LAT, THREATENED_LON))
        self.assertEqual(body["observed_on"], "2024-05-17")
        self.assertEqual(body["scientific_name"], "Rarus minimus")

    def test_detail_policy_hide_threatened(self):
        self._use_policy("hide_threatened")
        self.assertEqual(self._detail(self.threatened_id).status_code, 404)
        self.assertEqual(self._detail(self.common_id).status_code, 200)

    def test_detail_policy_round(self):
        self._use_policy("round")
        response = self._detail(self.threatened_id)
        self.assertEqual(response.status_code, 200)
        body = response.get_json()
        self._assert_no_location(body)
        self.assertTrue(body["obscured"])
        self.assertEqual(body["observed_on"], "2024-05-17")
        common = self._detail(self.common_id).get_json()
        self.assertEqual(common["url"], "https://example.org/obs/c1")

    def test_detail_policy_clusters_only(self):
        self._use_policy("clusters_only")
        response = self._detail(self.threatened_id)
        self.assertEqual(response.status_code, 200)
        body = response.get_json()
        self._assert_no_location(body)
        self.assertTrue(body["obscured"])
        common = self._detail(self.common_id).get_json()
        self.assertEqual(common["url"], "https://example.org/obs/c1")

    # --- configuration -----------------------------------------------------------------

    def test_unknown_policy_falls_back_to_hide_threatened(self):
        previous = os.environ.get("OCCURRENCE_POINTS_POLICY")
        try:
            os.environ["OCCURRENCE_POINTS_POLICY"] = "everything"
            self.assertEqual(_occurrence_points_policy(), "hide_threatened")
            os.environ["OCCURRENCE_POINTS_POLICY"] = " Round "
            self.assertEqual(_occurrence_points_policy(), "round")
        finally:
            os.environ["OCCURRENCE_POINTS_POLICY"] = previous or "all"

    def test_cache_key_depends_on_policy(self):
        self.assertNotEqual(
            SpeciesOccurrencePointsService._cache_key("all"),
            SpeciesOccurrencePointsService._cache_key("round"),
        )

    def test_cache_hit_serves_the_stored_body_without_rebuilding(self):
        """A HIT returns the cached text byte for byte; MISS and HIT differ only in X-Cache."""
        self._use_policy("round")
        store = {}

        def fake_set(key, value, ttl_seconds=None):
            store[key] = value
            return True

        with (
            patch(
                "app.services.species_occurrence_points_service.CacheService.get",
                side_effect=store.get,
            ),
            patch(
                "app.services.species_occurrence_points_service.CacheService.set",
                side_effect=fake_set,
            ),
            patch.object(
                SpeciesOccurrencePointsService,
                "_build",
                wraps=SpeciesOccurrencePointsService._build,
            ) as build,
        ):
            headers = {"X-API-Key": TEST_API_KEY}
            miss = self.client.get("/species/occurrence-points", headers=headers)
            hit = self.client.get("/species/occurrence-points", headers=headers)

        self.assertEqual(miss.headers["X-Cache"], "MISS")
        self.assertEqual(hit.headers["X-Cache"], "HIT")
        self.assertEqual(build.call_count, 1)
        self.assertEqual(list(store), [SpeciesOccurrencePointsService._cache_key("round")])
        self.assertEqual(hit.get_data(as_text=True), store[next(iter(store))])
        self.assertEqual(hit.get_data(), miss.get_data())
        self.assertEqual(hit.get_json()["policy"], "round")


class OccurrencePointsPostgreSQLTests(OccurrencePointsFixture, unittest.TestCase):
    """Only what SQLite cannot show: observations.latitude/longitude are Numeric(10, 6).

    PostgreSQL stores them exactly and returns Decimal, which the service converts with
    float() and serves with all six decimals; SQLite stores a REAL and never goes through
    that path. Skipped without TEST_DATABASE_URL; refused unless the database ends in _test.
    """

    @classmethod
    def setUpClass(cls):
        cls.app = configure_test_app(OCCURRENCE_POINTS_POLICY="all")  # skips without the URL
        cls.ctx = cls.app.app_context()
        cls.ctx.push()
        assert_test_database(db.engine.url)  # before drop_all / create_all / any write
        db.drop_all()
        create_tables()
        cls._seed()

    @classmethod
    def tearDownClass(cls):
        db.session.remove()
        assert_test_database(db.engine.url)
        db.drop_all()
        cls.ctx.pop()

    def test_coordinates_keep_six_decimals(self):
        self._use_policy("all")
        self.assertEqual(db.engine.dialect.name, "postgresql")
        _, points, _ = self._list()
        threatened = points[self.threatened_id]
        self.assertEqual((threatened["lat"], threatened["lon"]), (THREATENED_LAT, THREATENED_LON))
        detail = self._detail(self.threatened_id).get_json()
        self.assertEqual((detail["lat"], detail["lon"]), (THREATENED_LAT, THREATENED_LON))


if __name__ == "__main__":
    unittest.main()
