import json
from datetime import UTC, datetime

from app.exceptions import AppError
from app.repositories.species_repository import SpeciesRepository
from app.schemas.species_schemas import SpeciesOccurrencePointsSchema
from app.services.cache_service import CacheService
from flask import current_app


class SpeciesOccurrencePointsService:
    """Public occurrence points for the distribution map (BEM-78).

    Only visible species outside P1/P2 are included; the repository enforces it.
    OCCURRENCE_POINTS_POLICY (app/config) decides how points of threatened species
    (IUCN CR, EN or VU) are served. It is applied here, on the server, so a restricted
    coordinate or record link never reaches the browser.
    """

    POINT_COLUMNS = ["id", "species", "lat", "lon", "source", "quality", "obscured"]
    CLUSTER_COLUMNS = ["species", "lat", "lon", "count"]
    # 0.1 degree is about 11 km; a 1-degree cell is about 110 km.
    ROUND_DECIMALS = 1
    CLUSTER_DECIMALS = 0
    # observations.latitude/longitude are Numeric(10, 6): exact points keep all six decimals.
    COORDINATE_DECIMALS = 6

    NOT_FOUND = {"pt": "Registro não encontrado.", "en": "Record not found."}

    @staticmethod
    def policy() -> str:
        return current_app.config.get("OCCURRENCE_POINTS_POLICY", "all")

    @classmethod
    def _cache_key(cls, policy: str) -> str:
        prefix = current_app.config.get(
            "OCCURRENCE_POINTS_CACHE_PREFIX", "bem:species:occurrence-points:v1"
        )
        return f"{prefix}:{policy}"

    @staticmethod
    def _coordinate(value, decimals: int) -> float:
        return round(float(value), decimals)

    @classmethod
    def _build(cls, policy: str) -> dict:
        species_index: dict[str, int] = {}
        rows: list[list] = []
        clusters: dict[tuple[int, float, float], int] = {}

        def index_of(name: str) -> int:
            if name not in species_index:
                species_index[name] = len(species_index)
            return species_index[name]

        for point in SpeciesRepository.occurrence_points():
            restricted = bool(point.threatened) and policy != "all"
            if restricted and policy == "hide_threatened":
                continue
            if restricted and policy == "clusters_only":
                key = (
                    index_of(point.scientific_name),
                    cls._coordinate(point.latitude, cls.CLUSTER_DECIMALS),
                    cls._coordinate(point.longitude, cls.CLUSTER_DECIMALS),
                )
                clusters[key] = clusters.get(key, 0) + 1
                continue

            decimals = cls.ROUND_DECIMALS if restricted else cls.COORDINATE_DECIMALS
            rows.append(
                [
                    point.id,
                    index_of(point.scientific_name),
                    cls._coordinate(point.latitude, decimals),
                    cls._coordinate(point.longitude, decimals),
                    point.source,
                    point.quality_grade,
                    # A rounded point is drawn as an approximate area, like an obscured one.
                    bool(point.location_obscured) or restricted,
                ]
            )

        return {
            "generated_at": datetime.now(UTC).isoformat(timespec="seconds"),
            "policy": policy,
            "species": list(species_index),
            "columns": cls.POINT_COLUMNS,
            "rows": rows,
            "cluster_columns": cls.CLUSTER_COLUMNS,
            "clusters": [[*key, count] for key, count in sorted(clusters.items())],
        }

    @classmethod
    def body(cls) -> tuple[str, bool]:
        """Return (JSON body, is_cached).

        The serialized body itself is cached, so a cache hit sends the stored text as is
        instead of parsing and re-serializing tens of thousands of rows on every request.
        """
        policy = cls.policy()
        cache_key = cls._cache_key(policy)
        cached = CacheService.get(cache_key)
        if cached:
            return cached, True

        payload = SpeciesOccurrencePointsSchema().dump(cls._build(policy))
        body = json.dumps(payload, ensure_ascii=False)
        ttl = int(current_app.config.get("OCCURRENCE_POINTS_CACHE_TTL_SECONDS", 86400))
        CacheService.set(cache_key, body, ttl_seconds=ttl)
        return body, False

    @classmethod
    def detail(cls, observation_id: int) -> dict:
        """Popup details of one point, under the same rules as the list."""
        point = SpeciesRepository.occurrence_point(observation_id)
        if point is None:
            raise AppError(status=404, **cls.NOT_FOUND)

        policy = cls.policy()
        restricted = bool(point.threatened) and policy != "all"
        if restricted and policy == "hide_threatened":
            raise AppError(status=404, **cls.NOT_FOUND)

        detail = {
            "id": point.id,
            "scientific_name": point.scientific_name,
            "source": point.source,
            "quality": point.quality_grade,
            "obscured": bool(point.location_obscured) or restricted,
            "observed_on": point.observed_on.isoformat() if point.observed_on else None,
            "photo_url": None,
            "url": None,
            "lat": None,
            "lon": None,
        }
        if not restricted:
            # The record page and the photo can both lead to the exact place, so they are
            # only served together with the exact coordinates.
            detail["photo_url"] = point.photo_url
            detail["url"] = point.url
            detail["lat"] = cls._coordinate(point.latitude, cls.COORDINATE_DECIMALS)
            detail["lon"] = cls._coordinate(point.longitude, cls.COORDINATE_DECIMALS)
        return detail

    @classmethod
    def invalidate(cls) -> None:
        for policy in current_app.config.get("OCCURRENCE_POINTS_POLICIES", ("all",)):
            CacheService.delete(cls._cache_key(policy))
