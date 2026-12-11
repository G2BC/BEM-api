import re
from datetime import UTC, datetime

from app.repositories.species_repository import SpeciesRepository
from app.services.cache_service import CacheService
from flask import current_app


class SpeciesDashboardService:
    """Public, read-only figures for the home-page dashboard (BEM-78).

    Only visible species outside P1/P2 are included; the repository enforces it.
    The payload is cached in Redis and cleared whenever a species is created,
    edited, deleted or changed by an approved change request.
    """

    YEAR_PATTERN = re.compile(r"^\d{4}$")

    @staticmethod
    def _cache_key() -> str:
        return current_app.config.get(
            "DASHBOARD_STATISTICS_CACHE_KEY", "bem:species:dashboard-statistics:v1"
        )

    @staticmethod
    def _clean(value: str | None) -> str | None:
        if value is None:
            return None
        stripped = value.strip()
        return stripped or None

    @classmethod
    def _parse_year(cls, value: str | None) -> int | None:
        cleaned = cls._clean(value)
        if cleaned is None or not cls.YEAR_PATTERN.match(cleaned):
            return None
        return int(cleaned)

    @classmethod
    def _flag(cls, value: str | None, expected: str) -> bool:
        cleaned = cls._clean(value)
        return cleaned is not None and cleaned.upper() == expected

    @classmethod
    def _build(cls) -> dict:
        data = SpeciesRepository.dashboard_statistics()

        distributions_by_species: dict[int, list[str]] = {}
        for species_id, slug in data["distribution_rows"]:
            distributions_by_species.setdefault(species_id, []).append(slug)

        habitats_by_species: dict[int, list[str]] = {}
        for species_id, slug in data["habitat_rows"]:
            habitats_by_species.setdefault(species_id, []).append(slug)

        species = []
        for row in data["species_rows"]:
            species.append(
                {
                    "scientific_name": cls._clean(row.scientific_name),
                    "bem": cls._clean(row.bem),
                    "phylum": cls._clean(row.phylum),
                    "class_name": cls._clean(row.class_name),
                    "order": cls._clean(row.order),
                    "family": cls._clean(row.family),
                    "genus": cls._clean(row.genus),
                    "year": cls._parse_year(row.years_of_effective_publication),
                    "authors": cls._clean(row.authors),
                    "type_country": cls._clean(row.type_country),
                    "brazilian_type": cls._flag(row.brazilian_type, "T"),
                    "brazilian_type_synonym": cls._flag(row.brazilian_type_synonym, "TS"),
                    "distributions": distributions_by_species.get(row.id, []),
                    "habitats": habitats_by_species.get(row.id, []),
                }
            )

        totals = {
            "species": len(species),
            "genera": len({s["genus"] for s in species if s["genus"]}),
            "families": len({s["family"] for s in species if s["family"]}),
            "brazilian_type_species": sum(
                1 for s in species if s["brazilian_type"] or s["brazilian_type_synonym"]
            ),
            "observations": data["observations"],
        }

        return {
            "generated_at": datetime.now(UTC).isoformat(timespec="seconds"),
            "totals": totals,
            "species": species,
            "distributions": [
                {"slug": d.slug, "label_pt": d.label_pt, "label_en": d.label_en}
                for d in data["distributions"]
            ],
            "habitats": [
                {"slug": h.slug, "label_pt": h.label_pt, "label_en": h.label_en}
                for h in data["habitats"]
            ],
        }

    @classmethod
    def statistics(cls) -> tuple[dict, bool]:
        """Return (payload, is_cached)."""
        cache_key = cls._cache_key()
        cached = CacheService.get_json(cache_key)
        if cached is not None:
            return cached, True

        payload = cls._build()
        ttl = int(current_app.config.get("DASHBOARD_STATISTICS_CACHE_TTL_SECONDS", 21600))
        CacheService.set_json(cache_key, payload, ttl_seconds=ttl)
        return payload, False

    @classmethod
    def invalidate(cls) -> None:
        CacheService.delete(cls._cache_key())
