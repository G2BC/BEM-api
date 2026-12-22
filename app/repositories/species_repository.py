from app.exceptions import AppError
from app.extensions import db
from app.models.decay_type import DecayType
from app.models.distribution import Distribution
from app.models.growth_form import GrowthForm
from app.models.habitat import Habitat
from app.models.nutrition_mode import NutritionMode
from app.models.observation import Observation
from app.models.reference import Reference  # noqa: F401 – needed for selectinload
from app.models.species import Species
from app.models.species_characteristics import SpeciesCharacteristics
from app.models.species_characteristics_habitat import SpeciesCharacteristicsHabitat
from app.models.species_distribution import SpeciesDistribution
from app.models.species_similarity import SpeciesSimilarity
from app.models.substrate import Substrate
from app.models.taxon import Taxon
from app.utils.object_storage import normalize_object_url
from sqlalchemy import case, func, or_
from sqlalchemy.orm import selectinload

LIKE_ESCAPE = "\\"


def _escape_like(value: str) -> str:
    """Escape LIKE wildcards so user input is matched literally."""
    return (
        value.replace(LIKE_ESCAPE, LIKE_ESCAPE * 2)
        .replace("%", LIKE_ESCAPE + "%")
        .replace("_", LIKE_ESCAPE + "_")
    )


def _contains_pattern(value: str) -> str:
    """Case-insensitive "contains" pattern with LIKE wildcards escaped."""
    return f"%{_escape_like(value)}%"


class SpeciesRepository:
    DOMAIN_MODELS = {
        "growth_form": GrowthForm,
        "nutrition_mode": NutritionMode,
        "substrate": Substrate,
        "habitat": Habitat,
        "decay_type": DecayType,
    }
    THREATENED_IUCN_CATEGORIES = {
        "CR",
        "EN",
        "VU",
    }

    @classmethod
    def list(
        cls,
        search: str | None = "",
        country: str | None = "",
        bem: str | None = "",
        conservations: list[str] | None = None,
        is_visible: bool | None = None,
        page: int | None = None,
        per_page: int | None = None,
        distributions: list[str] | None = None,
    ):
        observations_count = (
            db.session.query(
                Observation.species_id,
                func.count(Observation.id).label("observations_count"),
            )
            .group_by(Observation.species_id)
            .subquery()
        )
        normalized_bem = func.upper(func.trim(Species.bem))
        bem_order = case(
            (normalized_bem == "BEM1", 0),
            (normalized_bem == "BEM2", 1),
            (normalized_bem == "BEM3", 2),
            (normalized_bem == "BEM4", 3),
            (normalized_bem == "BEM5", 4),
            (normalized_bem == "BEM6", 5),
            (normalized_bem == "BEM7", 6),
            (normalized_bem == "BEM8", 7),
            (normalized_bem == "BEM9", 8),
            (normalized_bem == "BEM10", 9),
            (normalized_bem == "P1", 10),
            (normalized_bem == "P2", 11),
            else_=8,
        )

        base = (
            db.session.query(
                Species,
                func.coalesce(observations_count.c.observations_count, 0).label(
                    "observations_count"
                ),
            )
            .outerjoin(observations_count, observations_count.c.species_id == Species.id)
            .options(
                selectinload(Species.photos),
                selectinload(Species.characteristics).selectinload(
                    SpeciesCharacteristics.nutrition_modes
                ),
                selectinload(Species.characteristics).selectinload(SpeciesCharacteristics.habitats),
                selectinload(Species.characteristics).selectinload(
                    SpeciesCharacteristics.growth_forms
                ),
                selectinload(Species.characteristics).selectinload(
                    SpeciesCharacteristics.substrates
                ),
                selectinload(Species.characteristics).selectinload(
                    SpeciesCharacteristics.decay_types
                ),
                selectinload(Species.similar_species_links).selectinload(
                    SpeciesSimilarity.similar_species
                ),
            )
            .order_by(bem_order.asc(), Species.scientific_name.asc())
        )

        filters = []

        if search := (search or "").strip():
            filters.append(
                or_(
                    Species.scientific_name.ilike(_contains_pattern(search), escape=LIKE_ESCAPE),
                    Species.common_name.ilike(_contains_pattern(search), escape=LIKE_ESCAPE),
                )
            )

        if country:
            filters.append(
                Species.type_country.ilike(_contains_pattern(country), escape=LIKE_ESCAPE)
            )

        if bem:
            filters.append(Species.bem == bem)

        if is_visible is not None:
            filters.append(Species.is_visible.is_(is_visible))

        if distributions:
            slugs = [s.strip().upper() for s in distributions if s.strip()]
            if slugs:
                filters.append(Species.distributions.any(Distribution.slug.in_(slugs)))

        if conservations:
            statuses = [s.strip().upper() for s in conservations if s.strip()]
            if statuses:
                filters.append(
                    Species.characteristics.has(
                        SpeciesCharacteristics.conservation_status.in_(statuses)
                    )
                )

        if filters:
            base = base.filter(*filters)

        if page:
            result = base.paginate(page=page, per_page=per_page, error_out=False)
            result.items = [cls._attach_observations_count(row) for row in result.items]
            return result

        return [cls._attach_observations_count(row) for row in base.all()]

    @staticmethod
    def _attach_observations_count(row):
        species, observations_count = row
        species.observations_count = int(observations_count or 0)
        return species

    @staticmethod
    def _species_query(include_hidden: bool):
        return (
            Species.query if include_hidden else Species.query.filter(Species.is_visible.is_(True))
        )

    @classmethod
    def statistics(cls, *, include_hidden: bool = False) -> dict[str, int]:
        is_bem = Species.bem.in_(["BEM1", "BEM2", "BEM3", "BEM4", "BEM5", "BEM6"])
        is_brazilian_type = (Species.brazilian_type == "T") | (
            Species.brazilian_type_synonym == "TS"
        )
        normalized_iucn = func.upper(func.trim(SpeciesCharacteristics.conservation_status))

        species_counts = (
            cls._species_query(include_hidden)
            .outerjoin(
                SpeciesCharacteristics,
                SpeciesCharacteristics.species_id == Species.id,
            )
            .with_entities(
                func.count(Species.id).filter(is_bem).label("edible_brazil_species"),
                func.count(Species.id)
                .filter(normalized_iucn.in_(cls.THREATENED_IUCN_CATEGORIES))
                .label("extinction_risk_species"),
                func.count(Species.id).filter(is_brazilian_type).label("brazilian_type_species"),
            )
            .one()
        )

        observations = Observation.query
        if not include_hidden:
            observations = observations.join(Observation.species).filter(
                Species.is_visible.is_(True)
            )
        observations = observations.with_entities(func.count(Observation.id)).scalar() or 0

        return {
            "edible_brazil_species": int(species_counts.edible_brazil_species or 0),
            "observations": int(observations),
            "extinction_risk_species": int(species_counts.extinction_risk_species or 0),
            "brazilian_type_species": int(species_counts.brazilian_type_species or 0),
        }

    @classmethod
    def _dashboard_species_query(cls, include_hidden: bool = False):
        """Species of the public dashboard and map: the visibility rule of _species_query,
        without the poisonous categories (P1, P2)."""
        normalized_bem = func.upper(func.trim(Species.bem))
        return cls._species_query(include_hidden).filter(
            or_(
                Species.bem.is_(None),
                normalized_bem.notin_(Species.POISONOUS_BEM_CATEGORIES),
            )
        )

    @classmethod
    def dashboard_statistics(cls, *, include_hidden: bool = False) -> dict:
        species = cls._dashboard_species_query(include_hidden)

        species_rows = (
            species.with_entities(
                Species.id,
                Species.scientific_name,
                Species.bem,
                Species.brazilian_type,
                Species.brazilian_type_synonym,
                Species.type_country,
                Taxon.phylum,
                Taxon.class_name,
                Taxon.order,
                Taxon.family,
                Taxon.genus,
                Taxon.years_of_effective_publication,
                Taxon.authors,
            )
            .outerjoin(Taxon, Taxon.species_id == Species.id)
            .order_by(Species.scientific_name.asc())
            .all()
        )

        distribution_rows = (
            species.join(SpeciesDistribution, SpeciesDistribution.species_id == Species.id)
            .join(Distribution, Distribution.id == SpeciesDistribution.distribution_id)
            .with_entities(SpeciesDistribution.species_id, Distribution.slug)
            .order_by(Distribution.slug.asc())
            .all()
        )

        habitat_rows = (
            species.join(
                SpeciesCharacteristicsHabitat,
                SpeciesCharacteristicsHabitat.species_id == Species.id,
            )
            .join(Habitat, Habitat.id == SpeciesCharacteristicsHabitat.habitat_id)
            .with_entities(SpeciesCharacteristicsHabitat.species_id, Habitat.slug)
            .order_by(Habitat.slug.asc())
            .all()
        )

        distribution_slugs = {slug for _, slug in distribution_rows}
        habitat_slugs = {slug for _, slug in habitat_rows}

        distributions = (
            Distribution.query.filter(Distribution.slug.in_(distribution_slugs))
            .order_by(Distribution.slug.asc())
            .all()
            if distribution_slugs
            else []
        )
        habitats = (
            Habitat.query.filter(Habitat.slug.in_(habitat_slugs)).order_by(Habitat.slug.asc()).all()
            if habitat_slugs
            else []
        )

        observations = (
            species.join(Observation, Observation.species_id == Species.id)
            .with_entities(func.count(Observation.id))
            .scalar()
            or 0
        )

        return {
            "species_rows": species_rows,
            "distribution_rows": distribution_rows,
            "habitat_rows": habitat_rows,
            "distributions": distributions,
            "habitats": habitats,
            "observations": int(observations),
        }

    THREATENED_IUCN_CATEGORIES = ("CR", "EN", "VU")

    @classmethod
    def _occurrence_point_columns(cls):
        """Observation columns plus whether the species is threatened (IUCN CR, EN or VU)."""
        threatened = func.coalesce(
            func.upper(func.trim(SpeciesCharacteristics.conservation_status)).in_(
                cls.THREATENED_IUCN_CATEGORIES
            ),
            False,
        ).label("threatened")
        return (
            Observation.id,
            Observation.species_id,
            Species.scientific_name,
            Observation.latitude,
            Observation.longitude,
            Observation.source,
            Observation.quality_grade,
            Observation.location_obscured,
            Observation.observed_on,
            Observation.photo_url,
            Observation.url,
            threatened,
        )

    @classmethod
    def _occurrence_points_query(cls, include_hidden: bool = False):
        """Points with coordinates of the dashboard species (same rule as the dashboard)."""
        return (
            cls._dashboard_species_query(include_hidden)
            .join(Observation, Observation.species_id == Species.id)
            .outerjoin(SpeciesCharacteristics, SpeciesCharacteristics.species_id == Species.id)
            .with_entities(*cls._occurrence_point_columns())
            .filter(
                Observation.latitude.isnot(None),
                Observation.longitude.isnot(None),
            )
        )

    @classmethod
    def occurrence_points(cls) -> list:
        return cls._occurrence_points_query().order_by(Observation.id.asc()).all()

    @classmethod
    def occurrence_point(cls, observation_id: int):
        """One point, or None when it does not exist or its species is hidden or P1/P2."""
        return cls._occurrence_points_query().filter(Observation.id == observation_id).first()

    @classmethod
    def get(cls, species: str | None = "", is_visible: bool | None = None):
        if not species:
            return None

        base = Species.query.options(
            selectinload(Species.photos),
            selectinload(Species.taxonomy),
            selectinload(Species.references),
            selectinload(Species.distributions),
            selectinload(Species.characteristics).selectinload(
                SpeciesCharacteristics.nutrition_modes
            ),
            selectinload(Species.characteristics).selectinload(SpeciesCharacteristics.habitats),
            selectinload(Species.characteristics).selectinload(SpeciesCharacteristics.growth_forms),
            selectinload(Species.characteristics).selectinload(SpeciesCharacteristics.substrates),
            selectinload(Species.characteristics).selectinload(SpeciesCharacteristics.decay_types),
            selectinload(Species.similar_species_links).selectinload(
                SpeciesSimilarity.similar_species
            ),
        ).order_by(Species.scientific_name.asc())

        if is_visible is not None:
            base = base.filter(Species.is_visible.is_(is_visible))

        return cls._match_species(base, species)

    @staticmethod
    def _match_species(base, species: str):
        if species.isdigit():
            id = int(species)
            base = base.filter(Species.id == id)
            return base.first()

        name = species.replace("+", " ")
        base = base.filter(Species.scientific_name.ilike(_escape_like(name), escape=LIKE_ESCAPE))
        results = base.all()
        if len(results) > 1:
            raise AppError(
                pt="Múltiplas espécies encontradas com esse nome.",
                en="Multiple species found with that name.",
            )
        return results[0] if results else None

    @classmethod
    def country_select(
        cls,
        search: str | None = "",
        *,
        include_hidden: bool = False,
    ):
        search = (search or "").strip()

        query = cls._species_query(include_hidden).with_entities(Species.type_country).distinct()

        if search:
            query = query.filter(
                Species.type_country.ilike(_contains_pattern(search), escape=LIKE_ESCAPE)
            )

        query = query.order_by(Species.type_country.asc())

        countries = query.all()

        options = [{"label": country, "value": country} for (country,) in countries if country]

        return options

    @classmethod
    def bem_select(
        cls,
        search: str | None = "",
        *,
        include_hidden: bool = False,
    ):
        search = (search or "").strip()

        query = (
            cls._species_query(include_hidden)
            .with_entities(Species.bem)
            .filter(Species.bem.isnot(None), func.trim(Species.bem) != "")
            .group_by(Species.bem)
        )

        if search:
            query = query.filter(Species.bem.ilike(_contains_pattern(search), escape=LIKE_ESCAPE))

        query = query.order_by(
            case((Species.bem.ilike("BEM%"), 0), else_=1).asc(),
            func.length(Species.bem).asc(),
            Species.bem.asc(),
        )

        bems = query.all()

        options = [{"label": bem, "value": bem} for (bem,) in bems if bem]

        return options

    @classmethod
    def distributions_select(cls):
        distributions = Distribution.query.order_by(Distribution.slug.asc()).all()
        return distributions

    @classmethod
    def distribution_occurrence_statistics(cls, *, include_hidden: bool = False) -> dict[str, dict]:
        query = (
            db.session.query(
                Distribution.slug.label("distribution"),
                Species.bem.label("classification"),
                func.count(Species.id).label("species_count"),
            )
            .join(
                SpeciesDistribution,
                SpeciesDistribution.distribution_id == Distribution.id,
            )
            .join(Species, Species.id == SpeciesDistribution.species_id)
            .filter(Species.bem.isnot(None), func.trim(Species.bem) != "")
        )
        if not include_hidden:
            query = query.filter(Species.is_visible.is_(True))
        rows = (
            query.group_by(Distribution.slug, Species.bem)
            .order_by(Distribution.slug.asc(), Species.bem.asc())
            .all()
        )

        statistics: dict[str, dict] = {}
        for distribution, classification, species_count in rows:
            distribution_stats = statistics.setdefault(
                distribution,
                {
                    "occurrences_count": 0,
                    "classifications_count": {},
                },
            )
            count = int(species_count or 0)
            distribution_stats["occurrences_count"] += count
            distribution_stats["classifications_count"][classification] = count

        return statistics

    @classmethod
    def species_select(
        cls,
        search: str | None = "",
        exclude_species_id: int | None = None,
        *,
        include_hidden: bool = False,
    ):
        search = (search or "").strip()
        query = cls._species_query(include_hidden).options(selectinload(Species.photos))

        if search:
            query = query.filter(
                Species.scientific_name.ilike(_contains_pattern(search), escape=LIKE_ESCAPE)
            )
        if exclude_species_id is not None:
            query = query.filter(Species.id != exclude_species_id)

        species_list = query.order_by(Species.scientific_name.asc()).all()

        def pick_photo(species: Species) -> str | None:
            photos = getattr(species, "photos", None) or []
            if not photos:
                return None

            ordered = sorted(photos, key=lambda photo: getattr(photo, "photo_id", 0))
            featured = next(
                (photo for photo in ordered if bool(getattr(photo, "featured", False))),
                None,
            )
            chosen = featured or ordered[0]
            return normalize_object_url(getattr(chosen, "medium_url", None))

        return [
            {
                "id": item.id,
                "label": item.scientific_name,
                "photo": pick_photo(item),
            }
            for item in species_list
        ]

    @classmethod
    def domain_select(
        cls,
        domain: str,
        search: str | None = "",
    ):
        model = cls.DOMAIN_MODELS.get((domain or "").strip().lower())
        if not model:
            allowed = ", ".join(sorted(cls.DOMAIN_MODELS.keys()))
            raise ValueError(f"`domain` inválido. Use um de: {allowed}")

        search = (search or "").strip()
        query = model.query.filter(model.is_active.is_(True))

        if search:
            query = query.filter(
                (model.label_pt.ilike(_contains_pattern(search), escape=LIKE_ESCAPE))
                | (model.label_en.ilike(_contains_pattern(search), escape=LIKE_ESCAPE))
                | (model.slug.ilike(_contains_pattern(search), escape=LIKE_ESCAPE))
            )

        items = query.order_by(model.label_pt.asc()).all()

        return [
            {
                "value": item.id,
                "label_pt": item.label_pt,
                "label_en": item.label_en,
            }
            for item in items
        ]

    @classmethod
    def get_ncbi_taxon_id(cls, species: str, *, include_hidden: bool = False):
        query = cls._species_query(include_hidden).with_entities(
            Species.id, Species.ncbi_taxonomy_id
        )
        row = cls._match_species(query, species)
        if row is None:
            raise AppError(pt="Espécie não encontrada.", en="Species not found.", status=404)
        return row.ncbi_taxonomy_id

    @staticmethod
    def get_by_id(species_id: int) -> "Species | None":
        return (
            Species.query.options(selectinload(Species.references))
            .filter(Species.id == species_id)
            .first()
        )

    @classmethod
    def exists_by_id(cls, species_id: str | None = "") -> bool:
        if not species_id:
            return False

        species = Species.query.with_entities(Species.id).filter(Species.id == species_id).first()
        return species is not None

    @classmethod
    def list_outdated(cls, page: int | None = None, per_page: int | None = None):
        base = (
            Species.query.with_entities(
                Species.id, Species.scientific_name, Species.mycobank_index_fungorum_id
            )
            .filter(Species.is_outdated_mycobank.is_(True))
            .order_by(Species.scientific_name.asc())
        )

        if page:
            return base.paginate(page=page, per_page=per_page, error_out=False)
        return base.all()

    @staticmethod
    def stage(species) -> None:
        """add + flush to generate the species.id without committing."""
        db.session.add(species)
        db.session.flush()

    @staticmethod
    def save(species) -> None:
        """add + commit."""
        db.session.add(species)
        db.session.commit()

    @staticmethod
    def rollback() -> None:
        db.session.rollback()

    @staticmethod
    def delete(species) -> None:
        """delete + commit. IntegrityError propagates to the caller."""
        db.session.delete(species)
        db.session.commit()

    @staticmethod
    def delete_similarities_by_species_id(species_id: int) -> None:
        SpeciesSimilarity.query.filter(
            or_(
                SpeciesSimilarity.species_id == species_id,
                SpeciesSimilarity.similar_species_id == species_id,
            )
        ).delete(synchronize_session=False)
