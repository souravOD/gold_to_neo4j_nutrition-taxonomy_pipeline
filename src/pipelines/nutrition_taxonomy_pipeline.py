from typing import Dict, List

from src.adapters.neo4j.client import Neo4jClient
from src.adapters.supabase import db as pg
from src.config.settings import Settings
from src.domain.models.events import OutboxEvent
from src.utils.logging import configure_logging


class NutritionTaxonomyPipeline:
    """Synchronize nutrition_categories and nutrition_definitions into Neo4j."""

    def __init__(self, settings: Settings, pg_pool: pg.PostgresPool, neo4j: Neo4jClient):
        self.settings = settings
        self.pg_pool = pg_pool
        self.neo4j = neo4j
        self.log = configure_logging("nutrition_taxonomy_pipeline")

    # ===================== DATA LOADERS =====================
    def load_categories(self, conn) -> List[Dict]:
        sql = """
        SELECT id, category_name, subcategory_name, description,
               parent_category_id, hierarchy_level, sort_order,
               display_name, icon_name, color_code, created_at
        FROM nutrition_categories;
        """
        return pg.fetch_all(conn, sql, ())

    def load_nutrients(self, conn) -> List[Dict]:
        sql = """
        SELECT DISTINCT ON (nd.id)
               nd.id, nd.nutrient_name, nd.nutrient_code,
               nd.usda_nutrient_id, nd.usda_nutrient_number, nd.spoonacular_name,
               nd.category, nd.subcategory, nd.unit_name, nd.recommended_daily_value,
               nd.rdv_unit, nd.description, nd.is_mandatory_fda, nd.is_essential,
               nd.rank, nd.created_at, nd.updated_at,
               nc.id AS category_node_id
        FROM nutrition_definitions nd
        LEFT JOIN nutrition_categories nc
          ON LOWER(nc.category_name) = LOWER(nd.category)
          OR (nc.subcategory_name IS NOT NULL AND LOWER(nc.subcategory_name) = LOWER(nd.subcategory))
        ORDER BY nd.id, nc.sort_order NULLS LAST;
        """
        return pg.fetch_all(conn, sql, ())

    # ===================== CYPHER =====================
    def _sync_cypher(self) -> str:
        """Replace taxonomy in-place: upsert, rebuild relationships, delete orphans."""
        return """
        WITH $categories AS categories, $nutrients AS nutrients

        // Upsert categories
        UNWIND categories AS cat
        MERGE (c:NutritionCategory {id: cat.id})
        SET c.category_name = cat.category_name,
            c.subcategory_name = cat.subcategory_name,
            c.description = cat.description,
            c.parent_category_id = cat.parent_category_id,
            c.hierarchy_level = cat.hierarchy_level,
            c.sort_order = cat.sort_order,
            c.display_name = cat.display_name,
            c.icon_name = cat.icon_name,
            c.color_code = cat.color_code,
            c.created_at = cat.created_at
        WITH categories, nutrients, collect(cat.id) AS cat_ids

        // Delete categories missing in Supabase
        MATCH (c:NutritionCategory)
        WHERE NOT c.id IN cat_ids
        DETACH DELETE c;

        WITH categories, nutrients
        // Clear parent relationships
        MATCH (:NutritionCategory)-[r:PARENT_OF]->(:NutritionCategory)
        DELETE r;

        WITH categories, nutrients
        // Rebuild category hierarchy
        UNWIND categories AS cat
        MATCH (child:NutritionCategory {id: cat.id})
        OPTIONAL MATCH (parent:NutritionCategory {id: cat.parent_category_id})
        WHERE cat.parent_category_id IS NOT NULL AND parent IS NOT NULL
        MERGE (parent)-[:PARENT_OF]->(child);

        WITH categories, nutrients
        // Upsert nutrient definitions
        UNWIND nutrients AS n
        MERGE (nd:NutrientDefinition {id: n.id})
        SET nd.nutrient_name = n.nutrient_name,
            nd.nutrient_code = n.nutrient_code,
            nd.usda_nutrient_id = n.usda_nutrient_id,
            nd.usda_nutrient_number = n.usda_nutrient_number,
            nd.spoonacular_name = n.spoonacular_name,
            nd.category = n.category,
            nd.subcategory = n.subcategory,
            nd.unit_name = n.unit_name,
            nd.recommended_daily_value = n.recommended_daily_value,
            nd.rdv_unit = n.rdv_unit,
            nd.description = n.description,
            nd.is_mandatory_fda = n.is_mandatory_fda,
            nd.is_essential = n.is_essential,
            nd.rank = n.rank,
            nd.created_at = n.created_at,
            nd.updated_at = n.updated_at
        WITH nutrients, collect(n.id) AS nutrient_ids

        // Delete nutrients missing in Supabase
        MATCH (nd:NutrientDefinition)
        WHERE NOT nd.id IN nutrient_ids
        DETACH DELETE nd;

        WITH nutrients
        // Clear nutrient -> category links
        MATCH (nd:NutrientDefinition)-[rel:BELONGS_TO_CATEGORY]->(:NutritionCategory)
        DELETE rel;

        WITH nutrients
        // Rebuild nutrient category links
        UNWIND nutrients AS n
        MATCH (nd:NutrientDefinition {id: n.id})
        OPTIONAL MATCH (cat:NutritionCategory {id: n.category_node_id})
        FOREACH (_ IN CASE WHEN cat IS NULL THEN [] ELSE [1] END |
          MERGE (nd)-[:BELONGS_TO_CATEGORY]->(cat)
        );
        """

    # ===================== OPERATIONS =====================
    def sync_taxonomy(self) -> None:
        with self.pg_pool.connection() as conn:
            categories = self.load_categories(conn)
            nutrients = self.load_nutrients(conn)

        params = {"categories": categories, "nutrients": nutrients}
        self.neo4j.write(self._sync_cypher(), params)
        self.log.info(
            "Synced nutrition taxonomy",
            extra={"categories": len(categories), "nutrients": len(nutrients)},
        )

    def handle_event(self, event: OutboxEvent) -> None:
        # For any taxonomy event (insert/update/delete), rebuild the taxonomy from Gold to keep it authoritative.
        self.log.info("Processing taxonomy event", extra={"event_id": event.id, "table": event.table_name, "op": event.op})
        self.sync_taxonomy()
