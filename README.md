# Pipeline: nutrition-taxonomy

Scope: Sync nutrition taxonomy (117 nutrients + 26 categories) from Supabase Gold v3 into Neo4j v3 via a Python worker. This repo is self-contained (no shared code).

Supabase source tables: nutrition_definitions, nutrition_categories
Neo4j labels touched: NutrientDefinition, NutritionCategory
Neo4j relationships touched: PARENT_OF, BELONGS_TO_CATEGORY

How it works
- Outbox-driven: worker polls `outbox_events` filtered to taxonomy tables/aggregate types, locks rows with `SKIP LOCKED`, and triggers a full taxonomy sync.
- Full sync per event: reloads all categories + nutrients from Gold, upserts nodes, rebuilds PARENT_OF and BELONGS_TO_CATEGORY edges, and deletes nodes absent from Gold (handles insert/update/delete deterministically).
- Category mapping: nutrients try to link to categories by matching `category_name` or `subcategory_name`; if no match, nutrient is upserted without a category edge.

Run
- Install deps: `pip install -r requirements.txt`
- Configure env: copy `.env.example` → `.env` and fill Postgres/Neo4j credentials.
- Start worker: `python -m src.workers.runner`

Folders
- docs/: domain notes, Cypher patterns, event routing
- src/: config, adapters (supabase, neo4j, queue), domain models/services, pipelines (aggregate upserts), workers (runners), utils
- tests/: placeholder for unit/integration tests
- ops/: ops templates (docker/env/sample cron jobs)
