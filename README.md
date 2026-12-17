# PE-SL-03_1374 — Sarathi Logistics lakehouse + Gen AI (practice paper)

* **Name**: Bhavesh Yadav
* **Candidate ID**: 1374
* **Catalog**: `SarathLog` (schemas: `landing`, `bronze`, `silver`, `gold`, `ops`, `ai`; volumes: `landing.raw`, `ops.pipeline_state`)

## Models used

* **`ai_gen`** (Databricks Foundation Model APIs, served through SQL AI functions) — Task 7 driver-note extraction, Task 8 contract QA assistant, LLM-as-judge evaluation, and contract-terms extraction.
* **`databricks-gte-large-en`** — embedding model behind the Task 8 Vector Search index (`SarathLog.ai.contract_clauses_index`, endpoint `pesl03-contract-vs`).
* **MLflow** — evaluation recording (Task 7, Task 8) and the Task 9 credit-claim agent model (`Gen Ai/credit_claim_agent_model.py`).

## Where each task's work and results live

| Task | Files in this repository | Results (tables / assets) |
| --- | --- | --- |
| 1 — Bronze ingestion | `Bronze/1_Setup`, `Bronze/1_ingestion` | `SarathLog.bronze.*` (8 structured tables + `shipment_events` Auto Loader), `ops.ingestion_log` |
| 2 — Trusted layer (cleaning) | `Silver/2_customer_cleaing.py`, `2_Hub_cleaing.py`, `2_vechicle_cleaning.py`, `2_rate_card_cleaning.py`, `2_driver_cleaing.py`, `2_shipments_clean.py`, `2_Invoice_cleaning.py`, `2_shipment_event_cleaing.py` | `SarathLog.silver.*` cleaned tables + `<entity>_quarantine` tables |
| 3 — Driver history | `Silver/3_Driver_history.py` | `silver.dim_driver_history` (52 rows, 42 current), `ops.driver_history_log` |
| 4 — Freight, delivery performance & billing | `Gold/4_Freight, delivery performance and billing` | `gold` star schema (dims + `fact_shipments`, `fact_shipment_events`, 17 PK/FK constraints) + `gold.invoice_reconciliation` |
| 5 — Automation (DAB + job) | `databricks.yml`, `resources/pesl03_pipeline.job.yml`, `Ops/5_quality_check_and_audit` | Job "[dev yadavbhav5sh] PE-SL-03 pipeline" (12 dependent tasks, quality gate at 2%, retries + time limits) + `ops.pipeline_audit` |
| 6 — Delivery performance analysis | `Gold/6_Delivery performance analysis`, `resources/sarathi_delivery_performance.dashboard.yml` | Dashboard "Sarathi Delivery Performance" (`resources/Sarathi Delivery Performance.lvdash.json`) |
| 7 — Delivery exception intelligence | `Gen Ai/7_Delivery exception intelligence` | `silver.delivery_exception_notes_ai`, `gold.delivery_exception_intelligence` (exception codes: CONSIGNEE_UNAVAILABLE, ADDRESS_ISSUE, REFUSED_BY_CONSIGNEE, WEATHER_DISRUPTION, VEHICLE_BREAKDOWN, DAMAGED_IN_TRANSIT, PAYMENT_ISSUE, OTHER) + MLflow evaluation vs 40 reference notes |
| 8 — Contract knowledge base | `Gen Ai/8_Contract knowledge base` | `ai.contract_clauses` (56 clauses), Vector Search index `ai.contract_clauses_index` (continuous Delta Sync), 20-question evaluation in MLflow, `gold.contract_terms` (checked & corrected) |
| 9 — Late-delivery credit agent | `Gen Ai/9_Late-delivery credit agent`, `Gen Ai/credit_claim_agent_model.py` | (in progress) MLflow model + serving |

## Notes

* All compute is serverless; the Task 5 job runs ingestion → trusted layer → quality gate → driver history → business model as dependent tasks for one event delivery at a time.
* Reference date for business measures: **2026-11-30** (30 November 2026, 23:59 IST).