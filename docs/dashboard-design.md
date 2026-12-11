# FactoryIQ dashboard design

The local Streamlit app is organized around six audiences. Historical views read the PostgreSQL warehouse; database queries use an allowlist, a read-only transaction, and a ten-second statement timeout. The Operations view reads only a bounded tail of Kafka source topics so it can reflect machine and sensor events without waiting for the daily batch load. Kafka offsets are not committed by the dashboard consumer.

| View | Audience question | Key measures and data |
|---|---|---|
| Executive | Are production and quality on target? | Seven-day OEE components, units, defect rate, production cost per good unit, unplanned downtime, and line-level OEE trend |
| Operations | What are machines doing now? | Latest status and sensor readings by machine/line, event-age indicators, and latest available failure-risk score |
| Maintenance | Which assets need attention? | Thirty-day failures, unplanned downtime, MTBF/MTTR, and latest predicted risk |
| Quality | Where are defects increasing? | Daily defect counts and defect rates by product for the last 30 days |
| Inventory | What may need replenishment? | Latest quantity, reorder point, inventory value, and reorder/watch/healthy classification |
| AI Assistant | How can I explore the warehouse? | Anthropic proposes one SQL query over approved warehouse tables; SQLGlot validates its tables, columns, functions, and shape before a read-only five-second query. Results are capped at 200 rows, charted when suitable, and summarized with cautious statistical outlier flags. |

Operations refreshes every 30 seconds from at most the latest 500 records per Kafka partition. Event-time ages make stale inputs visible. Warehouse-backed views refresh on a 30-second cache and update when batch ETL loads new records; model risk scores update when the scoring CLI runs. The dashboard should use a dedicated read-only PostgreSQL role outside local development.

The assistant requires an Anthropic API key and a dedicated `factoryiq_readonly` PostgreSQL login. The reader role must not own warehouse objects or receive write privileges. Its approved schema excludes raw staging, quarantine, and processed-event tables; see the README for role setup and [`operations-and-deployment.md`](operations-and-deployment.md) for deployment guidance.
