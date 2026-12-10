# CityFlow risks

These are the project and technical risks from [project plan section 15](CityFlow_project_plan.md#15-risks). The **Owner** column is intentionally blank for the team to assign.

## Project / management risks

| Risk | Likelihood | Impact | Mitigation | Owner |
|---|---|---|---|---|
| Only 4 of 6 members are present each session | High | Medium | Keep tickets finishable in one afternoon; assign async tasks and PR reviews to absent members |  |
| Knowledge silos (jury asks anyone) | Medium | High | Rotate roles, cross-review, and hold an end-of-session explain round |  |
| Scope creep (traffic data, extra views) | Medium | Medium | Treat section 3.1 as the scope contract; require team agreement for changes |  |
| Late integration | Medium | High | Vertical slice by J4, MVP by J5; demo the full path at each session |  |
| Lost time (calendar gaps) | Medium | High | Confirm session dates; freeze features at the end of J7 |  |
| Laptop memory pressure (Kafka + ClickHouse + Airflow) | High | Medium | Use Compose profiles; start Airflow only when working on DAGs |  |

## Technical / content risks

| Risk | Likelihood | Impact | Mitigation | Owner |
|---|---|---|---|---|
| Contract changes late | Medium | High | Freeze v1; allow additive optional changes only |  |
| Double counting after redelivery/replay | Medium | High | Transactional deduplication, idempotent ClickHouse storage, batch rollups, and tests |  |
| Out-of-order or late events | Medium | Medium | Key by `parking_id`; retain `event_time` and `ingested_at`; use a lateness window |  |
| Silent failure displayed as “0” | Medium | High | Use `INCERTAIN` state and a dedicated test |  |
| Team is new to ClickHouse | High | Medium | Spike on one table and one rollup in J4 |  |
| Dashboard not refreshing / stale view | Medium | Medium | Visible last-refreshed timestamp and explicit error state; end-to-end test by J5 |  |
| Windows / Docker differences between laptops | High | Medium | PowerShell equivalents in the README; every member runs the smoke test before J4 |  |
| Processor crashes between the two stores | Low | Medium | Preserve PostgreSQL-first ordering; on duplicate, still retry the ClickHouse insert |  |
