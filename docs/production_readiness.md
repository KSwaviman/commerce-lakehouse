# Production readiness — controls and boundaries

## Assessment deployment

The solution is operational on Databricks Free Edition for the supplied checksummed full snapshot and serialized execution. The design is intended to demonstrate enterprise engineering judgment without asserting unsupported production service guarantees.

| Capability | Implemented / verified | Remaining enterprise requirement |
|---|---|---|
| Source integrity | Exact manifest paths, sizes, hashes and row controls before write | Immutable object versions, signed manifests, ingestion boundary with atomic file delivery |
| Schema and keys | Strict schema and type contracts, deterministic dimensional keys | Versioned contract evolution, quarantine workflow and source owner SLA |
| Financial correctness | Fixed-scale decimal, line rounding, exact reconciliations | Agreed currency/finance policy for future inputs |
| Publication | Managed Delta per-table overwrite, prechecks, post-write equality | Versioned multi-table publication pointer and concurrent-writer exclusion |
| Recovery | Failed/incomplete audit blocks downstream; documented full rerun | Tested DR procedure, RTO/RPO and retained recovery points |
| Observability | Append-only run and per-file/publication audits; job task status | Central metrics, alerts, dashboards, retention and PII-safe logging policy |
| Security | No source/credential patterns in targeted archive/history checks; SQL details off in job | Managed identities/least privilege, access reviews, secret scanning and enterprise permissions |
| Testing | Segregated synthetic unit, private source regression, real cloud checks | Dedicated integration environments, failure injection, load and scale benchmark |
| CI/CD | GitHub Actions lint/unit evidence, Git-pinned manual deployment | Environment promotion, approvals, action/dependency immutability and rollback automation |
| Scalability | Spark built-ins, explicit projections, bounded JSON structural checks | Partitioned immutable storage, incremental strategy when justified, Spark plan/profile benchmarks |

## Priority risks and decisions

1. **Multi-table consistency (high for production).** Delta commits each table independently. A failed write or independent mutation can leave mismatched publications. Never claim job-local concurrency is a distributed lock.
2. **Source mutability (high).** Manifest admission detects incorrect files but cannot prevent a concurrent writer changing bytes after the last check. Protect landing and use immutable versions for enterprise workloads.
3. **Scale (medium).** JSON array admission is limited to 64 MiB; exact comparisons and fingerprint aggregation are designed for the small supplied snapshot. Move to partitioned records and distributed metrics before expansion.
4. **External mutation (medium).** Metadata/audit counts do not guarantee all Silver values remain unchanged after unauthorized external writes. Pin Delta versions and restrict identities.
5. **Governance and operations (medium).** Customer names remain identifying data; platform errors may log confidential values. Restrict workspace access and audit visibility. No production permissions audit or service SLA has been performed.
6. **Software supply chain (medium/low).** CI uses versioned action tags and some dependency ranges. Formal enterprise promotion should lock dependencies and action SHAs.

No additional speculative framework or distributed complexity is required to satisfy the current static-file assignment. Future extensions require new contracts and tests. The [release readiness review](release_readiness_review.md) retains the original review findings and the [runbook](operational_runbook.md) describes the actual recovery procedure.
