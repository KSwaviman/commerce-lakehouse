# Release readiness review — 25 December 2026

## Baseline and disposition

Reviewed the tracked-file archive of commit
`17403eb7055c655020158e51de20aee6a712b006` (78 files), matching the
provided GitHub Actions log. **Functional acceptance is established for
the supplied snapshot; final release approval remains conditional.**

| Evidence | Observed result |
|---|---|
| CI unit tests at reviewed commit | 357 passed, zero failures/skips/errors reported |
| CI package line coverage | 96% (881 statements, 38 missed) |
| CI Ruff | Passed |
| Unit execution duration | 119 seconds |
| Private snapshot regression at preceding Windows checkpoint | 17 passed |
| Databricks orchestration at pinned `caee65c` | 8/8 tasks and 50/50 checks in each of two runs |
| Repeatability | 8/8 business fingerprints identical; fresh stage run IDs |
| Financial control | 9,994 order lines and 278,417.03 exact signed profit |
| Archived CI artifact | [Run 51735545715](https://github.com/KSwaviman/commerce-lakehouse/actions/runs/51735545715), artifact 17829500188 |

CI evidence is from supplied logs, not a live GitHub API retrieval. The
reviewed archive contains no Git history. The existing CI artifact has
limited retention; retain the aggregate evidence in version-controlled
documentation. The current release branch must pass CI after changes.

## Review findings

| ID | Severity | Finding / impact | Disposition |
|---|---|---|---|
| R-01 | High | Approved file checksums were evaluated by the subsequent Bronze validation task, after the Bronze runner could overwrite valid tables with a different but structurally valid snapshot. | Add manifest admission inside the audited runner before business writes, verify expected source counts before publication, recheck hashes before first write. Retain post-write acceptance checks. |
| R-02 | High (production expansion) | Delta overwrites are atomic per table, not across Bronze/Silver/Gold, and max_concurrent_runs applies only to the one job. A failed run or an independent writer may expose mixed data. | Explicit single-writer assumption and complete-rerun recovery. An atomic publish pointer/versioned snapshot and shared writer controls are future production requirements. Do not claim these exist. |
| R-03 | Medium | README still declares implementation planned; architecture references a nonexistent monitoring.data_quality_results and outdated notebook paths elsewhere. | Refresh README, architecture and requirements traceability before release. Actual monitoring tables: pipeline_runs, ingestion_files, silver_publications, gold_publications. |
| R-04 | Medium | GitHub archive does not establish full history security; cloud roles, log access and effective table permissions not inspected. Manual SQL notebook defaults to showing customer rows, although job explicitly disables this. | Review all reachable Git history locally and restrict data-bearing workspace output. Prefer opt-in customer display; no public export. |
| R-05 | Medium (production expansion) | Snapshot gates fix expected counts/checksums; JSON validation is bounded to 64 MiB; repeated exact comparisons and hash-list aggregation suit the 3.3 MB input but are not a scale benchmark. | Accept for the assigned snapshot. For real scale adopt immutable partitioned inputs, distributed admission checks, versioned manifests, profile Spark plans and replace global hash-list checks. |
| R-06 | Medium | Latest-successful audit checks rely on timestamps and exclusive writers; same-count external Silver mutation is not fully detected by audit counts. | Document limitation. Enterprise environment should pin Delta versions and enforce least privilege. |
| R-07 | Low | GitHub Actions use version tags rather than immutable action SHA pins; pandas/transitive dependencies and runner image are not fully locked. | Pin actions and lock dependencies in a managed enterprise release process; current CI log records resolved versions and action revisions. |
| R-08 | Low | Bronze acceptance uses Python assert, which is disabled under optimized execution. The verified notebook runtime has assertions enabled. | Keep normal notebook execution; migrate operational checks to explicit exceptions when broadening runtime support. |

No critical correctness defect was identified in the successful supplied
snapshot from this review. This does not guarantee absence of defects.
No unmeasured production SLA, stress-test result or recovery-time target
is claimed.

## Strengths retained

- Pure PySpark transformation modules; explicit schemas and decimal arithmetic.
- Many-to-one dimension validation prevents product join fan-out; missing
  dimensions retain facts and signed profit.
- Source regression uses independently derived benchmark counts and totals.
- Post-write reconciliation uses exact multiset comparisons, not only counts.
- Thin cloud adapters and Git-pinned sequential orchestration; failure blocks
  downstream tasks; audit events distinguish failed/incomplete runs.
- Synthetic CI inputs, credential-free repository, no source files in Git archive.

## Privacy review of the supplied archive

- 78 tracked files; no three original input files, no notebook-output files.
- Targeted credential pattern search (Databricks tokens, common GitHub tokens,
  private-key headers, workspace URLs): zero matches.
- Exact substring comparison against actual customer email/phone/address source
  values of at least eight characters: zero distinct matches.
- Original private input checksums verified against the committed manifest.
- No missing relative Markdown links detected by the simple link scan.

These are bounded checks, not a comprehensive secret scanner or a historical
credential audit. This baseline review did not cover history; the subsequent targeted reachable-history checks are recorded below. Cloud diagnostics
can contain sensitive source values; the source, Bronze and name-bearing
downstream tables require authorized access.

## R-01 test-first hardening

Author-side RED: 12 newly written tests failed against the baseline because
the approved-manifest admission interface was missing. GREEN: all 12 passed
after adding the pre-write manifest interface. The combined targeted suite
(Bronze publication, source validation and new admission tests) passed 54/54
locally; Ruff passed. Tests cover same-size checksum
change, wrong file size, missing source, unexpected manifest filename, invalid
row/size/hash/entry types, malformed JSON, successful admission, count-gate
failure and file change during preparation. Mocked writer tests explicitly
verify no publish on admission failures.

The assessment ingestion notebook always supplies the committed manifest.
The reusable runner still accepts an omitted manifest for generic callers;
that mode does not certify the approved snapshot. A second pre-write check
detects a changed file during preparation, but is not a transaction lock:
files must be immutable until every lazy Spark read and write completes.

## Release gate disposition

1. CI at cfa27d3: 369 passed, 96% coverage, 136.30 seconds. Private regression and full local Linux unit suites passed.
2. Both hardened executions succeeded; all eight business fingerprints match across all four executions.
3. Targeted history review and reviewer instructions completed; independent reproduction remains unobserved.
4. Final documentation prepared; versioned release awaits final commit CI, merge and tag.

## Subsequent hardening evidence

Windows targeted suite: 54 passed; private regression: 17 passed; Ruff passed. Independent local Linux suite on the reconstructed hardened code snapshot: 369 passed, 96% coverage, 292.78 seconds. Both hardened cloud executions succeeded; the second hardened fingerprint comparison matched all eight first-hardened and prior original fingerprints. Source admission R-01 implemented and exercised on the approved source. Targeted reachable Git history checks returned no matches. See [final acceptance](final_acceptance.md) for evidence limitations and [production readiness](production_readiness.md) for remaining enterprise gaps.
