# Specification Quality Checklist: Iceberg 目标端连接器（格式版本 1 / 2 / 3 写入）

**Purpose**: Validate specification completeness and quality before proceeding to planning
**Created**: 2026-12-11
**Feature**: [spec.md](../spec.md)

## Content Quality

- [x] No implementation details in the main body (user stories, requirements, success criteria)
- [ ] No implementation details anywhere in the file — **fails by explicit user decision**: the "设计契约（附录）" section holds the interface design and source references, and the user chose to keep only this one spec file
- [x] Focused on user value and business needs
- [x] Written for non-technical stakeholders (main body; the appendix is for implementers)
- [x] All mandatory sections completed (User Scenarios & Testing, Requirements, Success Criteria)

## Requirement Completeness

- [ ] No [NEEDS CLARIFICATION] markers remain — **2 remain**: FR-006 (O-1) and FR-016 (O-2), awaiting user answers
- [x] Requirements are testable and unambiguous (except the two carrying a marker)
- [x] Success criteria are measurable
- [x] Success criteria are technology-agnostic
- [x] All acceptance scenarios are defined (7 user stories, 25 scenarios)
- [x] Edge cases are identified (13 listed)
- [x] Scope is clearly bounded (范围之外 + appendix §1 carry-over)
- [x] Dependencies and assumptions identified (Assumptions, 8 items)

## Feature Readiness

- [x] All functional requirements have clear acceptance criteria
- [x] User scenarios cover primary flows (initial sync, CDC on V2/V3, CDC on V1, crash recovery, catalogs, table management, stop/observability)
- [x] Feature meets measurable outcomes defined in Success Criteria (SC-001 to SC-008 map to stories 1–7)
- [x] No implementation details leak into the requirement sections

## Notes

- Items marked incomplete require spec updates before `/speckit-clarify` or `/speckit-plan`.
- Validation run 1 (2026-12-11): 15 pass, 2 open, both open items are user decisions, not defects:
  - **Q1 / FR-006**: whether to add an ordering helper column to format-version-1 tables.
  - **Q2 / FR-016**: whether version-1 tables may degrade to at-least-once if the replay filter's two preconditions fail verification.
- Review & quality audit (2026-12-13): Verified all Iceberg 1.12.0 APIs and Tapdata PDK contracts against source; fixed compile/runtime API bugs (`GenericFileWriterFactory.Builder`, `Record` generics, `InternalRecordWrapper`, `CachingCatalog` → `CatalogHandle`, `DeleteFiles.deleteFromRowFilter`, `Schema.validateIdentifierField`), reliability flaws (`flush_offset_callback`, multi-table `sourceLane` barriers & heartbeat queueing, state-tracked `pending` file cleanup for R3, monotonic `_tapdata_op_ts` across restarts, PK-modifying `UPDATE` split, explicit field DDL interception), and cross-document inconsistencies across `spec.md`, `plan.md`, `research.md`, `data-model.md`, `quickstart.md`, `contracts/*.md`, and `tasks.md`.
- Implementation & Quickstart verification (2026-12-13):
  - **Passed locally (JDK 17)**: `mvn -B -pl connectors/iceberg-connector clean test package` succeeded; **37/37 unit tests passed** covering US1 (V1/V2/V3 initial sync + partitions), US2 (V2/V3 CDC upsert + Puffin DVs on V3 + PK change + multi-table barriers), US3 (V1 append + `_tapdata_op`/`_tapdata_op_ts` + replay filter), US4 (callback-crash replay recovery across V1/V2/V3, `CommitStateUnknownException`, `pending` cleanup, commit timeout), US5 (local Hadoop catalog, Hive/S3 config, `connectionTest` & Java 17 check), US6 (auto-namespace/table creation, existing table preservation, V1/V2/V3 partitioned `clearTable`, `dropTable(purge=true)`, `TapCreateIndexEvent`, field DDL sticky failures), and US7 (`StopController` timeout budget, all 4 structured log events + secret redaction). Shaded uber-jar verified with `spec.json`, `docs/iceberg_{en_US,zh_CN}.md`, and merged `META-INF/services/org.apache.hadoop.fs.FileSystem`.
  - **Pending external infrastructure / live engine**: Phase 7 T053–T056 (`OffsetComparabilityIT`, `StateDurabilityIT` live-engine O-2 checks), Phase 8 T062 (`MinioCatalogIT`, `HiveCatalogIT` against live MinIO & Hive Metastore), Phase 11 T074/T075/T076 (live-engine A1–A10 acceptance & default micro-batch throughput benchmark).
- `.specify/memory/constitution.md` is still the unfilled placeholder, so no project principles were applied to this spec.
- ORC scope added (2026-12-19), spec only, not implemented: user story count is now 8 (31 scenarios) and scope covers SC-001–SC-009, A1–A14. Three defaults await the user: Spec O-5 (follow the existing table's default format when `fileFormat` is unset), O-6 (fail precheck on an unsupported table default format), O-7 (ORC default compression `zstd`). The counts under "Requirement Completeness" and "Feature Readiness" above still reflect the original scope.
