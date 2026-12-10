# Node categorisation cleanup

## Goal and scope

Retire the migration code introduced with executor-configured taint categorisation. The executor's `NodeTaints` metadata becomes authoritative across the lease API, while the scheduler continues to enforce Kubernetes taints during actual placement. Remove the legacy `toleratedTaints` executor configuration and the scheduler's old-versus-new metadata completeness detection and fallback.

This is an intentional breaking upgrade boundary. Compatibility with executors that send only `NodeInfo.taints`, or with schedulers that require that field, is not a goal. Matching scheduler and executor releases are the expected deployment configuration. Do not change unknown-taint categorisation, the implicit reservation taint, or unrelated scheduling behavior.

Related work: [#5324](https://github.com/armadaproject/armada/pull/5324) introduced categorised taints and migration compatibility; [#5354](https://github.com/armadaproject/armada/pull/5354) added optional unknown-taint categorisation; [#5382](https://github.com/armadaproject/armada/pull/5382) added node-taint metrics; and [#5617](https://github.com/armadaproject/armada/pull/5617) corrected metric categories.

## Executor configuration

Remove `KubernetesConfiguration.ToleratedTaints` and the conversion of those entries into well-known taints. Keep the implicit reservation taint recognized independently of operator configuration, with its existing matching and metadata behavior. Continue applying configured user and admin patterns and `categoriseUnknownTaints` as before.

Replace uses of `toleratedTaints` in the local executor configuration, examples, documentation and tests with `taintCategorisation.wellKnownTaints.keys` where appropriate. Update `docs/armada_helm_charts.md` to document the supported configuration and the migration from the removed field. Explain that legacy entries used literal matching while the new field supports regular expressions: entries containing regex syntax may need escaping to retain literal matching. Moving an entry to `keys` assigns it the user category, unlike the legacy empty category; document the resulting categorisation and metrics change.

## Lease reporting and scheduler conversion

Mark `NodeInfo.taints` as deprecated in `pkg/executorapi/executorapi.proto`, preserving its name and field number 2. New executors populate `NodeInfo.node_taints` only, including all taints with their metadata. Regenerate the tracked protobuf outputs using the project's `mage proto` workflow.

The scheduler converts each valid metadata entry into both the corresponding `schedulerobjects.Node.node_taints` entry and the raw Kubernetes taint inventory used by existing scheduling code. Derive reservation information from this same valid inventory. Do not read `NodeInfo.taints` as a fallback. A node with no taints has an empty `node_taints` list and remains valid.

The existing raw scheduler-side representation remains where required for placement, node type indexing, reservation handling and related operations; it is a derived scheduling view, not an alternative lease-report format. Preserve synthetic taint updates and copies in both relevant views. Remove only structures and conversion logic that are genuinely redundant after this change.

## Submit checks and malformed entries

Remove the per-node metadata completeness flag, its inventory comparison, its constructor and copy plumbing, and the legacy submit-check branch. Apply the existing metadata-aware submit-check transformation consistently to nodes. Preserve its treatment of cordon, master, user-facing, categorised admin and empty-category taints, as well as actual placement's enforcement of the raw taint view.

If a reported metadata entry or its embedded Kubernetes taint is missing, log a warning identifying the executor and node, omit that entry from both scheduler-side views, and retain the node and the remaining valid entries. Do not warn for an ordinary empty list. This deliberately accepts the risk that the scheduler cannot enforce a missing taint; it does not provide mixed-version detection.

## Rollout and compatibility

The cleanup removes both directions of the lease-report compatibility bridge. An old executor communicating with the new scheduler, or a new executor communicating with an old scheduler that relies on the raw field, can cause taints to be omitted from scheduling decisions. An empty repeated metadata field cannot distinguish an untainted node from an old executor that omitted the field; no automatic compatibility detection is added.

Executor reports are persisted in Postgres. Operators must ensure stored reports include categorised taints and that current reports have been received from updated executors before relying on them. Coordinate the upgrade and prevent scheduling during unsafe version mismatches using an operator-appropriate mechanism. Do not prescribe an unverified pause/resume procedure or change the database schema as part of this cleanup.

Update the existing configuration documentation and prepare explicit breaking-change and migration guidance for the PR description, following the precedent of [#4892](https://github.com/armadaproject/armada/pull/4892). Do not introduce a separate breaking-changes document or publish release notes as part of this work.

## Verification

- Test user/admin key matching, literal-pattern migration, unknown categorisation and implicit reservation recognition without `toleratedTaints`.
- Test executor reports contain complete `NodeTaints` metadata and no legacy raw lease taints, including untainted nodes.
- Test scheduler conversion derives raw taints and reservation from metadata, and logs and skips malformed entries while preserving the node and valid entries.
- Test submit checking for cordoned, user-facing, admin, master and uncategorised taints; test actual placement continues to enforce taints and tolerations, including synthetic taints and copies.
- Test metrics use categorisation as intended and update fixtures and tests that relied solely on legacy lease reports or the removed completeness flag.
- Run focused executor, scheduler and executor API tests inside the devcontainer, regenerate protobufs with `mage proto`, and inspect generated changes for unintended drift. Report any verification that cannot be run.
