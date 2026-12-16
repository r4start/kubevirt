# Gradual virt-handler releases — pre-alpha review

**Scope:** [KubeVirt #16681](https://github.com/kubevirt/kubevirt/issues/16681), branch `gradual-ds-releases-issue-16681`, commit `ef9540a660` compared with merge base `e6ac8eca95`. All source references refer to that revision, not a released version. The [Worker Pools proposal](https://github.com/kubevirt/enhancements/pull/202) also covers launcher image selection, which is outside this review.

**Recommendation: hold alpha.** The branch implements placement and image selection, not yet isolated releases. A canary-only image change alters unrelated pod templates. Pool membership changes can withdraw handlers from many nodes at once, including all pooled nodes on rollback. The primary risk is loss of KubeVirt scheduling and management capacity; the review did not establish that running guests reboot or that Kubernetes itself goes down.

## Implemented

- `HandlerPools` gate registered as Alpha; `spec.handlerPools` with shared partition keys, named pools, exact-match node labels and an optional handler image override. Generated CRD, OpenAPI and client changes. See `staging/src/kubevirt.io/api/core/v1/componentconfig.go:50`.
- A dedicated `virt-handler-<name>` DaemonSet per pool plus a default fallback. Generated exclusions, required hostname anti-affinity, and merging of workload placement; update validation checks selector shape, duplicates and workload selector conflicts. See `pkg/virt-operator/resource/generate/components/daemonsets.go:412` and `pkg/virt-operator/util/selectors.go:85`.
- Reconciliation on upgrade and rollback, per-DaemonSet canary logic, foreground removal of obsolete pools and support for an empty default DaemonSet. Node-controller eligibility considers affinity, selectors, taints and automatic tolerations.
- A per-pool recording rule, per-DaemonSet rollout alert and tests for placement, image updates, relabels, add/remove, pod overlap, VMI console and guest boot ID.

The issue allows an external release driver. A built-in CD engine is not required, but the driver must be able to change one pool, verify that it was actually exercised, and stop without affecting others. The current code does not provide those guarantees. Pool order is not promotion order.

## Release blockers

### 1. A pool edit triggers unrelated rollouts — reproduced with fake clients

`pkg/virt-operator/util/config.go:338` serializes the entire pool spec into `AdditionalProperties` even when the gate is off. It contributes to the global install-strategy ID (`:500`, `:815`). `pkg/virt-operator/resource/apply/reconcile.go:104` and `apps.go:107,368` stamp that ID onto every reconciled Deployment and DaemonSet pod template. Kubernetes treats even an annotation-only template change as a new revision. `util/readycheck.go:120-153` also expects the global ID.

A temporary Go overlay exercised `syncDaemonSet` and `syncDeployment` with a fake Kubernetes client, changing only the canary image:

| Resource | Pod template changed | Pod spec changed |
|---|---|---|
| virt-handler-canary | yes | yes |
| virt-handler-regular | yes | no |
| virt-handler | yes | no |
| virt-controller | yes | no |
| virt-api | yes | no |

This verifies patches, not actual restarts. A separate configuration probe found that editing the dormant field also changed the ID with the feature gate off. Removing pools from the cache key alone would reuse a stale strategy. Separate strategy identity from per-resource rollout identity, make readiness compare against the intended local revision, and make inactive fields inert. Check non-target pod UIDs and revisions through rollout and rollback, not only image strings (`tests/virt_handler_pools_test.go:844`).

### 2. Pool handoffs are not bounded — code path, not a measured outage

- **Removal, rename, gate disable:** `pkg/virt-operator/resource/apply/reconcile.go:676,954-1003` and `update.go:20` delete every obsolete pool DaemonSet in the same pass, then wait until all disappear before syncing the replacement. If the default covers zero nodes there can be a cluster-wide handler gap. A single stuck deletion can prolong it for nodes already vacated.
- **Addition, selector change, bulk relabel:** `resource/generate/install/strategy.go:595-611` emits the pools before the default. Creating a DaemonSet returns success immediately (`resource/apply/apps.go:379-391`); neither creation nor selector-based removal is protected by the ordinary rolling-update budget. Kubernetes [manages ineligible pods separately from rolling updates](https://github.com/kubernetes/kubernetes/blob/v1.36.4/pkg/controller/daemon/daemon_controller.go#L955-L980). Anti-affinity prevents co-location, not loss of coverage. A new bad image can leave the entire selected group without a working handler.
- **Why this matters:** shutdown and startup mark `kubevirt.io/schedulable=false` (`pkg/virt-handler/heartbeat/heartbeat.go:81-118`, `cmd/virt-handler/virt-handler.go:246`). Launcher placement requires `true` (`pkg/virt-controller/services/nodeselectorrenderer.go:39`). The automatic API replica calculation also counts those labels (`resource/apply/apps.go:541-563`); measure transient downscaling during bulk handoffs.

Use a persisted, restart-safe handoff with a cluster-wide unavailable-node budget. Only release the next batch after actual replacement readiness and scheduling recovery. On failure stop and restore the old assignment. If infeasible for alpha, restrict membership edits, relabels and gate removal to a documented, enforced safe procedure rather than promising live conversion.

### 3. A canary can pass without running; multi-pool changes start together

`pkg/virt-operator/util/readycheck.go:52-60,184-213` accepts *any* empty handler DaemonSet if another target-annotated one has ready pods. A local cache probe returned true for a named pool with zero desired pods beside a healthy default. `resource/apply/apps.go:273-289` can also report success immediately after patching a previously empty DaemonSet. `resource/apply/update.go:25-36` and `reconcile.go:681-691` iterate past unfinished rollouts. One unavailable per DaemonSet can mean every node in many singleton pools. A creation result is not an observed ready generation. Final KubeVirt readiness has separate checks; those do not prevent starting the next rollout.

Distinguish an allowed empty fallback from an untested named canary. Expose per-pool observed revision, desired/updated/available counts and `Empty`, `Progressing`, `Ready` or `Failed` states. Do not promote based on another pool. Define whether a multi-pool edit is disallowed, serialized or explicitly budgeted. Test a misspelled selector, stale status, image pull failure, crash loop and operator restart.

### 4. Missing handlers can block VMI recovery after launcher termination

`pkg/virt-controller/watch/node/node.go:253-259,359-375,427-445`: on a stale heartbeat, if no handler pod is present and zero or multiple DaemonSets match, the orphan-event check returns an error before launcher reconciliation. A persistent taint or eligibility gap can leave a terminated launcher reported as a Running VMI. **The current unit test explicitly expects this** (`node_test.go:430-487`). During disable, the legacy check can also see multiple DaemonSets until cleanup finishes. `desired != scheduled && desired != ready` incorrectly classifies fully scheduled but unready handlers as healthy.

Separate handler diagnostics and retries from the existing launcher-liveness decision. Preserve running guests; reconcile conclusively dead launchers even with ambiguous placement. Test no-match, overlap, taint and removal transitions with both live and dead launchers.

### 5. Migration compatibility still assumes one target handler image

`pkg/virt-controller/watch/migration/migration.go:972-981,1053-1073` reads only `GetHandlerImage()`, while `pkg/virt-operator/resource/generate/components/daemonsets.go:83-97` and `pkg/virt-handler/heartbeat/heartbeat.go:196-204` use the pool-specific image. For ordinary migration, a default-image source requires a default-hash target, potentially blocking a drain when only custom nodes remain. A custom-image source bypasses that particular restriction, including new-canary to old-default migration. Other migration constraints still apply.

Specify a conservative compatibility policy, implement it consistently, and test drains and migrations both ways between default and custom pools, during rollback and within a pool. If unsupported, expose a clear reason before maintenance.

## Additional work before enabling alpha

- **Admission and install.** Semantic checks are update-only (`pkg/virt-operator/webhooks/kubevirt-create-admitter.go:49-64`, `kubevirt-update-admitter.go:717-848`); initial reconciliation only checks workload conflicts. Share validation before strategy generation and use schema/CEL where possible. Reconcile the 8-key webhook limit with 16 in the error and CRD (`manifests/generated/kv-resource.yaml:1435`). Disallow handler-maintained partition keys such as `kubevirt.io/schedulable` and `kubevirt.io/virt-handler-image-hash`; startup, shutdown and image changes can otherwise change membership. Correct the API comment promising launcher selection.
- **Existing customizations.** `pkg/virt-operator/resource/apply/patches.go:54,244-262` matches handler flags by the exact default DaemonSet name. Named pools silently miss common flags. Define flag inheritance and explicit patch targeting. Scope orphan cleanup to owned pools in the installation namespace, not just a name prefix in a cluster-wide operator-filtered cache (`pkg/controller/virtinformers.go:1349`).
- **Scale.** Bound pool count, rendered affinity size and config bytes. The job sends the configuration as a single environment variable (`pkg/virt-operator/strategy_job.go:25,86`), with the pool list encoded twice. The synthetic 1,000-*pool* probe produced 146,613 bytes including key and terminator, over the usual 128 KiB Linux single-string limit on 4 KiB pages. This is not the same as a 1,000-*node* cluster with a few pools. Test both realistic fleet groupings and the supported upper bound. Check retention of same-version strategy ConfigMaps (`pkg/virt-operator/strategy.go:54`).
- **Observability.** `pkg/monitoring/rules/recordingrules/virt.go:109` depends on an exported kube-state-metrics pool label and omits the unlabeled default. A zero/zero DaemonSet does not trip the rollout mismatch alert. Verify label availability and alert on lost node coverage and stalled pool progress.

## Suggested alpha acceptance tests

1. With two hardware platforms, two canaries, regular pools and fallback, roll only one canary forward and back. No non-target pod UID or revision changes, including control plane. A failed or empty canary never authorizes the next platform. Repeat with the gate off and dormant config edits.
2. Watch the **expected node set** continuously during initial split, node movement, pool removal, rename and full rollback. Assert at most one live handler per node **and** a bound on simultaneously unavailable nodes and time without a ready handler. `tests/virt_handler_pools_test.go:1436-1453` currently accepts an empty pod map. Keep VMIs running, verify guest boot IDs and console, and start new VMIs during the transition.
3. Repeat with failed pulls, stalled termination, an operator restart mid-handoff and node taints. Check recovery of dead launchers, live guests, drain behavior, API capacity and pool status.
4. At 1,000+ nodes, measure rollout/rollback time, peak unavailable nodes, reconciliation load and strategy object sizes. Exercise the maximum supported pool count separately.

## Verification and limitations

The following unit suites passed in the Linux/arm64 KubeVirt builder with Go 1.27.5. The `recordingrules` package had no test files.

```sh
go test -count=1 ./pkg/virt-operator \
  ./pkg/virt-operator/util ./pkg/virt-operator/resource/apply \
  ./pkg/virt-operator/resource/generate/components \
  ./pkg/virt-operator/resource/generate/install \
  ./pkg/virt-operator/resource/placement ./pkg/virt-operator/webhooks \
  ./pkg/virt-controller/watch/node ./pkg/monitoring/rules/...
```

Separate local probes checked patch output, configuration identity and size, and empty-pool readiness. They did not measure pod restarts or service availability. No live-cluster end-to-end, upgrade, migration or scale tests were run as part of this review.
