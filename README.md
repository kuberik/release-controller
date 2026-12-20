# release-controller

Discovers the releases of an OCI image and keeps each image's catalogue in
`ReleaseSlice` objects of up to 100 releases, so a Rollout's status no longer grows
with your commit rate. rollout-controller reads the catalogue when started with
`--release-slices`; the dashboard and environment-controller read it too.
Design: `internal/design/release-controller.md` (§9 migration, §10 RBAC, §11 delivery).

## CRDs (`kuberik.com/v1alpha1`)

| Kind | Short | Who writes it | Purpose |
|---|---|---|---|
| `OCIReleaseSource` | `ocirelsrc` | users (one per image, in the Rollout's namespace) | Tags of an OCI repository: an `imagePolicyRef`, or `image` + `secretRef` + `filterTags` + `policy`; `provider: aws\|azure\|gcp` with optional `serviceAccountName` logs in through cloud workload identity, as on a Flux ImageRepository; `interval` (default 1m, min 10s) and `retention` (`days`, default 7; `minCount`, default 30). |
| `HTTPReleaseSource` | `httprelsrc` | users | Releases from one JSON document: `url`, `secretRef`/`certSecretRef`, `timeout`, a CEL `releases` expression over `body`, and a `policy`; `interval` (default 1h, min 5m). See "HTTPReleaseSource" below. |
| `ReleaseSource` | `relsrc` | users | **Deprecated**, replaced by `OCIReleaseSource` (its `spec.oci` fields moved to `spec`). Still reconciled for one release, with a `Deprecated` condition; it has no `http` member. |
| `ReleaseSlice` | | release-controller only | A sealed or open chunk of the catalogue. Never user-writable. |

A policy is required: `spec.policy` with `image` (a Flux ImagePolicy always
carries one, so `imagePolicyRef` needs nothing extra). Every source kind publishes the
same `status` (`Ready`, `newest`, `count`, `backfillComplete`, `artifact`) and its
ReleaseSlices, labelled `kuberik.com/release-source` (the name) and
`kuberik.com/release-source-kind` (the kind). Slices are named `<name>-o00000`
(OCIReleaseSource) and `<name>-h00000` (HTTPReleaseSource); the deprecated
ReleaseSource keeps `<name>-00000` and no kind label.

### HTTPReleaseSource

```yaml
apiVersion: kuberik.com/v1alpha1
kind: HTTPReleaseSource
metadata: {name: eks, namespace: platform}
spec:
  url: https://endoflife.date/api/v1/products/amazon-eks
  interval: 6h
  releases: |
    body.result.releases
      .filter(r, r.name.matches('^1\\.[0-9]+$'))
      .map(r, {"tag": r.name, "version": r.name + ".0", "created": r.releaseDate})
  policy: {semver: {range: ">=1.30.0"}}
```

The expression returns a list of objects with the keys `tag` (required), `version`,
`created` (RFC 3339 or `YYYY-MM-DD`), `url`, `revision`, `requires`, `rollbackBarrier`
(stored as the rollback-barrier metadata key) and `metadata`. Unknown keys, wrong
types, duplicate tags and values over the ReleaseSlice bounds fail the whole sync. The
feed is fetched with `If-None-Match`; without an ETag, an unchanged body (SHA-256 in
`status.cursor`) skips evaluation. A failure that comes from the feed (it is down, too
large, no longer fits the expression) keeps the last catalogue (`Ready=True`, reason
`Stale`, the real reason in the message) for 3 x interval; an expression that does not
compile is `Ready=False`, `ConfigInvalid`.

Addresses are checked when the connection is made, on every redirect (with `HTTPS_PROXY`, `HTTP_PROXY` or `NO_PROXY` set, the proxy is used and the target host is resolved and checked before each request and redirect instead). **Through a proxy the address rules are best-effort**: the proxy does its own DNS, so a host whose DNS answer changes between our lookup and the proxy's is not covered, and the proxy must enforce its own egress policy: loopback,
link-local, cloud metadata, RFC 1918, CGNAT, ULA, NAT64, multicast and broadcast are
refused. `--http-allowed-cidrs` opens internal ranges, never loopback, link-local or
the metadata addresses. `Authorization` is dropped on a redirect to another host and a
redirect from https to http is refused.

## How releases are admitted and ordered

Every release has a `sequence`; readers sort by it (not by `created`). Sequence order
is policy order, numbers are never reused or renumbered, so sealed slices stay sealed.

- **Incremental**: a listed tag above the catalogue's maximum under the policy is
  admitted, oldest first within `--max-resolves-per-sync`, numbered max+1, max+2, ...
  Tags below the maximum are never resolved again (a restart costs one tag listing).
- **Backfill** (empty catalogue, or `status.backfillComplete=false`): walks the listed
  tags below the catalogue's minimum, newest first, writing each batch. A tag is
  admitted iff its `created` is not later than that of every admitted tag above it
  (it was the newest when pushed; backports and retags fail this). Releases with no
  created annotation are admitted by position (`created` = first seen, flagged
  `createdObserved`); they neither get rejected by the rule nor tighten it. The walk
  stops once `retention.minCount` releases are admitted and the last one is older than
  `retention.days`, or when the tags run out, then `backfillComplete=true`. A restart
  resumes from the catalogue's minimum.
- **Rejections**: a bounds violation is stored once with `metadataUnresolved: true` and
  `metadata["kuberik.com/rejected"]=<reason>`, one `MetadataRejected` Event, never
  retried. Transient failures retry per tag with backoff (10 s up to 1 h).
- **Retention** drops whole sealed slices, oldest by minimum sequence, while every
  release in them is expired and `minCount` stays met. The open slice and the slice
  holding the newest release are never dropped; a backfill leaves the lowest sequences
  in the open slice, so retention starts once it seals and a newer slice opens.
- **Rebuild**: slices are not user-editable. To rebuild a catalogue delete **all** of
  its slices; the controller backfills from scratch. Changing the image (or the image
  of the referenced ImageRepository) rebuilds too, after the new config lists
  successfully.

There is no automatic materialisation: you create one `OCIReleaseSource` per image and
set `spec.releaseSourceRef` on each Rollout yourself.

## Flags

| Flag | Default | |
|---|---|---|
| `--max-releases-per-slice` | 100 | 1-1000 |
| `--max-slice-bytes` | 262144 | byte valve beside the count cap |
| `--max-resolves-per-sync` | 50 | |
| `--concurrent` | 4 | concurrent reconciles of each source kind (each kind has its own workers) |
| `--http-max-response-bytes` | 4194304 | HTTPReleaseSource: largest response body read, after decompression |
| `--http-cel-cost-limit` | 1000000 | HTTPReleaseSource: CEL cost limit of one evaluation (a 1 s deadline also applies) |
| `--http-max-concurrent-fetches` | 2 | HTTPReleaseSource: fetches in flight at once |
| `--http-allowed-cidrs` | | HTTPReleaseSource: comma-separated internal ranges feeds may live in |
| `--leader-elect` | true | |
| `--health-probe-bind-address` | `:8081` | |
| `--metrics-bind-address`, `--metrics-secure` | `0`, true | |

## Install

```sh
bin/kustomize build config/default | kubectl apply -f -     # CRDs, RBAC, Deployment (namespace kuberik-system, next to the rollout-controller)
```

Optional, where the rest of kuberik is installed: bind the `release-controller-reader`
ClusterRole to the rollout-controller, rollout-dashboard and environment-controller
service accounts (all in `kuberik-system`):

```sh
bin/kustomize build config/readers | kubectl apply -f -
```

RBAC: the controller has full access to `releasesources`, `ocireleasesources`,
`httpreleasesources` (and their `/status`) and `releaseslices`, read on secrets, ImagePolicies and ImageRepositories, events and
leases. `release-controller-reader` (get/list/watch on both kinds) is aggregated into
`view`; `release-controller-source-editor` (OCIReleaseSource and the deprecated ReleaseSource) is aggregated into `edit`.

`HTTPReleaseSource` is deliberately **not** in `edit`: it makes the controller fetch a URL of the author's choosing. Viewing is aggregated into `view`; writing is the ClusterRole `release-controller-http-source-editor`, which an admin binds where it is wanted:

```sh
kubectl -n platform create rolebinding eks-feeds \
  --clusterrole=release-controller-http-source-editor --user=alice
```

The controller also needs `get`, `list` and `watch` on `rollouts.kuberik.com` (to keep the tags Rollouts run, `status.history[0]` and `[1]`, in the catalogue). Without it, or without the Rollout CRD, sources keep syncing without that protection and a `RolloutsUnreadable` Warning Event says so once; the Rollout watch starts as soon as Rollouts can be listed.

## Upgrading

- **Metrics label.** The `kind` label of `release_controller_releases`, `release_controller_slices`, `release_controller_resolve_errors_total` and `release_controller_sync_duration_seconds` used to be `oci`; it is now the Kubernetes kind (`ReleaseSource`, `OCIReleaseSource`, `HTTPReleaseSource`). Update dashboards and alerts that select `kind="oci"`.
- **Names.** `OCIReleaseSource` and `HTTPReleaseSource` names are limited to 63 characters (the name is the value of the `kuberik.com/release-source` label); the deprecated `ReleaseSource` keeps its limit.

## Manual upgrade step

**Manual upgrade step** (before turning `--release-slices` on):
1. Install release-controller.
2. For each image a Rollout uses, create a `ReleaseSource` in the Rollout's namespace, either pointing at the existing ImagePolicy or naming the image directly, with the retention the Rollout had:
   ```yaml
   apiVersion: kuberik.com/v1alpha1
   kind: ReleaseSource
   metadata: {name: hello-world-app, namespace: hello-world-dev}
   spec:
     oci:
       imagePolicyRef: {name: hello-world-app}   # or: image + secretRef + filterTags + policy
     retention: {days: 7, minCount: 30}          # from availableReleasesRetentionDays / MinCount
   ```
3. Wait for `kubectl get relsrc` to show `Ready=True`, then set `spec.releaseSourceRef: {name: hello-world-app}` on the Rollout (in Git, where Flux owns it).
4. Turn on `--release-slices`. Any Rollout missed in step 3 shows `ReleaseSourceReady=False` with the object to create, and does nothing until it is fixed.

Ready-made ReleaseSources and Rollout patches for the kuberik-testing examples are in
`config/samples/kuberik-testing/{spoke,hub}/` (`releasesources.yaml` is what
`kustomize build` renders; `rollout-patches.yaml` holds the per-Rollout
`releaseSourceRef` snippets, which belong in Git where Flux owns the Rollouts).
Regenerate from a parity baseline with
`hack/gen-examples/gen.py <baseline.json> <out-dir>`.

## Dev deploy (kind)

`ko apply` uses the current kubectl context, so never use it. Build with `ko resolve`
and apply with an explicit `--context`; `hack/deploy-kind.sh` does exactly this:

```sh
hack/deploy-kind.sh rollout-dev kind-rollout-dev --readers   # cluster name, kubectl context
hack/deploy-kind.sh rollout-dev kind-rollout-dev --build-only # resolve + load into kind, no apply
```

Equivalent by hand:

```sh
bin/kustomize build config/dev \
  | KIND_CLUSTER_NAME=rollout-dev KO_DOCKER_REPO=kind.local ko resolve -f - \
  | kubectl --context kind-rollout-dev apply -f -
```

`config/dev` deploys into the existing `kuberik-system` namespace (the Namespace object
is dropped) with the image `ko://github.com/kuberik/release-controller/cmd`. The script
is idempotent.

## Development

`command make test` (envtest), `command make manifests generate`, `command make build`.

## License

Apache License 2.0. See [LICENSE](LICENSE).
