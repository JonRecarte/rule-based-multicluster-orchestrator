# Configuration

## Start from a safe mode

The committed `config.yaml` and `config.k8s.yaml` use both safety switches:

```yaml
auto:
  loop_enabled: false
execution:
  actuation_enabled: false
```

Enable the loop first while retaining `actuation_enabled: false`. This shadow mode exposes rule matches, guards, and proposed actions without running mutating commands.

## Prometheus

Set `prometheus.url` or export `P0_PROMETHEUS_URL`. The metric catalogue assumes the exporters and black-box probes named in `metrics.yaml`. Before enabling the loop, evaluate every query against the target Prometheus and verify labels, units, and missing-data behaviour.

`parallel_queries` controls collection concurrency. `precheck_timeout_seconds` performs a lightweight query before the full catalogue; when Prometheus is unavailable, A02 can represent the loss of observability without stalling the cycle on every query.

## Cluster commands

Each `kubernetes.cluster_commands` value is a command prefix. The executor appends Kubernetes operations to it. Use explicit kubeconfig paths rather than shell aliases in services and containers:

```yaml
kubernetes:
  cluster_commands:
    edge: kubectl --kubeconfig /kube/edge.yaml
    fog: kubectl --kubeconfig /kube/fog.yaml
    cloud: kubectl --kubeconfig /kube/cloud.yaml
  karmada_command: kubectl --kubeconfig /kube/karmada.yaml
```

Validate the least privilege required by the enabled actions. The reference implementation expects read access to workload state and write access for the selected actuators.

## Clusters and placement tiers

Enabled clusters expand cluster metric templates and form the placement universe. `placement.tiers` defines the ordered next-tier relationship used by D01. Candidate capacity gates prevent a placement rule from selecting a destination that subsequently fails its own safety check.

## Workloads

A workload entry connects rule context with concrete Kubernetes and Karmada objects:

- Deployment, namespace, and container name;
- black-box probe and direct-probe metric names;
- health endpoint;
- maximum replicas;
- vertical CPU and memory targets;
- Karmada `PropagationPolicy`.

Keep workload identifiers stable because they are written into the action history and used to reconstruct remediation state.

## Timing

`stability` controls recent-action windows, movement cooldown, rollback observation, restart observation, and pacing between remediation actions. These are policy parameters. Changing them changes controller behaviour and should create a new evaluated version rather than reinterpret earlier traces.

`execution.reachability_timeout_seconds` controls the synchronous Kubernetes API liveness probe performed immediately before an otherwise eligible action. The reference value is 3 seconds; if the field is absent or invalid, the executor defaults to 3 seconds.

A01–A04 activation/release thresholds live with each rule in `rules.yaml`, not in `config.yaml`.

## Optional cost model

`cost_config.yaml` is optional. When absent or disabled, H02 receives no usable cost context and cannot trigger. The included values are illustrative units, not measured cloud prices.

## Runtime traces

The `files` paths are resolved relative to the repository/application directory. Keep the action history and guard state on persistent storage when running in Kubernetes. Deleting them changes controller state and can remove active cooldown or guard context.
