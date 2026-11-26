# Rule-Based Multi-Cluster Orchestrator

A traceable closed-loop orchestrator for Kubernetes and Karmada deployments spanning edge, fog, and cloud clusters. It collects Prometheus observations, derives cluster and workload state, evaluates declarative rules, applies stateful guardrails and cooldowns, and executes remediation through Kubernetes and Karmada.

The repository contains the rule-based orchestrator that instantiates the orchestration architecture with an expert system as its decision mechanism. Its contribution is architectural: explicit separation of observation, decision, arbitration, and action; declarative policy; a graduated remediation ladder; contextual safety guards; persistent state where safety requires it; and end-to-end traceability.

> **Safety default:** the included configuration starts with the control loop disabled and real actuation disabled. Enabling either is an explicit operator decision.

## Architecture

```text
Kubernetes clusters and workloads
        │
        ▼
exporters + black-box probes ──► Prometheus
        │
        ▼
metric collection and normalization
        │
        ▼
derived cluster/workload state
        │
        ▼
declarative rule evaluation
        │
        ▼
guard hysteresis + priorities + cooldowns
        │
        ▼
traceable decision
        │
        ▼
Kubernetes/Karmada action executor
        │
        └──► actions, alerts, cycle traces, persistent guard state
```

The controller ships with:

- **17 declarative rules** covering environment safety, workload health, capacity, placement, connectivity, unknown degradation, energy, and cost;
- **11 action types**, including six system-changing actuators;
- a remediation ladder spanning restart, vertical limits, horizontal scaling, movement, rollback, and isolation;
- contextual A01–A04 guardrails with ternary evaluation and bidirectional hysteresis;
- daily JSONL traces for decisions, evidence, alerts, and control-loop heartbeats;
- a read-only web interface for inspecting episodes, actions, evidence, and cycle history.

See [Architecture](docs/architecture.md), [Configuration](docs/configuration.md), and [Kubernetes deployment](docs/deployment.md) for the full design and operating model.

## Repository layout

```text
auto_controller.py       control loop, API, and trace viewer
controller_core.py       metric snapshot, rule evaluation, and arbitration
prometheus_data.py       Prometheus collection and normalization
derived_metrics.py       derived state used by the rules
guard_hysteresis.py      persistent state machine for A01–A04
actions_executor.py      Kubernetes/Karmada action implementations
rules.yaml               declarative rules and hysteresis conditions
metrics.yaml             PromQL metric catalogue
actions.yaml             action catalogue
config.yaml              safe local example configuration
config.k8s.yaml          safe container/Kubernetes example configuration
cost_config.yaml         optional cost model for H02
deploy/kubernetes/       generic Kubernetes deployment assets
```

## Requirements

- Python 3.12 or newer;
- Prometheus with the metrics referenced in `metrics.yaml`;
- `kubectl` plus one kubeconfig per managed cluster;
- a Karmada kubeconfig when `MOVE_WORKLOAD` or `ROLLBACK_PLACEMENT` is enabled;
- network reachability from the controller to Prometheus, Kubernetes API servers, and any directly probed pod IPs.

The supplied metric and workload names describe the reference edge–fog–cloud testbed. Adapt `metrics.yaml`, `config.yaml`, and workload identifiers to your environment before enabling the loop.

## Quick start

```bash
git clone https://github.com/JonRecarte/rule-based-multicluster-orchestrator.git
cd rule-based-multicluster-orchestrator
python3 -m venv .venv
.venv/bin/pip install -r requirements.txt
.venv/bin/python auto_controller.py
```

With the default configuration, this starts only the trace viewer at `http://localhost:8090`; it does not query Prometheus or execute actions.

To evaluate decisions in **shadow mode**:

1. set the Prometheus URL and Kubernetes commands in `config.yaml`;
2. set `auto.loop_enabled: true`;
3. keep `execution.actuation_enabled: false`;
4. run `auto_controller.py` and inspect the evidence and proposed actions.

Only after shadow-mode validation should `execution.actuation_enabled` be set to `true`.

`ORCHESTRATOR_PROMETHEUS_URL` can override the configured Prometheus endpoint without modifying the YAML:

```bash
ORCHESTRATOR_PROMETHEUS_URL=http://prometheus.example:9090 .venv/bin/python auto_controller.py
```

## Docker

```bash
docker build -t rule-based-multicluster-orchestrator:0.1.0 .
docker run --rm -p 8090:8090 \
  -v "$PWD/config.yaml:/app/config.yaml:ro" \
  -v "$PWD/logs:/app/logs" \
  rule-based-multicluster-orchestrator:0.1.0
```

Mount kubeconfigs and use `config.k8s.yaml` when the container must reach external cluster API servers. The generic Kubernetes deployment uses a Secret for kubeconfigs and a persistent volume for traces and guard state.

## Operating modes

| `auto.loop_enabled` | `execution.actuation_enabled` | Behaviour |
|---|---|---|
| `false` | either value | trace viewer only; no evaluation and no action |
| `true` | `false` | shadow mode; evaluates and records, but does not run actuators |
| `true` | `true` | rule-based closed loop with real Kubernetes/Karmada actions |

Run a single controller instance when actuation is enabled. The action history is part of the controller state used for cooldowns and remediation context.

## Guardrails and persistent state

A01–A04 use a per-`(rule_id, cluster_id)` state machine:

```text
NORMAL → PENDING_ACTIVATION → ACTIVE → RECOVERING → NORMAL
```

The guard starts blocking at the first bad sample, requires sustained evidence before becoming active, and remains effective during recovery. Missing data never releases a guard. State is written atomically to `logs/state/guard_hysteresis.json`; unreadable or unwritable state causes the cycle to fail closed before action execution.

A01 and A02 block all actuation in their scope. A03 and A04 allow only actions that remove load from the affected cluster: an outbound move to a healthy destination or workload isolation. See [Architecture](docs/architecture.md#guardrails) for the exact semantics.

## Configuration parameters reported in the paper

The timing and safety values reported in Section 6.3 of the associated article are configuration parameters rather than constants embedded in the decision engine:

| Behaviour | Configuration | Reference value |
|---|---|---:|
| Remediation cooldown | `stability.remediation_cooldown_seconds` in `config.yaml` | 90 s |
| Cluster reachability timeout | `execution.reachability_timeout_seconds` in `config.yaml` | 3 s |
| Guard activation hysteresis | `hysteresis.enter.consecutive_samples` in A01–A04, `rules.yaml` | 3 samples |
| Guard release hysteresis | `hysteresis.exit.consecutive_samples` in A01–A04, `rules.yaml` | 6 samples |
| Maximum gap in a consecutive guard sequence | `hysteresis.max_sample_gap_seconds` in A01–A04, `rules.yaml` | 30 s |

The Kubernetes example carries the same remediation and reachability values in `config.k8s.yaml`. The guard rules additionally require minimum activation and release durations of 20 s and 50 s, respectively.

## Trace data

Runtime data is intentionally excluded from Git:

```text
logs/actions/YYYY-MM-DD.jsonl
logs/alerts/YYYY-MM-DD.jsonl
logs/cycles/YYYY-MM-DD.jsonl
logs/state/guard_hysteresis.json
```

These files can include infrastructure identifiers, workload names, metric evidence, and command results. Treat them as operational data and review them before sharing.

## Research scope

This repository provides the controller implementation and functional architecture. It does not claim that rule-based orchestration universally improves native Kubernetes. Comparative B0/B1 evaluation, scenario-specific effects, recovery, cumulative QoS loss, energy, and statistical analysis belong to a separate evaluation artifact.

## Associated publication

**“A Closed-Loop Architecture for Multi-Cluster Orchestration in the Cloud–Edge Continuum”**

Jon Recarte Zabalza, Ander Gracia Moisés, and José Javier Astrain Escola.

Submitted to *Journal of Network and Computer Applications*.

## Citation

Citation metadata is available in [`CITATION.cff`](CITATION.cff). A publication citation will replace the repository-only citation when the associated paper is available.

## License

Licensed under the [Apache License 2.0](LICENSE).
