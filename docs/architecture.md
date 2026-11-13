# Architecture

## Design objective

The orchestrator is an auditable control system for an edge–fog–cloud deployment managed through Kubernetes and Karmada. It keeps observation, state derivation, decision, arbitration, and action separate so that each outcome can be traced to metric evidence and policy.

The implementation is a static expert system. It does not learn thresholds or policies from previous executions.

## Control loop

Each enabled cycle performs these stages:

1. verify Prometheus reachability;
2. collect the catalogue in `metrics.yaml`, expanding cluster and workload templates;
3. normalize samples and compute derived state;
4. evaluate the enabled conditions in `rules.yaml`;
5. update A01–A04 hysteresis state;
6. combine guardrails, locks, cooldowns, placement context, and proposed actions;
7. execute or shadow the resulting decisions;
8. append action, alert, and cycle records with their evidence.

The executor is the only layer that runs Kubernetes or Karmada commands. With `execution.actuation_enabled: false`, the preceding stages remain observable while system-changing commands are suppressed.

## Config-as-data

| File | Purpose |
|---|---|
| `config.yaml` | clusters, workloads, commands, timing, operating mode, and trace paths |
| `metrics.yaml` | global, per-cluster, per-workload, and derived metric definitions |
| `rules.yaml` | conditions, actions, scope, priority, and A01–A04 hysteresis |
| `actions.yaml` | action catalogue and whether each action changes the system |
| `cost_config.yaml` | optional tariff model consumed by H02 |

Conditions support recursive `all`, `any`, and `not` blocks. Metric references are expanded against the workload or cluster to which a generic rule applies.

## Rule families

| Family | Rules | Responsibility |
|---|---|---|
| Environment | A01–A04 | infrastructure health, observability, resource pressure, and harmful active paging |
| Workload health | B01–B04 | restart on service/resource/energy degradation and isolate an unrecoverable workload |
| Capacity | C01–C02 | increase pod limits and replica count |
| Placement | D01–D03 | move to the next tier, prevent oscillation, and roll back an unsuccessful move |
| Connectivity | E01 | distinguish path/service-discovery faults from application faults and suppress futile restarts |
| Unknown degradation | G01 | report degradation that is not explained by a known rule |
| Optimization | H01–H02 | energy-aware and cost-aware movement |

The reference rules encode a graduated remediation ladder:

```text
restart → vertical limits → horizontal scale → move → rollback → isolate
```

Which transition becomes eligible depends on observed state, recent action history, configured capacity, placement, and cooldowns. The ladder is policy, not a claim that every action cures every fault.

## Actions

System-changing actions are:

- `RESTART_WORKLOAD`;
- `SET_POD_LIMITS`;
- `SCALE_REPLICAS`;
- `MOVE_WORKLOAD`;
- `ROLLBACK_PLACEMENT`;
- `ISOLATE_WORKLOAD`.

The remaining action types record alerts or constrain arbitration: `ALERT_ONLY`, `BLOCK_ACTUATION`, `BLOCK_NON_RELIEF_ACTIONS`, `BLOCK_RESTART`, and `LOCK_POLICY_TEMPORARILY`.

Kubernetes actions use the cluster command configured for the workload's current placement. Movement and rollback patch the Karmada `PropagationPolicy` named in the workload definition.

## Guardrails

A01–A04 are evaluated with ternary input (`TRUE`, `FALSE`, or `UNKNOWN`) and persistent state per `(rule_id, cluster_id)`:

```text
NORMAL → PENDING_ACTIVATION → ACTIVE → RECOVERING → NORMAL
```

Reference timing:

- activation requires three consecutive bad samples and at least 20 seconds;
- release requires six consecutive healthy samples and at least 50 seconds;
- the guard is already effective in `PENDING_ACTIVATION` and remains effective in `RECOVERING`;
- `UNKNOWN` does not confirm activation and never releases an effective guard;
- a gap over 30 seconds breaks a consecutive-sample streak without opening a closed guard.

A01 and A02 emit total `BLOCK_ACTUATION` for their scope. A03 and A04 emit `BLOCK_NON_RELIEF_ACTIONS`: only an outbound move to a healthy destination or isolation may proceed for the pressured cluster. A total block always has priority.

Guard state is stored atomically in `logs/state/guard_hysteresis.json`. A corrupt, unreadable, or unwritable state file aborts the cycle before the executor. This fail-closed design prevents a process restart from silently releasing a safety guard.

## State and traceability

Most remediation context is reconstructed from the action history rather than volatile process memory. This includes recent restarts, movement history, rollback eligibility, and cooldowns. Guard hysteresis is deliberately persistent because its safety property must survive process restart.

The controller records:

- action results and command evidence;
- alerts and matched metric evidence;
- one heartbeat per control cycle;
- effective and blocked decisions;
- guard state, transitions, and episode timestamps.

The web application is read-only and presents those records as episodes and per-cycle detail.

## Scope and limitations

- The supplied metric names and thresholds describe the reference testbed and require adaptation elsewhere.
- Direct pod-IP probing depends on network reachability from the controller.
- Kubeconfigs grant powerful cross-cluster access and must be protected as secrets.
- The controller is rule based; it does not estimate counterfactual outcomes or optimize a learned policy.
- Functional reachability of an action does not prove that the action is the best remedy for a particular fault.
