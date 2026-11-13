import copy
import operator
import os
import time
import uuid
from pathlib import Path
from typing import Any, Callable, Iterable

import yaml

from prometheus_data import (
    apply_env_overrides,
    collect_metrics,
    print_metrics_table,
    now_iso,
)

from actions_executor import (
    execute_decisions,
    print_action_results,
)


from derived_metrics import calculate_all_derived

import guard_hysteresis


BASE_DIR = Path(__file__).resolve().parent

RULES_FILE = BASE_DIR / "rules.yaml"
CONFIG_FILE = BASE_DIR / "config.yaml"
METRICS_FILE = BASE_DIR / "metrics.yaml"
ACTIONS_FILE = BASE_DIR / "actions.yaml"
# Tabla de precios de H02. Fichero APARTE de config.yaml a proposito: el arnes reescribe
# `config.k8s.yaml` dos veces por run (`set_loop_enabled` -> `deploy.sh`), y el vehiculo de H02
# escribe esta tabla — con un solo fichero seria una carrera silenciosa. Se fusiona bajo la
# clave `cost`, igual que `placement`, para que `derived_metrics` no haga E/S.
COST_FILE = BASE_DIR / "cost_config.yaml"


OPS = {
    "==": operator.eq,
    "!=": operator.ne,
    ">": operator.gt,
    ">=": operator.ge,
    "<": operator.lt,
    "<=": operator.le,
}


# ============================================================
# YAML utilities
# ============================================================

def load_yaml(path: Path) -> dict:
    if not path.exists():
        raise FileNotFoundError(f"Missing required file: {path}")

    with open(path, "r", encoding="utf-8") as f:
        data = yaml.safe_load(f)

    if data is None:
        raise ValueError(f"YAML file is empty: {path}")

    return data


def deep_merge(base: dict, override: dict) -> dict:
    """
    Merge recursivo de diccionarios sin mutar los originales.
    Usado para aplicar overrides de config (auto.yaml sobre config.yaml).
    """

    merged = copy.deepcopy(base)

    for key, value in (override or {}).items():
        if isinstance(value, dict) and isinstance(merged.get(key), dict):
            merged[key] = deep_merge(merged[key], value)
        else:
            merged[key] = copy.deepcopy(value)

    return merged


def get_enabled_workloads(config: dict) -> dict:
    workloads = config.get("workloads", {})

    return {
        workload_id: workload_def
        for workload_id, workload_def in workloads.items()
        if workload_def.get("enabled", True)
    }


def get_enabled_clusters(config: dict) -> dict:
    clusters = config.get("clusters", {})

    return {
        cluster_id: cluster_def
        for cluster_id, cluster_def in clusters.items()
        if cluster_def.get("enabled", True)
    }


# ============================================================
# Metric row utilities
# ============================================================

def rows_to_metric_values(rows: list[dict]) -> dict:
    """
    Convierte filas de métricas a diccionario metric_name -> value.

    Incluye:
    - OK: métrica real Prometheus
    - OK_OVERRIDDEN: métrica Prometheus sobrescrita para prueba local
    - OK_DERIVED: métrica calculada por el controlador
    """

    values = {}

    for row in rows:
        if row["status"] in ["OK", "OK_OVERRIDDEN", "OK_DERIVED"]:
            values[row["metric"]] = row["value"]

    return values


# ============================================================
# Metric snapshots (BEFORE / AFTER)
# ============================================================

def capture_metric_snapshot(
    config: dict,
    metrics_catalog: dict,
    metric_filter: Callable[[str], bool] | Iterable[str] | None = None,
) -> dict:
    """
    Captura un snapshot completo de métricas: Prometheus REAL -> métricas
    derivadas. Controller autónomo: SIN overrides (datos reales, sin simulación).

    metric_filter permite snapshots parciales (polling de recuperación).
    """

    rows = collect_metrics(config, metrics_catalog, metric_filter=metric_filter)

    # prometheus_up es una métrica interna del controller: 1 si al menos
    # una query PromQL ha respondido correctamente en este snapshot.
    prometheus_ok = any(
        row["status"] == "OK" and row.get("collection") in ["promql_scalar", "promql_label"]
        for row in rows
    )

    for row in rows:
        if row["metric"] == "prometheus_up":
            row["value"] = 1 if prometheus_ok else 0
            row["status"] = "OK_DERIVED"
            row["error"] = None

    prometheus_values = rows_to_metric_values(rows)

    # Métricas derivadas (derived_metrics.py): request loss, observabilidad,
    # contexto de placement/energía, estabilidad, capacidad y direct_reachability.
    derived_rows = calculate_all_derived(rows, prometheus_values, config)

    all_rows = rows + derived_rows

    return {
        "timestamp": now_iso(),
        "rows": all_rows,
        "values": rows_to_metric_values(all_rows),
    }


def print_active_overrides(rows: list[dict]) -> None:
    overridden_rows = [row for row in rows if row.get("status") == "OK_OVERRIDDEN"]

    if not overridden_rows:
        return

    print()
    print("=" * 150)
    print("P0 controller - Active metric overrides")
    print("=" * 150)

    for row in overridden_rows:
        print(f"Metric:         {row['metric']}")
        print(f"Original value: {row.get('original_value')}")
        print(f"Override value: {row.get('value')}")
        print(f"Reason:         {row.get('override_reason')}")
        print("-" * 150)

    print("=" * 150)


# ============================================================
# Rule introspection
# ============================================================

def extract_condition_metric_refs(conditions: Any) -> tuple[set[str], set[str]]:
    """
    Recorre el árbol de condiciones de una regla y devuelve:
      (metrics_explicit, metric_refs)

    Incluye también value_metric / value_metric_ref (comparaciones
    métrica-contra-métrica, p. ej. replica_count < max_replicas).
    """

    explicit: set[str] = set()
    refs: set[str] = set()

    def walk(node: Any) -> None:
        if isinstance(node, list):
            for item in node:
                walk(item)
            return

        if not isinstance(node, dict):
            return

        for block in ("all", "any", "not"):
            if block in node:
                walk(node[block])
                return

        if "metric" in node:
            explicit.add(node["metric"])
        if "metric_ref" in node:
            refs.add(node["metric_ref"])
        if "value_metric" in node:
            explicit.add(node["value_metric"])
        if "value_metric_ref" in node:
            refs.add(node["value_metric_ref"])

    walk(conditions)
    return explicit, refs


def extract_rule_metric_names(rule: dict, config: dict) -> list[str]:
    """
    Métricas reales (nombres expandidos) que usa una regla.

    Para reglas genéricas, los metric_ref se expanden por cada
    workload/cluster habilitado:
      success_rate -> client_success_rate, target_success_rate
      node_ready   -> edge_node_ready, fog_node_ready, cloud_node_ready

    Es la fuente del filtro "por decisión" de la web: al derivarse de las
    condiciones, se mantiene siempre sincronizado con rules.yaml.
    """

    explicit, refs = extract_condition_metric_refs(rule.get("conditions", {}))

    # Excepción didáctica: move_age_seconds no es condición de ninguna regla
    # (es el intermedio del que el controller deriva cooldown_active y
    # recent_move), pero ver su valor ayuda mucho a entender el cooldown y el
    # rollback. Si la regla lo declara en metrics_used, lo incluimos en el
    # filtro "por decisión" aunque no se evalúe, expandido por scope como un ref.
    if "move_age_seconds" in rule.get("metrics_used", []):
        refs.add("move_age_seconds")

    names = set(explicit)
    applies_to = rule.get("applies_to") if rule.get("generic", False) else None

    if applies_to == "workloads":
        for workload_id in get_enabled_workloads(config):
            names.update(f"{workload_id}_{ref}" for ref in refs)
    elif applies_to == "clusters":
        for cluster_id in get_enabled_clusters(config):
            names.update(f"{cluster_id}_{ref}" for ref in refs)
    else:
        names.update(refs)

    return sorted(names)


# ============================================================
# Rule evaluation
# ============================================================

def resolve_metric_name(
    condition: dict,
    workload_id: str | None = None,
    cluster_id: str | None = None,
) -> tuple[str, str | None]:
    """
    Resuelve el nombre real de métrica para una condición.

    Formas soportadas:
    - metric: "cloudprober_up"
      → métrica global o explícita.

    - metric_ref: "success_rate"
      workload_id="client"
      → client_success_rate

    - metric_ref: "cpu_percent"
      cluster_id="fog"
      → fog_cpu_percent

    Devuelve:
      (metric_name, metric_ref)
    """

    if "metric" in condition:
        return condition["metric"], None

    if "metric_ref" in condition:
        metric_ref = condition["metric_ref"]

        if workload_id:
            return f"{workload_id}_{metric_ref}", metric_ref

        if cluster_id:
            return f"{cluster_id}_{metric_ref}", metric_ref

        raise KeyError(
            f"metric_ref={metric_ref} requires workload_id or cluster_id context"
        )

    raise KeyError("Condition must define metric or metric_ref")

def evaluate_leaf_condition(
    condition: dict,
    metric_values: dict,
    workload_id: str | None = None,
    cluster_id: str | None = None,
) -> tuple[bool, dict]:
    metric_name, metric_ref = resolve_metric_name(
        condition=condition,
        workload_id=workload_id,
        cluster_id=cluster_id,
    )
    operator_name = condition["operator"]

    # NO_DATA: una métrica referenciada sin dato (ausente de metric_values por
    # estar en estado NO_DATA en el snapshot) cuenta como hoja FALSE, no rompe
    # la regla. Así un `any` puede disparar por otra hoja con dato y un `all`
    # no dispara. El NO_DATA sigue visible en el snapshot (no se toca la captura).
    if metric_name not in metric_values:
        return False, {
            "metric": metric_name,
            "metric_ref": metric_ref,
            "operator": operator_name,
            "expected_value": condition.get("value"),
            "actual_value": None,
            "matched": False,
            "no_data": True,
        }

    actual_value = metric_values[metric_name]

    # El valor esperado puede ser estático (value) u otra métrica
    # (value_metric / value_metric_ref), p. ej. replica_count < max_replicas.
    if "value_metric" in condition or "value_metric_ref" in condition:
        value_condition = (
            {"metric": condition["value_metric"]}
            if "value_metric" in condition
            else {"metric_ref": condition["value_metric_ref"]}
        )
        expected_metric, _ = resolve_metric_name(
            condition=value_condition,
            workload_id=workload_id,
            cluster_id=cluster_id,
        )

        # NO_DATA en el operando derecho (comparación métrica-vs-métrica):
        # misma semántica, la hoja cuenta como FALSE.
        if expected_metric not in metric_values:
            return False, {
                "metric": metric_name,
                "metric_ref": metric_ref,
                "operator": operator_name,
                "expected_value": None,
                "expected_metric": expected_metric,
                "actual_value": actual_value,
                "matched": False,
                "no_data": True,
            }

        expected_value = metric_values[expected_metric]
    else:
        expected_value = condition.get("value")

    if operator_name in OPS:
        matched = OPS[operator_name](actual_value, expected_value)
    elif operator_name == "in":
        matched = actual_value in expected_value
    elif operator_name == "not_in":
        matched = actual_value not in expected_value
    else:
        raise ValueError(f"Unsupported operator: {operator_name}")

    evidence = {
        "metric": metric_name,
        "metric_ref": metric_ref,
        "operator": operator_name,
        "expected_value": expected_value,
        "actual_value": actual_value,
        "matched": matched,
    }

    return matched, evidence


def evaluate_conditions(
    conditions: Any,
    metric_values: dict,
    workload_id: str | None = None,
    cluster_id: str | None = None,
) -> tuple[bool, list[dict]]:
    """
    Evalúa bloques YAML con soporte para:
    - metric: métrica explícita
    - metric_ref: métrica relativa al workload o cluster actual

    Devuelve:
      (matched, evidence)
    """

    if isinstance(conditions, list):
        evidence = []
        results = []

        for item in conditions:
            matched, item_evidence = evaluate_conditions(
                conditions=item,
                metric_values=metric_values,
                workload_id=workload_id,
                cluster_id=cluster_id,
            )
            results.append(matched)
            evidence.extend(item_evidence)

        return all(results), evidence

    if not isinstance(conditions, dict):
        raise ValueError(f"Invalid condition block: {conditions}")

    if "all" in conditions:
        evidence = []
        results = []

        for item in conditions["all"]:
            matched, item_evidence = evaluate_conditions(
                conditions=item,
                metric_values=metric_values,
                workload_id=workload_id,
                cluster_id=cluster_id,
            )
            results.append(matched)
            evidence.extend(item_evidence)

        return all(results), evidence

    if "any" in conditions:
        evidence = []
        results = []

        for item in conditions["any"]:
            matched, item_evidence = evaluate_conditions(
                conditions=item,
                metric_values=metric_values,
                workload_id=workload_id,
                cluster_id=cluster_id,
            )
            results.append(matched)
            evidence.extend(item_evidence)

        return any(results), evidence

    if "not" in conditions:
        matched, evidence = evaluate_conditions(
            conditions=conditions["not"],
            metric_values=metric_values,
            workload_id=workload_id,
            cluster_id=cluster_id,
        )
        return not matched, evidence

    if "metric" in conditions or "metric_ref" in conditions:
        matched, evidence = evaluate_leaf_condition(
            condition=conditions,
            metric_values=metric_values,
            workload_id=workload_id,
            cluster_id=cluster_id,
        )
        return matched, [evidence]

    raise ValueError(f"Invalid condition block: {conditions}")

def evaluate_conditions_ternary(
    conditions: Any,
    metric_values: dict,
    workload_id: str | None = None,
    cluster_id: str | None = None,
) -> tuple[str, list[dict]]:
    """
    El MISMO arbol de condiciones que `evaluate_conditions`, pero en logica TERNARIA
    (TRUE / FALSE / UNKNOWN). Lo consume el motor de histeresis de A01-A04.

    Por que hace falta: `evaluate_conditions` colapsa `NO_DATA` a hoja FALSE, y para
    decidir sobre acciones ese colapso es correcto —una regla no debe disparar por una
    metrica que no se ha podido medir—. Pero para la HISTERESIS, "refutado con datos" y
    "no se sabe" son cosas distintas: lo primero puede cancelar una activacion o contar
    como muestra de recuperacion, y lo segundo no puede hacer ninguna de las dos, porque
    liberaria un guard justo cuando se ha perdido la observabilidad.

    Se apoya en `evaluate_leaf_condition` para no duplicar la resolucion de nombres de
    metrica ni los operadores: la hoja ya marca `no_data`, y aqui solo se traduce.

    La combinacion `any`/`all`/`not` la hace `guard_hysteresis.evaluate_ternary`, que es
    codigo COMPARTIDO byte a byte entre el autonomo y el on-demand.
    """

    def hoja(condition: dict) -> tuple[str, dict]:
        matched, evidence = evaluate_leaf_condition(
            condition=condition,
            metric_values=metric_values,
            workload_id=workload_id,
            cluster_id=cluster_id,
        )

        if evidence.get("no_data"):
            return guard_hysteresis.UNKNOWN, evidence

        return (guard_hysteresis.TRUE if matched else guard_hysteresis.FALSE), evidence

    return guard_hysteresis.evaluate_ternary(conditions, hoja)


def apply_guard_hysteresis(
    decision_result: dict,
    rules_data: dict,
    metric_values: dict,
    config: dict,
) -> dict:
    """
    Capa de histeresis entre la evaluacion INSTANTANEA y el ejecutor.

        Prometheus -> evaluate_rules -> [ESTA CAPA] -> execute_decisions

    Convierte las decisiones instantaneas en decisiones EFECTIVAS para las reglas que
    declaran `hysteresis` en `rules.yaml` (hoy A01-A04) y deja el resto —B01-H02— exacta-
    mente como estaba.

    El estado se persiste ANTES de devolver, o sea antes de que nadie ejecute nada. Si
    falla la carga, el cerrojo o la escritura, `HysteresisStateError` se propaga y el ciclo
    muere aqui: sin estado garantizado no se actua. El `finally` suelta el cerrojo tanto en
    el camino bueno como en el malo.
    """

    motor = guard_hysteresis.HysteresisEngine(
        guard_hysteresis.resolve_state_path(config, BASE_DIR)
    )

    def ternario(conditions, workload_id, cluster_id):
        return evaluate_conditions_ternary(
            conditions=conditions,
            metric_values=metric_values,
            workload_id=workload_id,
            cluster_id=cluster_id,
        )

    try:
        motor.load()
        efectivo = guard_hysteresis.apply_hysteresis(
            rules_data=rules_data,
            evaluation=decision_result,
            engine=motor,
            ternary_evaluator=ternario,
        )
        motor.save()
    finally:
        motor.close()

    return efectivo


def build_decision(
    rule: dict,
    workload_id: str | None,
    workload_def: dict | None,
    cluster_id: str | None,
    cluster_def: dict | None,
    error: str | None,
) -> dict:
    workload_name = None
    cluster_name = None

    if workload_def:
        workload_name = workload_def.get("name") or workload_def.get("deployment") or workload_id

    if cluster_def:
        cluster_name = cluster_def.get("name") or cluster_def.get("prometheus_cluster_label") or cluster_id

    return {
        "rule_id": rule["id"],
        "family": rule.get("family"),
        "decision": rule.get("decision"),
        "workload_id": workload_id,
        "workload": workload_name or rule.get("workload"),
        "cluster_id": cluster_id,
        "cluster": cluster_name or rule.get("cluster"),
        "actions": rule.get("actions", []),
        "evaluation_metrics": rule.get("evaluation_metrics", []),
        "error": error,
    }

def evaluate_rules(rules_data: dict, metric_values: dict, config: dict) -> dict:
    """
    Evalúa todas las reglas habilitadas.

    Soporta:
    - Reglas explícitas legacy con metric.
    - Reglas genéricas por workload:
        generic: true
        applies_to: "workloads"
        condiciones con metric_ref.
    - Reglas genéricas por cluster:
        generic: true
        applies_to: "clusters"
        condiciones con metric_ref.

    No selecciona una regla prioritaria.
    No corta en la primera coincidencia.
    """

    enabled_rules = [
        rule for rule in rules_data.get("rules", [])
        if rule.get("enabled", False)
    ]

    workloads = get_enabled_workloads(config)
    clusters = get_enabled_clusters(config)

    evaluated_rules = []
    decisions = []

    for rule in enabled_rules:
        rule_id = rule["id"]
        is_generic_workload_rule = (
            rule.get("generic", False) is True
            and rule.get("applies_to") == "workloads"
        )
        is_generic_cluster_rule = (
            rule.get("generic", False) is True
            and rule.get("applies_to") == "clusters"
        )

        if is_generic_workload_rule:
            for workload_id, workload_def in workloads.items():
                try:
                    matched, evidence = evaluate_conditions(
                        conditions=rule["conditions"],
                        metric_values=metric_values,
                        workload_id=workload_id,
                        cluster_id=None,
                    )
                    error = None

                except Exception as exc:
                    matched = False
                    evidence = []
                    error = str(exc)

                evaluated_rules.append(
                    {
                        "rule_id": rule_id,
                        "family": rule.get("family"),
                        "decision": rule.get("decision"),
                        "scope": "workload",
                        "workload_id": workload_id,
                        "workload": workload_def.get("name") or workload_def.get("deployment"),
                        "cluster_id": None,
                        "cluster": None,
                        "matched": matched,
                        "error": error,
                        "evidence": evidence,
                    }
                )

                if matched:
                    decision = build_decision(
                        rule=rule,
                        workload_id=workload_id,
                        workload_def=workload_def,
                        cluster_id=None,
                        cluster_def=None,
                        error=error,
                    )
                    decision["scope"] = "workload"
                    decision["evidence"] = evidence
                    decisions.append(decision)

            continue

        if is_generic_cluster_rule:
            for cluster_id, cluster_def in clusters.items():
                try:
                    matched, evidence = evaluate_conditions(
                        conditions=rule["conditions"],
                        metric_values=metric_values,
                        workload_id=None,
                        cluster_id=cluster_id,
                    )
                    error = None

                except Exception as exc:
                    matched = False
                    evidence = []
                    error = str(exc)

                cluster_name = cluster_def.get("name") or cluster_def.get("prometheus_cluster_label") or cluster_id

                evaluated_rules.append(
                    {
                        "rule_id": rule_id,
                        "family": rule.get("family"),
                        "decision": rule.get("decision"),
                        "scope": "cluster",
                        "workload_id": None,
                        "workload": None,
                        "cluster_id": cluster_id,
                        "cluster": cluster_name,
                        "matched": matched,
                        "error": error,
                        "evidence": evidence,
                    }
                )

                if matched:
                    decision = build_decision(
                        rule=rule,
                        workload_id=None,
                        workload_def=None,
                        cluster_id=cluster_id,
                        cluster_def=cluster_def,
                        error=error,
                    )
                    decision["scope"] = "cluster"
                    decision["evidence"] = evidence
                    decisions.append(decision)

            continue

        try:
            matched, evidence = evaluate_conditions(
                conditions=rule["conditions"],
                metric_values=metric_values,
                workload_id=None,
                cluster_id=None,
            )
            error = None

        except Exception as exc:
            matched = False
            evidence = []
            error = str(exc)

        evaluated_rules.append(
            {
                "rule_id": rule_id,
                "family": rule.get("family"),
                "decision": rule.get("decision"),
                "scope": "explicit",
                "workload_id": None,
                "workload": rule.get("workload"),
                "cluster_id": None,
                "cluster": rule.get("cluster"),
                "matched": matched,
                "error": error,
                "evidence": evidence,
            }
        )

        if matched:
            decision = build_decision(
                rule=rule,
                workload_id=None,
                workload_def=None,
                cluster_id=None,
                cluster_def=None,
                error=error,
            )
            decision["scope"] = "explicit"
            decision["evidence"] = evidence
            decisions.append(decision)

    return {
        "matched": len(decisions) > 0,
        "decision_count": len(decisions),
        "decisions": decisions,
        "evaluated_rules": evaluated_rules,
    }


# ============================================================
# Printing
# ============================================================

def print_decision(decision_result: dict, decision_time_ms: float) -> None:
    print()
    print("=" * 150)
    print("P0 controller - Rule evaluation")
    print("=" * 150)

    print(f"Matched:          {decision_result['matched']}")
    print(f"Decision count:   {decision_result['decision_count']}")
    print(f"Decision time ms: {decision_time_ms}")

    print()
    print("Decisions to address")
    print("-" * 150)

    if not decision_result["decisions"]:
        print("No decisions. Action: NO_ACTION. Reason: No rule matched.")
    else:
        for idx, item in enumerate(decision_result["decisions"], start=1):
            actions = item.get("actions", [])
            action_types = [action.get("type") for action in actions]
            action_reasons = [action.get("reason") for action in actions]

            print(f"Decision #{idx}")
            print(f"  Rule ID:     {item['rule_id']}")
            print(f"  Family:      {item['family']}")
            print(f"  Decision:    {item['decision']}")
            print(f"  Scope:       {item.get('scope')}")
            print(f"  Workload ID: {item.get('workload_id')}")
            print(f"  Workload:    {item.get('workload')}")
            print(f"  Cluster ID:  {item.get('cluster_id')}")
            print(f"  Cluster:     {item.get('cluster')}")
            print(f"  Actions:     {action_types}")
            print(f"  Reasons:     {action_reasons}")

            matched_evidence = [
                evidence for evidence in item.get("evidence", [])
                if evidence.get("matched") is True
            ]

            if matched_evidence:
                print("  Matched conditions:")
                for evidence in matched_evidence:
                    metric_label = evidence.get("metric_ref") or evidence.get("metric")
                    print(
                        f"    - {metric_label} "
                        f"({evidence.get('metric')}): "
                        f"{evidence.get('actual_value')} "
                        f"{evidence.get('operator')} "
                        f"{evidence.get('expected_value')}"
                    )

            print("-" * 150)

    print()
    print("Evaluated rules")
    print("-" * 150)

    for item in decision_result["evaluated_rules"]:
        print(
            f"- {item['rule_id']}: "
            f"matched={item['matched']} "
            f"scope={item.get('scope')} "
            f"workload_id={item.get('workload_id')} "
            f"workload={item.get('workload')} "
            f"cluster_id={item.get('cluster_id')} "
            f"cluster={item.get('cluster')} "
            f"error={item['error']}"
        )

    print("=" * 150)


# ============================================================
# Controller cycle
# ============================================================

def configure_timezone(config: dict) -> None:
    """
    Fija la zona horaria del PROCESO (config.timezone, p. ej. Europe/Madrid) para
    que los timestamps de los logs y la UI salgan en la hora local del usuario,
    aunque el servidor esté en UTC. Afecta a todos los now_iso()
    (datetime.now().astimezone()); las marcas UTC explícitas no cambian.
    """

    tz = config.get("timezone")

    if tz and hasattr(time, "tzset"):
        os.environ["TZ"] = tz
        time.tzset()


def run_cycle(
    config: dict,
    rules_data: dict,
    metrics_catalog: dict,
    actions_catalog: dict,
    verbose: bool = False,
    progress_cb: Callable[[str, str | None], None] | None = None,
) -> dict:
    """
    Ejecuta UN ciclo del controller autónomo:

        métricas REALES -> reglas -> decisiones -> acciones

    SIN overrides (datos reales). La actuación real (kubectl/Karmada) depende de
    config.execution.actuation_enabled; los guardrails BLOCK_* los aplica el
    executor. Los catálogos (config/rules/metrics/actions) se pasan ya cargados
    para no releer el disco en cada iteración del bucle.

    Devuelve un dict estructurado y JSON-serializable con snapshot, decisiones,
    acciones y tiempos (mismo formato que el on-demand, sin overrides_applied).
    """

    def notify(phase: str, detail: str | None = None) -> None:
        if progress_cb:
            progress_cb(phase, detail)

    run_id = uuid.uuid4().hex[:12]
    run_started = time.perf_counter()
    started_at = now_iso()

    # 1. Snapshot de métricas: Prometheus REAL, sin overrides.
    notify("collect_metrics", "Capturing metrics snapshot from Prometheus")
    snapshot = capture_metric_snapshot(config=config, metrics_catalog=metrics_catalog)

    if verbose:
        print_metrics_table(snapshot["rows"])

    # 2. Evaluar reglas.
    notify("evaluate_rules", "Evaluating rules against snapshot")
    decision_start = time.perf_counter()
    decision_result = evaluate_rules(rules_data, snapshot["values"], config)
    decision_time_ms = round((time.perf_counter() - decision_start) * 1000, 3)

    # 2b. HISTERESIS de guards (A01-A04): la evaluacion de arriba es INSTANTANEA y una
    #     muestra sana aislada bastaba para que un guard desapareciera durante un ciclo.
    #     Esta capa exige evidencia consecutiva para confirmar y para soltar, y persiste su
    #     estado. Si falla, LANZA y el ciclo termina sin llegar al ejecutor.
    notify("guard_hysteresis", "Applying A01-A04 guard hysteresis")
    decision_result = apply_guard_hysteresis(
        decision_result=decision_result,
        rules_data=rules_data,
        metric_values=snapshot["values"],
        config=config,
    )

    if verbose:
        print_decision(decision_result, decision_time_ms)

    # 3. Ejecutar acciones de todas las decisiones (guardrails BLOCK_ACTUATION /
    #    BLOCK_NON_RELIEF_ACTIONS / BLOCK_RESTART / LOCK_POLICY aplicados por el executor).
    notify("execute_actions", f"Executing {decision_result['decision_count']} decision(s)")
    action_results = execute_decisions(
        decisions=decision_result["decisions"],
        metric_values=snapshot["values"],
        config=config,
        actions_catalog=actions_catalog,
    )

    if verbose:
        print_action_results(action_results)

    notify("done", None)

    return {
        "run_id": run_id,
        "started_at": started_at,
        "finished_at": now_iso(),
        "duration_ms": round((time.perf_counter() - run_started) * 1000, 3),
        "actuation_enabled": bool(
            config.get("execution", {}).get("actuation_enabled", False)
        ),
        "metrics_snapshot": {
            "timestamp": snapshot["timestamp"],
            "rows": snapshot["rows"],
            "values": snapshot["values"],
        },
        "decision_result": decision_result,
        "decision_time_ms": decision_time_ms,
        "action_results": action_results,
    }
