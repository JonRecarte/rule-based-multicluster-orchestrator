"""
P0 actions executor.

Ejecuta las acciones de la tabla de decisiones del Excel de forma genérica:
no hay lógica hardcoded por workload ni por cluster; todo se resuelve con
workload_id/cluster_id + config.yaml + metric_values.

Acciones soportadas:
  ALERT_ONLY              -> logs/alerts/YYYY-MM-DD.jsonl (no toca el sistema)
  BLOCK_ACTUATION         -> bloquea acciones actuadoras del ciclo
                             (global o del cluster de la decisión)
  LOCK_POLICY_TEMPORARILY -> bloquea MOVE_WORKLOAD del workload en el ciclo
  RESTART_WORKLOAD        -> kubectl rollout restart del template en el control
                             plane de Karmada (k-karmada); se propaga al miembro
  MOVE_WORKLOAD           -> patch de la PropagationPolicy de Karmada
  ROLLBACK_PLACEMENT      -> MOVE al cluster anterior (previous_cluster)
  SCALE_REPLICAS          -> kubectl scale +increment (cap max_replicas)
  SET_POD_LIMITS          -> kubectl set resources a los workloads del cluster
  ISOLATE_WORKLOAD        -> kubectl scale --replicas=0

Flujo en execute_decisions:
  Pasada 0: se recogen BLOCK_ACTUATION y LOCK_POLICY de TODAS las
            decisiones (los guardrails protegen aunque su regla esté
            más abajo en rules.yaml).
  Pasada 1: se ejecutan las acciones en orden; las actuadoras se
            comprueban contra los bloqueos y locks antes de ejecutarse.
"""

import json
import subprocess
import time
from datetime import datetime
from pathlib import Path


BASE_DIR = Path(__file__).resolve().parent

PLACEMENT_ACTIONS = ["MOVE_WORKLOAD", "ROLLBACK_PLACEMENT"]

# Acciones que cuentan como "he actuado" para el cooldown de remediacion. Tiene que ser la MISMA
# lista que `derived_metrics.ACTUATOR_ACTION_TYPES`, que es la que alimenta `actuation_recent`.
ACTUATOR_ACTION_TYPES = ["RESTART_WORKLOAD", "SET_POD_LIMITS", "SCALE_REPLICAS",
                         "MOVE_WORKLOAD", "ROLLBACK_PLACEMENT", "ISOLATE_WORKLOAD"]


def now_iso() -> str:
    """Timestamp en hora local de la máquina (con offset), no UTC."""
    return datetime.now().astimezone().isoformat(timespec="milliseconds")


def append_jsonl(path: Path, payload: dict) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)

    with open(path, "a", encoding="utf-8") as f:
        f.write(json.dumps(payload, ensure_ascii=False) + "\n")


def resolve_log_dir(config: dict, key: str, default_relative_dir: str) -> Path:
    """
    Carpeta de un log ROTADO POR DÍA (files.actions_dir / files.alerts_dir).
    Rotación introducida el 2026-07-13: un actions.jsonl único creció 278MB en
    4 días de situación persistente y el motor (stateless) lo releía entero cada
    ciclo — el ciclo pasó de 3,5s a >14s. Con un fichero por día la lectura queda
    acotada al día en curso.
    """

    files_config = config.get("files", {})
    configured_path = files_config.get(key, default_relative_dir)
    path = Path(configured_path)

    if path.is_absolute():
        return path

    return BASE_DIR / path


def day_log_path(log_dir: Path, timestamp: str) -> Path:
    """Fichero-día del log rotado: <dir>/YYYY-MM-DD.jsonl según el timestamp local."""
    day = str(timestamp)[:10] or "unknown"
    return log_dir / f"{day}.jsonl"


# ============================================================
# Config helpers
# ============================================================

def get_workload_config(decision: dict, config: dict) -> tuple[str | None, dict | None]:
    workloads = config.get("workloads", {})

    workload_id = decision.get("workload_id")
    if workload_id and workload_id in workloads:
        return workload_id, workloads[workload_id]

    workload_name = decision.get("workload")

    for candidate_id, workload_def in workloads.items():
        if workload_name in [
            workload_def.get("name"),
            workload_def.get("deployment"),
            candidate_id,
        ]:
            return candidate_id, workload_def

    return workload_id, None


def get_namespace(workload_config: dict | None, config: dict) -> str:
    kubernetes_config = config.get("kubernetes", {})

    return (
        (workload_config or {}).get("namespace")
        or kubernetes_config.get("default_namespace")
        or "p0-app"
    )


def get_cluster_command(cluster: str, config: dict) -> str | None:
    return config.get("kubernetes", {}).get("cluster_commands", {}).get(cluster)


def get_current_cluster(workload_id: str, metric_values: dict) -> str | None:
    return metric_values.get(f"{workload_id}_current_cluster") or None


# ============================================================
# Shell execution (común a todas las acciones actuadoras)
# ============================================================

def run_action_command(
    base_result: dict,
    command_string: str,
    config: dict,
) -> dict:
    """
    Ejecuta un comando de actuación respetando execution.actuation_enabled.

    Con actuation_enabled=false (dry-run) la acción no se ejecuta pero se
    devuelve el comando exacto que se habría lanzado.
    """

    started = time.perf_counter()

    execution_config = config.get("execution", {})
    actuation_enabled = execution_config.get("actuation_enabled", False)

    result = dict(base_result)
    result["command"] = command_string

    if not actuation_enabled:
        result.update(
            {
                "executed": False,
                "success": True,
                "duration_ms": round((time.perf_counter() - started) * 1000, 3),
                "message": f"{result['action_type']} selected but execution.actuation_enabled=false",
            }
        )
        return result

    command_shell = execution_config.get("command_shell", ["bash", "-ic"])

    try:
        completed = subprocess.run(
            [*command_shell, command_string],
            capture_output=True,
            text=True,
            check=False,
            timeout=execution_config.get("command_timeout_seconds", 60),
        )

    except Exception as exc:
        result.update(
            {
                "executed": False,
                "success": False,
                "duration_ms": round((time.perf_counter() - started) * 1000, 3),
                "message": f"Could not execute command: {exc}",
            }
        )
        return result

    success = completed.returncode == 0

    result.update(
        {
            "executed": True,
            "success": success,
            "duration_ms": round((time.perf_counter() - started) * 1000, 3),
            "message": (
                f"{result['action_type']} executed successfully"
                if success
                else f"{result['action_type']} failed (returncode={completed.returncode})"
            ),
            "stdout": completed.stdout,
            "stderr": completed.stderr,
        }
    )
    return result


# Campos de trazabilidad que aporta la histeresis de guards (A01-A04). Se copian del
# decision al resultado de CADA accion de esa regla para que `logs/actions/` cuente no solo
# QUE se bloqueo, sino en que estado estaba el guard. Sin esto, un bloqueo emitido en
# RECOVERING es indistinguible de uno emitido con la condicion disparada, y son cosas
# distintas al auditar una campana.
# `transition` es la transicion de ESTE ciclo (None si no ha habido ninguna) y
# `last_transition` la ultima que ocurrio alguna vez. Se guardan las dos: sin la primera, un
# bloqueo de un ciclo tranquilo parecia una reactivacion; sin la segunda se pierde el rastro
# de como llego el guard a donde esta.
CAMPOS_HISTERESIS = ("hysteresis_state", "raw_status", "recovery_status",
                     "provisional_block", "held_by_hysteresis", "state_since",
                     "transition", "last_transition",
                     # `activated_at` es el origen del EPISODIO y sobrevive a las recaidas;
                     # `state_since` es solo el del estado actual. Con los dos, el log dice
                     # cuanto lleva puesto el guard y cuanto lleva en su estado de ahora.
                     "activated_at", "last_reactivated_at")


def base_result(action_type: str, decision: dict) -> dict:
    result = {
        "action_type": action_type,
        "workload_id": decision.get("workload_id"),
        "workload": decision.get("workload"),
        "cluster_id": decision.get("cluster_id"),
        "executed": False,
        "success": False,
        "duration_ms": 0,
        "message": None,
    }

    # Solo si la regla esta sometida a histeresis: las demas (B01-H02) conservan
    # exactamente el mismo payload que antes.
    if decision.get("hysteresis_state"):
        result.update({campo: decision.get(campo) for campo in CAMPOS_HISTERESIS})

    return result


def failed(result: dict, message: str) -> dict:
    result = dict(result)
    result["message"] = message
    return result


# ============================================================
# Acciones no actuadoras
# ============================================================

def matched_evidence(decision: dict) -> list[dict]:
    """
    El "porqué" de una decisión: las hojas de condición que se CUMPLIERON
    (matched=True) — métrica, operador, umbral y valor real que hicieron casar la
    regla. Se adjunta al log de acciones/alertas para trazabilidad.
    """

    return [e for e in (decision.get("evidence") or []) if e.get("matched")]


def execute_alert_only(decision: dict, action: dict, config: dict) -> dict:
    started = time.perf_counter()

    alerts_dir = resolve_log_dir(config, "alerts_dir", "logs/alerts")

    alert_event = {
        "timestamp": now_iso(),
        "rule_id": decision.get("rule_id"),
        "family": decision.get("family"),
        "decision": decision.get("decision"),
        "workload_id": decision.get("workload_id"),
        "workload": decision.get("workload"),
        "cluster_id": decision.get("cluster_id"),
        "action_type": "ALERT_ONLY",
        "severity": action.get("severity", "warning"),
        "reason": action.get("reason"),
        "evidence": matched_evidence(decision),
    }

    # Contexto de histeresis (solo A01-A04). Sin esto, una alerta emitida en RECOVERING
    # llegaria al log con `evidence` VACIA —la condicion instantanea ya no casa— y seria
    # imposible saber por que el guard sigue puesto. `evidence` sigue siendo la de la
    # muestra ACTUAL, para no hacer creer a nadie que el nodo sigue al 90 % de CPU cuando ya
    # no lo esta; `trigger_evidence` es la que justifico la activacion.
    if decision.get("hysteresis_state"):
        alert_event.update({campo: decision.get(campo) for campo in CAMPOS_HISTERESIS})
        alert_event["trigger_evidence"] = decision.get("trigger_evidence") or []

    append_jsonl(day_log_path(alerts_dir, alert_event["timestamp"]), alert_event)

    result = base_result("ALERT_ONLY", decision)
    result.update(
        {
            "executed": True,
            "success": True,
            "severity": alert_event["severity"],
            "duration_ms": round((time.perf_counter() - started) * 1000, 3),
            "message": f"Alert written to {day_log_path(alerts_dir, alert_event['timestamp']).name}",
        }
    )
    return result


def execute_block_actuation(decision: dict, action: dict, blocks: dict) -> dict:
    """
    Registra el bloqueo (ya computado en la pasada 0) como resultado visible.
    """

    scope = action.get("scope", "cluster" if decision.get("cluster_id") else "global")

    result = base_result("BLOCK_ACTUATION", decision)
    result.update(
        {
            "executed": True,
            "success": True,
            "scope": scope,
            "message": (
                "Actuator actions blocked globally this cycle"
                if scope == "global"
                else f"Actuator actions blocked for cluster '{decision.get('cluster_id')}' this cycle"
            ),
        }
    )
    return result


def execute_lock_policy(decision: dict, action: dict) -> dict:
    result = base_result("LOCK_POLICY_TEMPORARILY", decision)
    result.update(
        {
            "executed": True,
            "success": True,
            "message": (
                f"MOVE_WORKLOAD locked for workload "
                f"'{decision.get('workload_id')}' this cycle"
            ),
        }
    )
    return result


def execute_block_non_relief(decision: dict, action: dict, blocks: dict) -> dict:
    """
    Registra el bloqueo de acciones que NO alivian (ya computado en la pasada 0) como
    resultado visible. NO toca Kubernetes: solo declara que el cluster esta bajo presion
    ACTIVA de swap y que este ciclo unicamente pasan las acciones de la allow-list.

    Sustituye a `execute_block_cluster`. La contrapresion direccional de BLOCK_CLUSTER
    dejaba pasar RESTART y SET_POD_LIMITS por considerarlas neutras o aliviadoras, y sobre
    un nodo que trashea ninguna de las dos lo es: reiniciar recrea el pod y vuelve a tocar
    disco, y subir limites le da MAS memoria al que ya no cabe.
    """

    cluster_id = decision.get("cluster_id")
    permitidas = sorted(action.get("allowed_actions") or [])

    result = base_result("BLOCK_NON_RELIEF_ACTIONS", decision)
    result.update(
        {
            "executed": True,
            "success": True,
            "relief_only_cluster": cluster_id,
            "allowed_actions": permitidas,
            "message": (
                f"Cluster '{cluster_id}' under active swap pressure: only relief actions "
                f"({', '.join(permitidas) or 'none'}) may proceed this cycle"
            ),
        }
    )
    return result


def execute_block_restart(decision: dict, action: dict) -> dict:
    """
    Registra la supresión del restart (ya computada en la pasada 0). NO toca
    Kubernetes: solo declara que este ciclo no se reinicia el workload porque
    el fallo se ha diagnosticado como de conectividad/service-discovery
    (pod sano y alcanzable por IP), donde reiniciar la app no ayudaría.
    """

    result = base_result("BLOCK_RESTART", decision)
    result.update(
        {
            "executed": True,
            "success": True,
            "message": (
                f"RESTART_WORKLOAD suppressed for workload "
                f"'{decision.get('workload_id')}' this cycle (connectivity/service-discovery fault)"
            ),
        }
    )
    return result


# ============================================================
# Acciones actuadoras
# ============================================================

def execute_restart_workload(decision, action, metric_values, config) -> dict:
    result = base_result("RESTART_WORKLOAD", decision)

    workload_id, workload_config = get_workload_config(decision, config)

    if not workload_id or not workload_config:
        return failed(result, f"Unsupported workload: {decision.get('workload')}")

    deployment = workload_config.get("deployment")
    cluster = get_current_cluster(workload_id, metric_values)

    if not deployment:
        return failed(result, f"Missing deployment for workload_id={workload_id}")

    if not cluster:
        return failed(result, f"Could not determine current cluster ({workload_id}_current_cluster)")

    karmada_command = config.get("kubernetes", {}).get("karmada_command")

    if not karmada_command:
        return failed(result, "kubernetes.karmada_command is not configured")

    namespace = get_namespace(workload_config, config)
    result.update({"cluster": cluster, "deployment": deployment})

    # En Karmada el Deployment "real" es el TEMPLATE del control plane; la copia del
    # cluster miembro la reconcilia el execution controller contra ese template. Por
    # eso el rollout restart se aplica sobre k-karmada (control plane) y Karmada lo
    # propaga al miembro donde corren los pods. Aplicarlo sobre el miembro
    # (k-edge/fog/cloud) no cuaja: la anotacion restartedAt se revierte. Mismo
    # criterio que MOVE_WORKLOAD / ROLLBACK_PLACEMENT. 'cluster' se conserva solo
    # para trazabilidad (donde vive el workload ahora).
    command = f"{karmada_command} -n {namespace} rollout restart deployment/{deployment}"

    return run_action_command(result, command, config)


def execute_move_workload(decision, action, metric_values, config, action_type="MOVE_WORKLOAD") -> dict:
    """
    MOVE_WORKLOAD / ROLLBACK_PLACEMENT: reubica el workload entre clusters y hace que
    su observabilidad (DNS de clusterset) le SIGA, en TRES pasos:

      1) patch de la PropagationPolicy (k-karmada): mueve Deployment+Service a destino.
         Va por el control plane porque son recursos GESTIONADOS por Karmada.
      2) apply del ServiceExport en el cluster DESTINO (k-<destino>): Lighthouse empieza
         a anunciar los endpoints del destino al clusterset.
      3) delete del ServiceExport en el cluster ORIGEN (k-<origen>): limpia el export
         que queda huérfano.

    Los pasos 2-3 van DIRECTOS al miembro (no a k-karmada) porque el ServiceExport NO
    está gestionado por Karmada (ninguna PropagationPolicy lo selecciona); por eso no se
    revierte. Si esto dejara de cumplirse (alguien propaga ServiceExport con Karmada), el
    delete del paso 3 se revertiría.

    Sin espera de rollout (lo más rápido posible): el lazo cerrado verifica la convergencia
    en el siguiente ciclo. Gate por returncode: si fallan 1 ó 2 NO se borra el export del
    origen (no dejar al workload sin ninguna ruta). Idempotente (apply / delete
    --ignore-not-found), así que re-ejecutar converge.

    El cluster destino sale de la métrica indicada por la regla:
      target_cluster_ref: candidate_cluster | energy_candidate_cluster |
                          cost_candidate_cluster | previous_cluster
                          (la resolucion es GENERICA: `<workload>_<target_cluster_ref>`,
                           asi que una regla nueva no necesita tocar el actuador)
    """

    result = base_result(action_type, decision)

    workload_id, workload_config = get_workload_config(decision, config)

    if not workload_id or not workload_config:
        return failed(result, f"Unsupported workload: {decision.get('workload')}")

    target_ref = action.get("target_cluster_ref", "candidate_cluster")
    target_cluster = metric_values.get(f"{workload_id}_{target_ref}") or ""
    from_cluster = get_current_cluster(workload_id, metric_values)

    if not target_cluster:
        return failed(result, f"No target cluster resolved from {workload_id}_{target_ref}")

    if not from_cluster:
        return failed(result, f"Could not determine current cluster ({workload_id}_current_cluster)")

    if target_cluster == from_cluster:
        return failed(result, f"Target cluster equals current cluster ({target_cluster})")

    karmada_command = config.get("kubernetes", {}).get("karmada_command")

    if not karmada_command:
        return failed(result, "kubernetes.karmada_command is not configured")

    cmd_destino = get_cluster_command(target_cluster, config)
    cmd_origen = get_cluster_command(from_cluster, config)

    if not cmd_destino:
        return failed(result, f"No cluster command configured for target cluster={target_cluster}")

    if not cmd_origen:
        return failed(result, f"No cluster command configured for current cluster={from_cluster}")

    deployment = workload_config.get("deployment")
    policy = workload_config.get("propagation_policy") or f"{deployment}-policy"
    namespace = get_namespace(workload_config, config)
    # El Service suele llamarse igual que el Deployment; configurable por workload.
    service = workload_config.get("service_name") or deployment

    result.update(
        {
            "cluster": from_cluster,
            "from_cluster": from_cluster,
            "to_cluster": target_cluster,
            "deployment": deployment,
            "service": service,
            "propagation_policy": policy,
        }
    )

    patch = json.dumps(
        {"spec": {"placement": {"clusterAffinity": {"clusterNames": [target_cluster]}}}}
    )

    service_export = (
        "apiVersion: multicluster.x-k8s.io/v1alpha1\n"
        "kind: ServiceExport\n"
        "metadata:\n"
        f"  name: {service}\n"
        f"  namespace: {namespace}\n"
    )

    step_commands = [
        (
            "patch_propagationpolicy",
            f"{karmada_command} -n {namespace} patch propagationpolicy {policy} "
            f"--type merge -p '{patch}'",
        ),
        (
            "apply_serviceexport_destino",
            f"{cmd_destino} -n {namespace} apply -f - <<'EOF'\n{service_export}EOF",
        ),
        (
            "delete_serviceexport_origen",
            f"{cmd_origen} -n {namespace} delete serviceexport {service} --ignore-not-found",
        ),
    ]

    steps = []
    commands = []
    total_ms = 0.0
    overall_success = True

    for step_name, command in step_commands:
        step_result = run_action_command(dict(result), command, config)

        commands.append(command)
        total_ms += step_result.get("duration_ms") or 0
        steps.append(
            {
                "step": step_name,
                "command": command,
                "executed": step_result.get("executed"),
                "success": step_result.get("success"),
                "message": step_result.get("message"),
                "stdout": step_result.get("stdout"),
                "stderr": step_result.get("stderr"),
            }
        )

        if not step_result.get("success"):
            # Gate: si falla el patch (1) o el apply en destino (2) no seguimos al
            # delete del origen, para no quedarnos sin ningún ServiceExport.
            overall_success = False
            break

    executed_any = any(step.get("executed") for step in steps)

    if not executed_any:
        message = f"{action_type} {from_cluster}->{target_cluster}: dry-run ({len(commands)} commands prepared)"
    elif overall_success:
        message = f"{action_type} {from_cluster}->{target_cluster}: move + ServiceExport swap OK"
    else:
        last = steps[-1]
        message = (
            f"{action_type} {from_cluster}->{target_cluster}: aborted at "
            f"'{last['step']}' ({last.get('message')})"
        )

    result.update(
        {
            "commands": commands,
            "steps": steps,
            "executed": executed_any,
            "success": overall_success,
            "duration_ms": round(total_ms, 3),
            "message": message,
        }
    )

    return result


def execute_scale_replicas(decision, action, metric_values, config) -> dict:
    result = base_result("SCALE_REPLICAS", decision)

    workload_id, workload_config = get_workload_config(decision, config)

    if not workload_id or not workload_config:
        return failed(result, f"Unsupported workload: {decision.get('workload')}")

    cluster = get_current_cluster(workload_id, metric_values)

    if not cluster:
        return failed(result, f"Could not determine current cluster ({workload_id}_current_cluster)")

    karmada_command = config.get("kubernetes", {}).get("karmada_command")

    if not karmada_command:
        return failed(result, "kubernetes.karmada_command is not configured")

    try:
        current_replicas = int(float(metric_values.get(f"{workload_id}_replica_count")))
    except (TypeError, ValueError):
        return failed(result, f"Missing or invalid {workload_id}_replica_count")

    if current_replicas < 1:
        return failed(result, f"Invalid replica_count={current_replicas}")

    max_replicas = int(float(workload_config.get("max_replicas", 1)))
    increment = int(action.get("increment", 1))
    target_replicas = min(current_replicas + increment, max_replicas)

    if target_replicas <= current_replicas:
        return failed(
            result,
            f"Already at max_replicas={max_replicas} (current={current_replicas})",
        )

    deployment = workload_config.get("deployment")
    namespace = get_namespace(workload_config, config)

    result.update(
        {
            "cluster": cluster,
            "deployment": deployment,
            "replicas_before": current_replicas,
            "replicas_target": target_replicas,
        }
    )

    # Igual que RESTART/ISOLATE/SET_POD_LIMITS: el scale se aplica sobre el TEMPLATE
    # del control plane (k-karmada) y Karmada lo propaga al cluster miembro; aplicarlo
    # sobre el miembro lo revierte el execution controller. 'cluster' se conserva solo
    # para trazabilidad (donde vive el workload ahora).
    command = (
        f"{karmada_command} -n {namespace} scale deployment/{deployment} "
        f"--replicas={target_replicas}"
    )

    return run_action_command(result, command, config)


def execute_set_pod_limits(decision, action, metric_values, config) -> dict:
    """
    C. Capacity adaptation (escalado VERTICAL, scope workload): sube los límites
    del deployment hasta su target de config:
        k-karmada -n <ns> set resources deployment/<dep> --limits=cpu=...,memory=...
        (sobre el control plane de Karmada; se propaga al cluster miembro)

    Si HAY un eje saturado (>0.85) por debajo de su target se sube SOLO ese; si NINGUNO
    está saturado (avería de QoS/latencia/energía: no hay eje al que atribuirla) se suben
    TODOS los que tengan margen. Ver el comentario extenso más abajo: hasta el 2026-07-28
    el segundo caso no existía y truncaba la escalera entera.
    """

    result = base_result("SET_POD_LIMITS", decision)

    workload_id, workload_config = get_workload_config(decision, config)

    if not workload_id or not workload_config:
        return failed(result, f"Unsupported workload: {decision.get('workload')}")

    cluster_id = get_current_cluster(workload_id, metric_values)

    if not cluster_id:
        return failed(result, f"Could not determine current cluster ({workload_id}_current_cluster)")

    karmada_command = config.get("kubernetes", {}).get("karmada_command")

    if not karmada_command:
        return failed(result, "kubernetes.karmada_command is not configured")

    def num(value):
        try:
            return float(value)
        except (TypeError, ValueError):
            return 0.0

    deployment = workload_config.get("deployment")
    namespace = get_namespace(workload_config, config)

    cpu_ratio = num(metric_values.get(f"{workload_id}_pod_cpu_usage_ratio"))
    mem_ratio = num(metric_values.get(f"{workload_id}_pod_memory_usage_ratio"))
    cpu_limit = num(metric_values.get(f"{workload_id}_pod_cpu_limit_mcores"))
    mem_limit = num(metric_values.get(f"{workload_id}_pod_memory_limit_mib"))
    cpu_target = num(workload_config.get("cpu_limit_target", 0))
    mem_target = num(workload_config.get("memory_limit_target", 0))

    # Qué eje(s) subir. Dos casos, y la diferencia es si HAY diagnóstico de eje:
    #
    # 1) Algún eje SATURADO (>0.85) y por debajo de su target -> se sube SOLO ese
    #    (quirúrgico: no dar más memoria a un workload con problema de CPU).
    # 2) NINGÚN eje saturado -> la avería no es de recursos (QoS, latencia, energía) y no
    #    hay eje al que atribuirla, así que se suben TODOS los que tengan margen. Es lo
    #    que declara el objetivo de C01 en rules.yaml ("se suben los límites hasta el
    #    target de config") y lo que su condición de disparo ya prometía.
    #
    # ANTES (hasta 2026-07-28) solo existía el caso 1: sin eje saturado la acción
    # devolvía "No saturated axis below its target to raise" y NO cambiaba nada. Como el
    # límite no llegaba a su target, C02 nunca veía "vertical agotado" y D01 nunca veía
    # ni límite en tope ni réplicas al máximo: la escalera se TRUNCABA en el reinicio
    # para cualquier avería que no fuese de CPU/memoria. Medido en los logs: 290 no-ops
    # (193 en un solo día) y, como una acción fallida no marca cooldown, se reintentaba
    # cada ciclo de 10 s. El caso 1 se conserva intacto a propósito, para que s3 (CPU) y
    # s4 (memoria) se comporten igual que en las campañas ya medidas.
    # CAMBIADO EL 2026-08-18: se suben SIEMPRE todos los ejes por debajo de su objetivo.
    #
    # Antes se distinguian dos casos: con un eje saturado (>0.85) se subia SOLO ese —quirurgico,
    # no dar memoria a un problema de CPU— y sin eje saturado se subian todos. El caso quirurgico
    # deja el OTRO eje por debajo de su objetivo, y la 4a condicion de C01 es precisamente
    # "algun limite < su objetivo": o sea que la regla SIGUE siendo elegible y vuelve a disparar
    # al expirar el cooldown. Resultado: DOS `SET_POD_LIMITS` seguidos para un solo peldano
    # vertical. Medido dos veces, las dos en el pilar de CPU (17-ago 15:16->15:18 y 18-ago
    # 13:37->13:39, 100 s de diferencia en ambos casos, que es justo el cooldown).
    #
    # Y encadenaba el segundo defecto: ese segundo C01 caia en el MISMO ciclo que el C02 que ya
    # era elegible (el primer C01 habia puesto un eje en su objetivo), o sea dos peldanos en un
    # latido.
    #
    # Con esto, tras un C01 los dos ejes estan en su tope, la condicion se vuelve falsa y C01 NO
    # PUEDE disparar dos veces. El peldano vertical queda definido como "los limites quedan en su
    # objetivo", que es mas simple de declarar y de medir. Se pierde precision (un problema de
    # memoria tambien se lleva CPU que no necesita) y se gana que la escalera no se atasque: es el
    # mismo criterio que ya resolvio los 290 no-ops de C01 en bucle del 2026-07-28.
    #
    # El eje saturado se sigue registrando para saber POR QUE actuo, pero ya no decide QUE sube.
    saturados = []
    if cpu_ratio > 0.85 and cpu_limit < cpu_target:
        saturados.append("cpu")
    if mem_ratio > 0.85 and mem_limit < mem_target:
        saturados.append("memory")

    limits = []
    if cpu_limit < cpu_target:
        limits.append(f"cpu={int(cpu_target)}m")
    if mem_limit < mem_target:
        limits.append(f"memory={int(mem_target)}Mi")

    # Ahora la acción hace la MISMA pregunta que la 4a condición de C01
    # ("pod_cpu_limit_mcores < cpu_limit_target OR pod_memory_limit_mib < memory_limit_target"),
    # así que este fallo es inalcanzable si la regla disparó: queda como red de seguridad.
    if not limits:
        return failed(result, "No axis below its target to raise (vertical ya agotado)")

    limits_arg = ",".join(limits)
    # Igual que RESTART/ISOLATE: el set resources se aplica sobre el TEMPLATE del
    # control plane (k-karmada) y Karmada lo propaga al miembro; aplicarlo sobre el
    # cluster miembro lo revierte el execution controller. 'cluster_id' se conserva
    # solo para trazabilidad (donde vive el workload ahora).
    command = (
        f"{karmada_command} -n {namespace} set resources deployment/{deployment} "
        f"--limits={limits_arg}"
    )

    result.update({"cluster": cluster_id, "deployment": deployment, "limits": limits_arg})
    return run_action_command(result, command, config)


def execute_isolate_workload(decision, action, metric_values, config) -> dict:
    result = base_result("ISOLATE_WORKLOAD", decision)

    workload_id, workload_config = get_workload_config(decision, config)

    if not workload_id or not workload_config:
        return failed(result, f"Unsupported workload: {decision.get('workload')}")

    cluster = get_current_cluster(workload_id, metric_values)

    if not cluster:
        return failed(result, f"Could not determine current cluster ({workload_id}_current_cluster)")

    karmada_command = config.get("kubernetes", {}).get("karmada_command")

    if not karmada_command:
        return failed(result, "kubernetes.karmada_command is not configured")

    deployment = workload_config.get("deployment")
    namespace = get_namespace(workload_config, config)

    result.update({"cluster": cluster, "deployment": deployment})

    # Igual que RESTART_WORKLOAD: en Karmada el scale debe aplicarse sobre el TEMPLATE
    # del control plane (k-karmada); escalar a 0 sobre el cluster miembro lo revierte
    # el execution controller y la contencion NO se mantiene (los pods vuelven).
    # 'cluster' se conserva solo para trazabilidad (donde vive el workload ahora).
    command = f"{karmada_command} -n {namespace} scale deployment/{deployment} --replicas=0"

    return run_action_command(result, command, config)


# ============================================================
# Dispatch + blocking
# ============================================================

ACTUATOR_EXECUTORS = {
    "RESTART_WORKLOAD": execute_restart_workload,
    "SCALE_REPLICAS": execute_scale_replicas,
    "SET_POD_LIMITS": execute_set_pod_limits,
    "ISOLATE_WORKLOAD": execute_isolate_workload,
}


def collect_blocks(decisions: list[dict]) -> dict:
    """
    Pasada 0: BLOCK_ACTUATION, BLOCK_NON_RELIEF_ACTIONS y LOCK_POLICY de todas las
    decisiones.
    """

    blocks = {
        "global_block": False,
        "blocked_clusters": set(),
        # Clusters bajo presion ACTIVA de swap (A04). Solo pasan las acciones que los
        # DESCARGAN; la allow-list la declara la propia regla.
        "relief_only_clusters": set(),
        # Allow-list POR CLUSTER. Antes era un `set()` unico y global, y eso rompia la
        # semantica contextual: si fog solo permitiese MOVE y cloud solo ISOLATE, la union
        # habria permitido las dos en los dos clusters. Hoy A04 es la unica regla que emite
        # BLOCK_NON_RELIEF_ACTIONS y declara la misma lista para todos, asi que el defecto no
        # se manifestaba — pero el ejecutor tiene que ser correcto, no correcto por casualidad.
        "relief_allowed_actions_by_cluster": {},
        "locked_workloads": set(),
        "restart_blocked_workloads": set(),
        # Workloads con una accion ACTUADORA ya ejecutada EN ESTE CICLO. El cooldown de
        # remediacion se calcula como metrica derivada al tomar la foto, o sea ANTES de ejecutar
        # nada: si dos reglas de la escalera casan en el mismo latido, las dos leen "no he actuado
        # hace poco" y las dos actuan. Medido el 2026-08-18 en el ciclo #56 de
        # `s7c-20260818-133007`: SET_POD_LIMITS a las 13:39:00.897 y SCALE_REPLICAS a las
        # 13:39:01.915, un segundo despues, sin darle al primero ocasion de hacer efecto.
        #
        # Esto no es un mecanismo nuevo: es que la regla de los 90 s por fin se evalua con
        # informacion fresca. Es POR WORKLOAD, igual que `actuation_recent`, para no bloquear una
        # accion legitima sobre el OTRO workload en el mismo ciclo (paso el 18-ago: el cliente
        # necesitaba un reinicio mientras el target estaba en plena escalera).
        #
        # Vive solo dentro del ciclo: entre ciclos la verdad sigue siendo `actions.jsonl`, asi que
        # el controller sigue siendo stateless y puede morir y reanudar (escenarios s12).
        "actuated_workloads": set(),
        "reasons": [],
    }

    for decision in decisions:
        for action in decision.get("actions", []):
            action_type = action.get("type")

            if action_type == "BLOCK_ACTUATION":
                scope = action.get("scope", "cluster" if decision.get("cluster_id") else "global")

                if scope == "global" or not decision.get("cluster_id"):
                    blocks["global_block"] = True
                else:
                    blocks["blocked_clusters"].add(decision["cluster_id"])

                blocks["reasons"].append(
                    f"{decision.get('rule_id')}: {action.get('reason', 'actuation blocked')}"
                )

            if action_type == "BLOCK_NON_RELIEF_ACTIONS" and decision.get("cluster_id"):
                cluster_id = decision["cluster_id"]
                blocks["relief_only_clusters"].add(cluster_id)

                # INTERSECCION, no union: si dos guardrails restringen el mismo cluster, una
                # accion solo pasa si TODOS la permiten. Un guardrail nunca puede ampliar los
                # permisos que otro ya ha recortado.
                permitidas = set(action.get("allowed_actions") or [])
                previas = blocks["relief_allowed_actions_by_cluster"].get(cluster_id)
                blocks["relief_allowed_actions_by_cluster"][cluster_id] = (
                    permitidas if previas is None else (previas & permitidas)
                )

                blocks["reasons"].append(
                    f"{decision.get('rule_id')}: relief-only on {cluster_id} "
                    f"(allowed: {', '.join(sorted(permitidas)) or 'none'})"
                )

            if action_type == "LOCK_POLICY_TEMPORARILY" and decision.get("workload_id"):
                blocks["locked_workloads"].add(decision["workload_id"])
                blocks["reasons"].append(
                    f"{decision.get('rule_id')}: MOVE locked for {decision.get('workload_id')}"
                )

            if action_type == "BLOCK_RESTART" and decision.get("workload_id"):
                blocks["restart_blocked_workloads"].add(decision["workload_id"])
                blocks["reasons"].append(
                    f"{decision.get('rule_id')}: RESTART suppressed for {decision.get('workload_id')} (connectivity fault)"
                )

    return blocks


def get_action_target_clusters(action_type, decision, action, metric_values) -> list[str]:
    """
    Clusters sobre los que actuaría la acción (para comprobar bloqueos).
    """

    workload_id = decision.get("workload_id")

    clusters = []

    if workload_id:
        # SET_POD_LIMITS es workload-scoped (cluster_id=None): actúa sobre el pod
        # en su cluster ACTUAL. Se resuelve igual que las demás actuadoras de
        # workload para que un BLOCK_ACTUATION de cluster (A01/A02) lo alcance.
        current = metric_values.get(f"{workload_id}_current_cluster")
        if current:
            clusters.append(current)

        if action_type in PLACEMENT_ACTIONS:
            target_ref = action.get("target_cluster_ref", "candidate_cluster")
            target = metric_values.get(f"{workload_id}_{target_ref}")
            if target:
                clusters.append(target)

    return clusters


def get_placement_destination(decision, action, metric_values) -> str | None:
    """
    Cluster DESTINO de una accion de placement (MOVE/ROLLBACK): la metrica
    indicada por target_cluster_ref (candidate_cluster / energy_candidate_cluster /
    cost_candidate_cluster / previous_cluster). Es lo que mira BLOCK_NON_RELIEF_ACTIONS para
    frenar la llegada de carga a un cluster que ya no puede con la suya.
    """

    workload_id = decision.get("workload_id")

    if not workload_id:
        return None

    target_ref = action.get("target_cluster_ref", "candidate_cluster")
    return metric_values.get(f"{workload_id}_{target_ref}")


def cluster_reachable(cluster: str, config: dict) -> bool:
    """Sonda SÍNCRONA de liveness de la API de un cluster miembro: True si responde, False si
    es INALCANZABLE (nodo/cluster caído o particionado). Cierra el hueco de ~1 ciclo en que los
    guardrails A (up==0) aún no han enganchado -> evita actuar (RESTART/MOVE/...) sobre un
    cluster caído (s7, 2026-07-24). Fail-open si no hay comando para el cluster (p. ej.
    management) o si la sonda no puede ni ejecutarse (error de config): es un extra sobre
    BLOCK_ACTUATION, no debe romper la remediación normal. Un timeout SÍ cuenta como
    inalcanzable (kubectl colgado contra una API caída/particionada)."""
    cmd_prefix = (config.get("kubernetes", {}).get("cluster_commands", {}) or {}).get(cluster)
    if not cmd_prefix:
        return True

    execution_config = config.get("execution", {}) or {}
    try:
        timeout = float(execution_config.get("reachability_timeout_seconds", 3))
        if timeout <= 0:
            raise ValueError
    except (TypeError, ValueError):
        timeout = 3.0

    timeout_arg = f"{timeout:g}s"
    probe = f"{cmd_prefix} get --raw=/livez --request-timeout={timeout_arg}"
    shell = execution_config.get("command_shell", ["bash", "-c"])
    try:
        r = subprocess.run([*shell, probe], capture_output=True, text=True, timeout=timeout + 3)
        return r.returncode == 0
    except subprocess.TimeoutExpired:
        return False
    except Exception:
        return True


def check_blocked(action_type, decision, action, metric_values, blocks, actions_catalog, config) -> str | None:
    """
    Devuelve el motivo de bloqueo si la acción no debe ejecutarse.
    """

    action_def = (actions_catalog or {}).get(action_type, {})

    if not action_def.get("changes_system", False):
        return None

    # PACING de la escalera: cooldown de remediación (per-workload). Tras cualquier
    # acción actuadora esperamos a ver su efecto antes de lanzar otra -> evita la
    # sobre-escalada restart->C01->C02->...->isolate en ~2 min (s4 a/b/c, 2026-07-22).
    wl = decision.get("workload_id")
    if wl:
        # (a) la accion que se acaba de ejecutar en ESTE ciclo, que la metrica derivada aun no ve
        if wl in (blocks.get("actuated_workloads") or set()):
            return "Blocked: cooldown de remediación (acción reciente; esperar a ver su efecto)"
        # (b) el log de los ultimos `remediation_cooldown_seconds`
        recent = metric_values.get(f"{wl}_actuation_recent")
        try:
            if recent is not None and float(recent) >= 1:
                return "Blocked: cooldown de remediación (acción reciente; esperar a ver su efecto)"
        except (TypeError, ValueError):
            pass

    if blocks["global_block"]:
        return "Blocked: global BLOCK_ACTUATION active (unreliable metrics or infrastructure fault)"

    targets = get_action_target_clusters(action_type, decision, action, metric_values)
    blocked_targets = [c for c in targets if c in blocks["blocked_clusters"]]

    if blocked_targets:
        return f"Blocked: BLOCK_ACTUATION active for cluster(s) {blocked_targets}"

    # BLOCK_NON_RELIEF_ACTIONS (A04, presion ACTIVA de swap): allow-list por cluster.
    #
    # Va DESPUES de BLOCK_ACTUATION a proposito: un bloqueo TOTAL tiene prioridad absoluta y
    # esta puerta no puede saltarselo. Aqui solo llegan acciones que A01/A02/A03 ya dejaron
    # pasar.
    #
    # Semantica, con el cluster presionado = P:
    #   · workload en P  -> solo pasan las acciones de la allow-list DE P (A04: MOVE e ISOLATE).
    #                       RESTART, SET_POD_LIMITS, SCALE_REPLICAS y ROLLBACK se bloquean.
    #   · destino en P   -> se bloquea aunque la accion este en la allow-list: llegar a un
    #                       nodo que trashea le anade carga, no se la quita.
    #   · origen y destino en P -> se bloquea por la regla del destino.
    #
    # La allow-list se consulta SOLO la del cluster de ORIGEN. Nunca se unen los permisos de
    # varios clusters: lo que cloud permita no puede autorizar nada en fog.
    #
    # Un MOVE de SALIDA hacia un destino sano es el unico placement que alivia, y por eso es
    # el unico que pasa. El destino ya lo validan mas abajo la puerta de alcanzabilidad y,
    # antes, el bloqueo por `blocked_clusters` de A01/A02/A03.
    relief_only = blocks.get("relief_only_clusters") or set()

    if relief_only:
        por_cluster = blocks.get("relief_allowed_actions_by_cluster") or {}
        destino = (get_placement_destination(decision, action, metric_values)
                   if action_type in PLACEMENT_ACTIONS else None)
        origen = get_current_cluster(decision.get("workload_id"), metric_values)
        # FAIL-CLOSED: un cluster restringido sin allow-list utilizable no permite nada.
        permitidas = por_cluster.get(origen) or set()

        # (1) el DESTINO esta presionado: nunca, ni siquiera para una accion de alivio.
        if destino and destino in relief_only:
            return (
                f"Blocked: BLOCK_NON_RELIEF_ACTIONS active, destination '{destino}' under "
                "active swap pressure (inbound load would worsen it)"
            )

        # (2) el workload vive en un cluster presionado: solo la allow-list.
        if origen in relief_only and action_type not in permitidas:
            return (
                f"Blocked: BLOCK_NON_RELIEF_ACTIONS active on '{origen}' (active swap "
                f"pressure): '{action_type}' does not relieve the cluster; only "
                f"{', '.join(sorted(permitidas)) or 'no action'} may proceed"
            )

    # BLOCK_RESTART (E. Multi-cluster connectivity): si el fallo se diagnostica
    # como conectividad/service-discovery (pod sano y alcanzable por IP),
    # reiniciar la app no ayuda -> se suprime el RESTART de ese workload.
    if action_type == "RESTART_WORKLOAD" and decision.get("workload_id") in blocks.get("restart_blocked_workloads", set()):
        return "Blocked: BLOCK_RESTART active for this workload (connectivity/service-discovery fault, restart would not help)"

    # El lock de oscilaciones solo afecta a MOVE: el rollback es el propio
    # mecanismo de estabilidad y debe poder ejecutarse.
    if action_type == "MOVE_WORKLOAD" and decision.get("workload_id") in blocks["locked_workloads"]:
        return "Blocked: LOCK_POLICY_TEMPORARILY active for this workload (oscillation guard)"

    # Salvaguarda de alcanzabilidad (s7): NO actuar sobre un cluster INALCANZABLE (nodo/cluster
    # caído o particionado). Los guardrails A (up==0) tardan ~1 ciclo en enganchar; en ese hueco
    # un RESTART se colaba a un cluster muerto (fútil). Sonda SÍNCRONA de la API del miembro;
    # última puerta -> solo corre cuando la acción, por lo demás, iba a ejecutarse.
    for target_cluster in targets:
        if not cluster_reachable(target_cluster, config):
            return (f"Blocked: target cluster '{target_cluster}' unreachable "
                    "(down/partitioned; actuation would be futile)")

    return None


def execute_action(decision, action, metric_values, config, blocks, actions_catalog) -> dict:
    action_type = action.get("type")

    if action_type == "ALERT_ONLY":
        return execute_alert_only(decision, action, config)

    if action_type == "BLOCK_ACTUATION":
        return execute_block_actuation(decision, action, blocks)

    if action_type == "LOCK_POLICY_TEMPORARILY":
        return execute_lock_policy(decision, action)

    if action_type == "BLOCK_NON_RELIEF_ACTIONS":
        return execute_block_non_relief(decision, action, blocks)

    if action_type == "BLOCK_RESTART":
        return execute_block_restart(decision, action)

    blocked_reason = check_blocked(action_type, decision, action, metric_values, blocks, actions_catalog, config)

    if blocked_reason:
        result = base_result(action_type, decision)
        result["blocked"] = True
        result["message"] = blocked_reason
        return result

    if action_type in PLACEMENT_ACTIONS:
        return execute_move_workload(decision, action, metric_values, config, action_type=action_type)

    executor = ACTUATOR_EXECUTORS.get(action_type)

    if executor:
        return executor(decision, action, metric_values, config)

    return failed(base_result(action_type, decision), f"Unsupported action type: {action_type}")


def execute_decisions(
    decisions: list[dict],
    metric_values: dict,
    config: dict,
    actions_catalog: dict | None = None,
) -> list[dict]:
    """
    Ejecuta todas las acciones de todas las decisiones del ciclo.

    actions_catalog: bloque `actions` de actions.yaml (changes_system flags).
    """

    results = []

    actions_dir = resolve_log_dir(config, "actions_dir", "logs/actions")

    blocks = collect_blocks(decisions)

    # Dedup de reinicios: varias reglas de B (QoS / CPU-RAM / energía) pueden
    # pedir RESTART del mismo pod en el mismo ciclo. Se ejecuta solo el primero;
    # los siguientes quedan registrados como deduped (no se reinicia 3 veces).
    restarted_workloads: set = set()

    for decision_index, decision in enumerate(decisions):
        for action in decision.get("actions", []):
            action_type = action.get("type")
            workload_id = decision.get("workload_id")

            if action_type == "RESTART_WORKLOAD" and workload_id in restarted_workloads:
                result = base_result(action_type, decision)
                result["executed"] = False
                result["deduped"] = True
                result["message"] = "Deduped: workload already restarted this cycle"
            else:
                result = execute_action(
                    decision=decision,
                    action=action,
                    metric_values=metric_values,
                    config=config,
                    blocks=blocks,
                    actions_catalog=actions_catalog,
                )

                if (
                    action_type == "RESTART_WORKLOAD"
                    and result.get("executed")
                    and not result.get("blocked")
                ):
                    restarted_workloads.add(workload_id)

                # Un peldano ejecutado arranca el cooldown AQUI, no en el ciclo siguiente.
                # La lista es la misma que cuenta `actuation_recent` (derived_metrics), para que
                # las dos mitades de la guarda midan lo mismo.
                if (
                    workload_id
                    and action_type in ACTUATOR_ACTION_TYPES
                    and result.get("executed")
                    and not result.get("blocked")
                ):
                    blocks["actuated_workloads"].add(workload_id)

            result["decision_index"] = decision_index
            result["rule_id"] = decision.get("rule_id")
            result["family"] = decision.get("family")
            result["decision"] = decision.get("decision")

            event = {
                "timestamp": now_iso(),
                "rule_id": decision.get("rule_id"),
                "workload_id": decision.get("workload_id"),
                "workload": decision.get("workload"),
                "cluster_id": decision.get("cluster_id"),
                "action": action,
                "result": result,
                "evidence": matched_evidence(decision),
            }

            append_jsonl(day_log_path(actions_dir, event["timestamp"]), event)
            results.append(result)

    return results


# ============================================================
# Printing
# ============================================================

def print_action_results(results: list[dict]) -> None:
    print()
    print("=" * 150)
    print("P0 controller - Action execution")
    print("=" * 150)

    if not results:
        print("No actions to execute.")
        print("=" * 150)
        return

    for idx, result in enumerate(results, start=1):
        print(f"Action #{idx}")
        print(f"  Type:        {result.get('action_type')}")
        print(f"  Rule ID:     {result.get('rule_id')}")
        print(f"  Workload ID: {result.get('workload_id')}")
        print(f"  Cluster:     {result.get('cluster') or result.get('cluster_id')}")
        print(f"  Executed:    {result.get('executed')}")
        print(f"  Success:     {result.get('success')}")

        if result.get("blocked"):
            print(f"  Blocked:     True")

        print(f"  Duration ms: {result.get('duration_ms')}")
        print(f"  Message:     {result.get('message')}")

        if result.get("from_cluster") or result.get("to_cluster"):
            print(f"  Move:        {result.get('from_cluster')} -> {result.get('to_cluster')}")

        if result.get("command"):
            print(f"  Command:     {result.get('command')}")

        if result.get("commands"):
            for command in result["commands"]:
                print(f"  Command:     {command}")

        if result.get("stdout"):
            print("  STDOUT:")
            print(result.get("stdout"))

        if result.get("stderr"):
            print("  STDERR:")
            print(result.get("stderr"))

        print("-" * 150)

    print("=" * 150)
