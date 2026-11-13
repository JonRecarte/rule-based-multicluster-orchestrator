"""
Derived metrics del P0 controller.

Métricas que no salen directamente de una query PromQL, sino que el
controller calcula a partir del snapshot, de config.yaml o de los logs
de acciones. Mantienen el mismo formato de fila que prometheus_data.

Grupos:
1. Request loss        -> error_rate + timeout_rate por workload.
2. Observabilidad      -> metrics_available (A. Suspender decisiones por
                          métricas no fiables). Integridad GLOBAL del snapshot.
3. Contexto placement  -> métricas del cluster actual y del candidato
                          next_tier por workload (D. QoS-aware placement)
                          y candidato energético (H. Energy-aware).
3a. Observabilidad     -> <workload>_placement_metrics_available: integridad
    contextual            CONTEXTUAL del movimiento origen->candidato. Solo mira
                          esos dos clusters, para que la caída de un tercero
                          ajeno no vete D01.
4. Estabilidad         -> reconfiguraciones recientes, cooldown y último
                          movimiento, derivadas de logs/actions/ (rotado por día) de
                          forma stateless (C. Evitar oscilaciones,
                          F. Rollback placement).
5. Capacidad           -> max_replicas por workload desde config.yaml.

El controller es stateless: no usa state/ ni memoria entre ejecuciones.
La única fuente histórica es el log de acciones, que ya existe por
trazabilidad experimental.
"""

import json
import os
from datetime import datetime, timedelta, timezone
from pathlib import Path

import socket

import requests


BASE_DIR = Path(__file__).resolve().parent

PLACEMENT_ACTIONS = ["MOVE_WORKLOAD", "ROLLBACK_PLACEMENT"]

# Plazo de la sonda directa por IP. **Tiene que ser el MISMO que el de cloudprober**
# (`timeout_msec: 800` en el ConfigMap de p0-measurement), y esto es la otra mitad del
# arreglo del discriminador de E01 — medida el 2026-08-17, en un run donde E01 seguía
# disparando 14 veces y bloqueando 6 reinicios YA CON 5 MUESTRAS:
#
#   cloudprober (camino por nombre) daba por fallida una petición a los  800 ms
#   la sonda directa la daba por buena hasta los                        1500 ms
#
# Con la CPU asfixiada `/health` responde ENTRE esos dos números, así que cloudprober
# contaba fallo y el controller contaba éxito, cinco veces seguidas. Igualar el número de
# muestras hizo comparables los ESTADÍSTICOS; igualar el plazo hace comparable la VARA.
# Sin las dos cosas, E01 sigue confundiendo una app lenta con un camino roto.
#
# Para s9 (DNS roto, app sana) es indiferente: `/health` responde en 2-5 ms, dos órdenes
# de magnitud por debajo, así que el verdadero positivo se conserva.
# De paso abarata el peor caso del ciclo: con salida temprana, un timeout por workload
# cuesta 0,8 s en vez de 1,5 s.
# Lo aporta execution.direct_probe_timeout_seconds; esto es el valor si falta la clave.
DIRECT_PROBE_TIMEOUT_SECONDS = 0.8

# Nº de muestras de la sonda directa. Lo aporta execution.direct_probe_samples; esto
# es el valor si falta la clave. **1 reproduce exactamente el comportamiento anterior
# al 2026-08-17**, así que el A/B del discriminador es un cambio de config, no de código.
#
# POR QUÉ NO 1 (medido, no supuesto). E01 compara dos caminos para decidir si lo roto
# es la app o el camino hasta ella. El camino por nombre se mide con `rate[1m]` sobre
# cientos de peticiones —da un PORCENTAJE—; el directo se medía con UNA petición —da un
# sí/no—. Una muestra no puede medir un porcentaje, así que la comparación no informaba:
# en las 1.833 alertas E01 registradas de todas las campañas la sonda de una muestra dijo
# "sí" 1.833 veces. No discriminaba mal: era una constante.
#
# Con una app que contesta a una fracción `s` de las peticiones, la probabilidad de que
# E01 la confunda con un camino roto es s**K:
#
#     s (éxito por petición)   K=1     K=3      K=5
#     0,30  (s7_b, CPU asfixiada, medido)   30 %    2,7 %    0,24 %
#     0,80  (degradación leve)              80 %     51 %      33 %
#     1,00  (DNS roto, app sana: s9)       100 %    100 %     100 %
#
# K=5 mata el falso positivo medido y deja intacto el verdadero, que es el caso para el
# que E01 existe. Coste: pod sano ~5x5 ms; pod que no contesta, IGUAL que antes porque se
# sale al primer fallo; pod degradado que sí contesta (latencia ~200 ms), hasta ~1 s.
DIRECT_PROBE_SAMPLES = 5


# ============================================================
# Helpers
# ============================================================

def make_row(
    metric_name: str,
    value,
    metric_type: str,
    description: str,
    workload_id: str | None = None,
    cluster_id: str | None = None,
    status: str = "OK_DERIVED",
) -> dict:
    return {
        "metric": metric_name,
        "source": "controller",
        "type": metric_type,
        "collection": "derived",
        "query": None,
        "value": value,
        "status": status,
        "error": None,
        "description": description,
        "workload_id": workload_id,
        "cluster_id": cluster_id,
        "template_name": None,
        "template_scope": "derived",
    }


def get_enabled_workloads(config: dict) -> dict:
    return {
        workload_id: workload_def
        for workload_id, workload_def in config.get("workloads", {}).items()
        if workload_def.get("enabled", True)
    }


def get_enabled_clusters(config: dict) -> dict:
    return {
        cluster_id: cluster_def
        for cluster_id, cluster_def in config.get("clusters", {}).items()
        if cluster_def.get("enabled", True)
    }


def as_float(value, default: float = 0.0) -> float:
    try:
        return float(value)
    except (TypeError, ValueError):
        return default


def next_tier(current_cluster: str, config: dict) -> str:
    """
    next_tier(edge)=fog, next_tier(fog)=cloud, next_tier(cloud)="" (no hay).
    La jerarquía viene de config.yaml -> placement.tiers.
    """

    tiers = config.get("placement", {}).get("tiers", ["edge", "fog", "cloud"])

    if current_cluster not in tiers:
        return ""

    index = tiers.index(current_cluster)

    if index + 1 >= len(tiers):
        return ""

    return tiers[index + 1]


# ============================================================
# 1. Request loss
# ============================================================

def calculate_request_loss_metrics(metric_values: dict, config: dict) -> list[dict]:
    """
    <workload>_request_loss_rate     = error_rate + timeout_rate
    <workload>_request_loss_per_min  = failures_per_min + timeouts_per_min
    """

    rows = []

    for workload_id in get_enabled_workloads(config):
        error_rate = as_float(metric_values.get(f"{workload_id}_error_rate"))
        timeout_rate = as_float(metric_values.get(f"{workload_id}_timeout_rate"))
        failures_per_min = as_float(metric_values.get(f"{workload_id}_failures_per_min"))
        timeouts_per_min = as_float(metric_values.get(f"{workload_id}_timeouts_per_min"))

        rows.append(
            make_row(
                f"{workload_id}_request_loss_rate",
                error_rate + timeout_rate,
                "percent",
                f"{workload_id}_error_rate + {workload_id}_timeout_rate",
                workload_id=workload_id,
            )
        )
        rows.append(
            make_row(
                f"{workload_id}_request_loss_per_min",
                failures_per_min + timeouts_per_min,
                "requests_per_minute",
                f"{workload_id}_failures_per_min + {workload_id}_timeouts_per_min",
                workload_id=workload_id,
            )
        )

    return rows


# ============================================================
# 2. Observabilidad (A. Suspender decisiones por métricas no fiables)
# ============================================================

# Estados de fila que cuentan como DATO VALIDO. Es la misma lista que usa
# `rows_to_metric_values()`; se nombra aqui para que la disponibilidad de A04 no dependa de
# importarla y crear una dependencia circular.
ESTADOS_CON_DATO = ("OK", "OK_OVERRIDDEN", "OK_DERIVED")

# Las ocho metricas fisicas que A04_active_swap_pressure necesita para decidir. Si falta una
# sola, A04 no puede afirmar nada sobre ese cluster.
METRICAS_A04 = (
    "swap_total_mb",
    "swap_used_mb",
    "swap_used_percent",
    "swap_in_pages_s",
    "swap_out_pages_s",
    "cpu_system_percent",
    "memory_psi_some_percent",
    "memory_psi_full_percent",
)


def calculate_a04_metrics_availability(rows: list[dict], config: dict) -> list[dict]:
    """<cluster>_a04_metrics_available: 1 si las ocho metricas de A04 de ESE cluster tienen dato.

    Es CONTEXTUAL POR CLUSTER a proposito. La alternativa —una sola disponibilidad global, como
    `metrics_available`— ya se demostro dañina: D01 la usaba y la caida de `edge` volvia
    MOVE indisparable en toda la flota (7-sep-2026, campana de s6_f). Aqui la caida de edge
    solo pone a 0 `edge_a04_metrics_available`; fog y cloud siguen decidiendo.

    Fail-closed: NO_DATA, ERROR o metrica ausente cuentan como NO disponible. Estas metricas no
    llevan `default_if_missing` justamente para eso: un 0 fantasma en una senial de presion
    haria creer a A04 que el nodo respira cuando no se ha podido medir.

    No calcula ninguna metrica fisica: swap, CPU de sistema y PSI vienen de Prometheus. Tampoco
    combina las condiciones de thrashing — esa combinacion vive explicita en `rules.yaml` para
    que sea auditable regla a regla.
    """

    estado_por_metrica = {row["metric"]: row["status"] for row in rows}
    filas = []

    for cluster_id in get_enabled_clusters(config):
        faltan = [
            plantilla for plantilla in METRICAS_A04
            if estado_por_metrica.get(f"{cluster_id}_{plantilla}") not in ESTADOS_CON_DATO
        ]

        disponible = 0 if faltan else 1
        detalle = (f"All {len(METRICAS_A04)} A04 swap-pressure metrics available for "
                   f"{cluster_id}" if disponible else
                   f"Missing/invalid for {cluster_id}: {', '.join(faltan)}")

        filas.append(
            make_row(
                f"{cluster_id}_a04_metrics_available",
                disponible,
                "boolean",
                f"A04 swap-pressure metrics availability for {cluster_id}; "
                f"per-cluster on purpose (a failure elsewhere must not blind this one). "
                f"{detalle}",
                cluster_id=cluster_id,
            )
        )

    return filas


def calculate_observability_metrics(rows: list[dict]) -> list[dict]:
    """
    metrics_available  True si no hay métricas ERROR ni NO_DATA en el snapshot.
    """

    missing_count = sum(1 for row in rows if row["status"] == "NO_DATA")
    error_count = sum(1 for row in rows if row["status"] == "ERROR")

    return [
        make_row(
            "metrics_available",
            error_count == 0 and missing_count == 0,
            "boolean",
            "True if there are no ERROR or NO_DATA metrics.",
        ),
    ]


# ============================================================
# 3. Contexto de placement por workload
# ============================================================

def cluster_context_rows(
    workload_id: str,
    prefix: str,
    cluster_id: str,
    metric_values: dict,
    description: str,
) -> list[dict]:
    """
    Copia las métricas clave de un cluster a métricas relativas al workload:
      <workload>_<prefix>_cluster, <workload>_<prefix>_cpu_percent,
      <workload>_<prefix>_memory_available_mb, <workload>_<prefix>_disk_usage_percent,
      <workload>_<prefix>_node_ready, <workload>_<prefix>_power_watts

    Si cluster_id es "" (no hay candidato), emite valores neutros: las
    reglas deben usar la condición <prefix>_cluster != "" como puerta.

    Propagación NO_DATA: si HAY cluster pero la métrica base del cluster no está
    en metric_values (NO_DATA/ERROR en el snapshot), el contexto se emite también
    como NO_DATA (valor None) en vez de un 0 fantasma. Así una guarda "hay sitio"
    (p. ej. cpu < 70) no se satisface por falta de dato: la hoja evalúa FALSE.
    """

    def cluster_value(template: str, default=0):
        if not cluster_id:
            return default
        return metric_values.get(f"{cluster_id}_{template}", default)

    def numeric_context_row(template: str, metric_type: str):
        # NO_DATA solo cuando hay cluster real y la base falta; el caso
        # "sin candidato" (cluster_id == "") sigue emitiendo un neutro OK_DERIVED
        # gobernado por la puerta <prefix>_cluster != "" / node_ready.
        name = f"{workload_id}_{prefix}_{template}"
        desc = f"{template} of {prefix} cluster for {workload_id}"
        if cluster_id and f"{cluster_id}_{template}" not in metric_values:
            return make_row(name, None, metric_type, desc, workload_id=workload_id, status="NO_DATA")
        return make_row(name, as_float(cluster_value(template)), metric_type, desc, workload_id=workload_id)

    return [
        make_row(
            f"{workload_id}_{prefix}_cluster",
            cluster_id,
            "string",
            description,
            workload_id=workload_id,
        ),
        numeric_context_row("cpu_percent", "percent"),
        numeric_context_row("memory_available_mb", "MiB"),
        numeric_context_row("disk_usage_percent", "percent"),
        make_row(
            f"{workload_id}_{prefix}_node_ready",
            as_float(cluster_value("node_ready")),
            "boolean",
            f"node_ready of {prefix} cluster for {workload_id}",
            workload_id=workload_id,
        ),
        numeric_context_row("power_watts", "watts"),
    ]


def calculate_placement_context(metric_values: dict, config: dict) -> list[dict]:
    """
    Para cada workload:

    - current_cluster_*  métricas del cluster donde está desplegado.
    - candidate_*        métricas del next_tier (D. QoS-aware placement).
    - energy_candidate_* cluster habilitado con menor power_watts distinto
                         del actual (H. Energy-aware optimization), más
                         energy_saving_percent estimado.
    """

    rows = []
    clusters = get_enabled_clusters(config)

    for workload_id in get_enabled_workloads(config):
        current_cluster = metric_values.get(f"{workload_id}_current_cluster") or ""

        # --- Cluster actual ---
        rows.extend(
            cluster_context_rows(
                workload_id,
                "current_cluster",
                current_cluster if current_cluster in clusters else "",
                metric_values,
                f"Cluster metrics where {workload_id} is currently placed",
            )
        )

        # --- Candidato QoS: next_tier ---
        candidate = next_tier(current_cluster, config)

        if candidate not in clusters:
            candidate = ""

        rows.extend(
            cluster_context_rows(
                workload_id,
                "candidate",
                candidate,
                metric_values,
                f"next_tier({current_cluster}) candidate for {workload_id}",
            )
        )

        # --- Candidato energético: cluster con menor power_watts ---
        current_power = as_float(metric_values.get(f"{current_cluster}_power_watts"))

        energy_candidate = ""
        energy_candidate_power = 0.0

        # ELEGIBILIDAD (2026-08-24): se elige el de menor potencia ENTRE LOS QUE PUEDEN ALOJAR
        # el workload. Antes no se comprobaba, y en este testbed el de menor potencia es SIEMPRE
        # `edge` (100 % del tiempo en 24 h, 393 MiB libres), que luego falla la puerta que H01
        # exige del candidato (`> 512 MiB`): la regla elegia un candidato invalido y se autovetaba,
        # asi que no podia disparar NUNCA. Los umbrales vienen de `placement` en config.yaml, no
        # del codigo, para no duplicar politica. Solo afecta al candidato ENERGETICO.
        placement = config.get("placement", {}) or {}
        min_mem = as_float(placement.get("candidate_min_memory_available_mb", 0))
        max_cpu = as_float(placement.get("candidate_max_cpu_percent", 100), 100)

        for cluster_id in clusters:
            if cluster_id == current_cluster:
                continue

            power = as_float(metric_values.get(f"{cluster_id}_power_watts"))

            if power <= 0:
                continue

            # Un cluster que no puede alojarlo no es un candidato. NO_DATA se trata como NO
            # elegible (fail-closed, mismo criterio que el porton del destino del arnes).
            mem = metric_values.get(f"{cluster_id}_memory_available_mb")
            cpu = metric_values.get(f"{cluster_id}_cpu_percent")

            if min_mem > 0 and (mem is None or as_float(mem) <= min_mem):
                continue
            if max_cpu < 100 and (cpu is None or as_float(cpu) >= max_cpu):
                continue

            if not energy_candidate or power < energy_candidate_power:
                energy_candidate = cluster_id
                energy_candidate_power = power

        if current_power <= 0:
            energy_candidate = ""

        rows.extend(
            cluster_context_rows(
                workload_id,
                "energy_candidate",
                energy_candidate,
                metric_values,
                f"Lowest-power candidate cluster for {workload_id}",
            )
        )

        energy_saving_percent = 0.0

        if energy_candidate and current_power > 0:
            energy_saving_percent = round(
                100 * (current_power - energy_candidate_power) / current_power, 3
            )

        rows.append(
            make_row(
                f"{workload_id}_energy_saving_percent",
                energy_saving_percent,
                "percent",
                "Estimated power saving moving to energy_candidate_cluster "
                "(relative signal: Kepler uses trained power models)",
                workload_id=workload_id,
            )
        )

    return rows


# ============================================================
# 3a. Observabilidad CONTEXTUAL del placement (D. QoS-aware placement)
# ============================================================

# Los tres niveles de integridad NO son intercambiables:
#
#   metrics_available                       integridad GLOBAL del snapshot: falsa si CUALQUIER
#                                           metrica de CUALQUIER cluster esta NO_DATA/ERROR. Se
#                                           conserva intacta por trazabilidad y para no romper a
#                                           sus consumidores.
#   <workload>_placement_metrics_available  integridad CONTEXTUAL de un movimiento
#                                           origen->candidato: mira SOLO esos dos clusters, el
#                                           workload evaluado y los servicios globales sin los
#                                           que un placement no se puede decidir ni ejecutar.
#   BLOCK_ACTUATION(cluster)                bloqueo ACTUADOR limitado al cluster afectado; lo
#                                           aplica `check_blocked()` contra el cluster ACTUAL y
#                                           el DESTINO de la accion (actions_executor.py).
#
# Por que hace falta la contextual (2026-09-07): D01 era la UNICA de las 16 reglas con la puerta
# global `metrics_available`. Al caerse `edge` a mitad de la campana de `s6_f_ram_isolate` sus
# metricas pasaron a NO_DATA, `metrics_available` a False y D01 quedo indisparable. La escalera
# del `target` en fog hacia R>R>C01>C02>C02>R y despues REPETIA reinicios en vez de mover a
# cloud, un cluster ajeno por completo a la caida. Los 9 runs B1 que completaron la escalera son
# todos anteriores a la caida (21:30 local del 6-sep); de los 18 posteriores, ninguno.

# Estados de fila que cuentan como "dato disponible". Debe coincidir con
# `rows_to_metric_values()` (p0_controller.py / auto_controller.py); se replica aqui porque
# derived_metrics no puede importarlos sin crear una dependencia circular.
STATUS_CON_DATO = ("OK", "OK_OVERRIDDEN", "OK_DERIVED")

# Metricas del cluster CANDIDATO que D01 lee como `candidate_*`.
PLACEMENT_CANDIDATE_METRICS = (
    "node_ready",
    "cpu_percent",
    "memory_available_mb",
    "disk_usage_percent",
    "power_watts",
)

# Metricas del cluster ACTUAL que D01 lee como `current_cluster_*` para juzgar la capacidad
# local (la rama "el remedio local esta agotado o el nodo no da mas").
PLACEMENT_CURRENT_METRICS = (
    "node_ready",
    "memory_available_mb",
)

# Metricas del propio workload que D01 exige en su rama `all`, o sea puertas OBLIGATORIAS.
#
# Deliberadamente NO se incluyen las de su rama `any` (latency_ms, success_rate, error_rate,
# timeout_rate, request_loss_rate, pod_cpu_usage_ratio, pod_memory_usage_ratio, power_watts):
# exigirlas TODAS haria D01 mas dificil de disparar que hoy, que es justo la regresion que este
# cambio quiere evitar. Esa rama ya gobierna su propia integridad, porque el motor evalua cada
# hoja ausente como FALSE (controller_core.evaluate_leaf_condition).
PLACEMENT_WORKLOAD_METRICS = (
    "restart_recent",
    "restarts_last_window",
    "cooldown_active",
    "rollback_recent",
    "pod_cpu_limit_mcores",
    "pod_memory_limit_mib",
    "replica_count",
    "cpu_limit_target",
    "memory_limit_target",
    "max_replicas",
)

# Servicios GLOBALES imprescindibles: Prometheus y cloudprober sostienen el dato con el que se
# decide; Karmada es quien ejecuta el movimiento. Un fallo de estos es fail-closed para toda la
# flota, que es el comportamiento deseado.
PLACEMENT_GLOBAL_METRICS = (
    "prometheus_up",
    "cloudprober_up",
    "karmada_control_plane_ready",
)


def calculate_placement_observability(
    derived_rows: list[dict], metric_values: dict, config: dict
) -> list[dict]:
    """
    <workload>_placement_metrics_available: integridad de datos del movimiento
    origen -> candidato de ESE workload, sin mirar ningun tercer cluster.

    Es una garantia de INTEGRIDAD, no una condicion funcional: D01 conserva intactas sus
    comprobaciones de `candidate_node_ready`, `candidate_cpu_percent`,
    `candidate_memory_available_mb`, `candidate_disk_usage_percent`, `candidate_power_watts`,
    `current_cluster`, `candidate_cluster`, `cooldown_active` y agotamiento del remedio local.

    Se calcula AL FINAL de `calculate_all_derived` porque varias metricas que necesita
    (`candidate_cluster`, `restart_recent`, `cooldown_active`, `max_replicas`...) son derivadas
    de la MISMA pasada y todavia no estan en `metric_values`.
    """

    # Vista combinada: metricas crudas del snapshot + derivadas ya producidas en esta pasada.
    valores = dict(metric_values)

    for row in derived_rows:
        if row["status"] in STATUS_CON_DATO:
            valores[row["metric"]] = row["value"]

    clusters = get_enabled_clusters(config)

    globales_ok = all(
        nombre in valores and as_float(valores[nombre]) == 1
        for nombre in PLACEMENT_GLOBAL_METRICS
    )

    rows = []

    for workload_id in get_enabled_workloads(config):
        current_cluster = str(valores.get(f"{workload_id}_current_cluster") or "")
        candidate_cluster = str(valores.get(f"{workload_id}_candidate_cluster") or "")

        faltan = []

        if not globales_ok:
            faltan.append("servicios globales (prometheus/cloudprober/karmada)")

        # Sin origen o sin candidato no hay movimiento que juzgar: fail-closed.
        if not current_cluster or current_cluster not in clusters:
            faltan.append("current_cluster")
        if not candidate_cluster or candidate_cluster not in clusters:
            faltan.append("candidate_cluster")

        # Solo se inspeccionan los DOS clusters implicados: las claves se construyen con esos
        # dos prefijos y con ningun otro, asi que un tercer cluster caido no puede influir.
        if current_cluster in clusters:
            faltan.extend(
                f"{current_cluster}_{t}"
                for t in PLACEMENT_CURRENT_METRICS
                if f"{current_cluster}_{t}" not in valores
            )

        if candidate_cluster in clusters:
            faltan.extend(
                f"{candidate_cluster}_{t}"
                for t in PLACEMENT_CANDIDATE_METRICS
                if f"{candidate_cluster}_{t}" not in valores
            )

        faltan.extend(
            f"{workload_id}_{t}"
            for t in PLACEMENT_WORKLOAD_METRICS
            if f"{workload_id}_{t}" not in valores
        )

        disponible = not faltan

        detalle = (
            f"Placement data integrity for {workload_id} "
            f"({current_cluster or '?'} -> {candidate_cluster or '?'}); "
            "only these two clusters, this workload and the global placement services are "
            "inspected -- an unrelated cluster being down must NOT block D01"
        )

        if faltan:
            detalle += f". Missing: {', '.join(faltan[:6])}"

        rows.append(
            make_row(
                f"{workload_id}_placement_metrics_available",
                disponible,
                "boolean",
                detalle,
                workload_id=workload_id,
            )
        )

    return rows


# ============================================================
# 3b. Coste por franja horaria y geografia (H02)
# ============================================================

def _hora_local(offset_h: float, ahora_utc=None) -> float:
    """Hora LOCAL del cluster, en horas decimales [0, 24). `offset_h` es la geografia."""
    from datetime import datetime, timezone
    n = ahora_utc or datetime.now(timezone.utc)
    utc = n.hour + n.minute / 60 + n.second / 3600
    return (utc + offset_h) % 24


def _es_de_dia(hora_local: float, inicio: float, fin: float) -> bool:
    """La franja de dia es [inicio, fin). Soporta que cruce medianoche (fin < inicio)."""
    if inicio <= fin:
        return inicio <= hora_local < fin
    return hora_local >= inicio or hora_local < fin


def _horas_hasta_frontera(hora_local: float, inicio: float, fin: float) -> float:
    """Horas hasta que ESTE cluster cambie de franja. Es lo que acota la ventaja."""
    objetivo = fin if _es_de_dia(hora_local, inicio, fin) else inicio
    return (objetivo - hora_local) % 24


def calculate_cost_context(metric_values: dict, config: dict) -> list[dict]:
    """Contexto de COSTE por workload: precio donde esta, candidato mas barato, cuanto dura
    la ventaja, y el ahorro NETO tras descontar lo que cuesta mudarse.

    LA COMPARACION que sostiene H02:

        cost_net_saving = (precio_aqui - precio_alli) x horas_hasta_el_cambio - move_cost

    Despejando sale un TIEMPO MINIMO DE PERMANENCIA: con 1,00/0,40 y move_cost 0,20 son
    20 min. Por debajo de eso la regla se niega a mudarse, y esa abstencion no es un caso
    especial del codigo: es la aritmetica. Es lo que mide `s8_c_cost_abstain`.

    INTERRUPTOR MAESTRO: sin `cost.enabled` todo sale a 0 / "" y H02 queda INDISPARABLE.
    Hace falta porque los precios cambian CON EL RELOJ y H02 no tiene precondicion de
    averia: sin el, dispararia sola al cruzar la hora en medio de cualquier campaña
    desatendida. Ver la cabecera de `cost_config.yaml`.

    ELEGIBILIDAD DEL CANDIDATO: los MISMOS umbrales que el candidato energetico
    (`placement.candidate_*`), por el mismo motivo por el que se los puso a H01 el
    2026-08-24 — elegir un candidato que la propia regla va a vetar despues es
    autovetarse, y deja la regla indisparable sin decir por que.
    """
    rows = []
    cost = config.get("cost", {}) or {}
    clusters = get_enabled_clusters(config)
    activo = bool(cost.get("enabled"))

    precio_dia = as_float(cost.get("price_day"), 0.0)
    precio_noche = as_float(cost.get("price_night"), 0.0)
    inicio = as_float(cost.get("day_start_local"), 8)
    fin = as_float(cost.get("day_end_local"), 20)
    move_cost = as_float(cost.get("move_cost"), 0.0)
    offsets = cost.get("utc_offset", {}) or {}

    # La tabla tiene que estar COMPLETA para que la regla sea fiable: sin precios o sin
    # offsets, un 0 fantasma haria que `cost_net_saving` pareciera un ahorro real.
    tabla_ok = bool(activo and precio_dia > 0 and precio_noche > 0
                    and precio_dia != precio_noche and offsets)
    rows.append(
        make_row(
            "cost_metrics_available",
            1 if tabla_ok else 0,
            "boolean",
            "Cost table present, complete and enabled (master switch of H02)",
        )
    )

    # Precio y horizonte de CADA cluster, una vez.
    precio = {}
    horizonte = {}
    for cid in clusters:
        if cid not in offsets:
            continue
        hl = _hora_local(as_float(offsets.get(cid), 0.0))
        precio[cid] = precio_dia if _es_de_dia(hl, inicio, fin) else precio_noche
        horizonte[cid] = _horas_hasta_frontera(hl, inicio, fin)
        rows.append(
            make_row(
                f"{cid}_cost_price",
                round(precio[cid], 4),
                "price_per_hour",
                f"Compute price of {cid} in its local time band "
                f"(local hour {hl:.2f}, {'day' if precio[cid] == precio_dia else 'night'})",
                cluster_id=cid,
            )
        )

    placement = config.get("placement", {}) or {}
    min_mem = as_float(placement.get("candidate_min_memory_available_mb", 0))
    max_cpu = as_float(placement.get("candidate_max_cpu_percent", 100), 100)

    for workload_id in get_enabled_workloads(config):
        actual = metric_values.get(f"{workload_id}_current_cluster") or ""
        p_aqui = precio.get(actual)

        candidato = ""
        p_alli = None
        horas = 0.0

        if tabla_ok and actual in precio:
            for cid in clusters:
                if cid == actual or cid not in precio:
                    continue
                # Un cluster que no puede alojarlo no es candidato. NO_DATA = NO elegible
                # (fail-closed, mismo criterio que el porton del destino del arnes).
                mem = metric_values.get(f"{cid}_memory_available_mb")
                cpu = metric_values.get(f"{cid}_cpu_percent")
                if min_mem > 0 and (mem is None or as_float(mem) <= min_mem):
                    continue
                if max_cpu < 100 and (cpu is None or as_float(cpu) >= max_cpu):
                    continue
                if precio[cid] >= p_aqui:
                    continue
                # La ventaja dura hasta que CUALQUIERA de los dos cambie de franja.
                h = min(horizonte.get(actual, 0.0), horizonte.get(cid, 0.0))
                # Mas barato gana; a igual precio, gana el que la mantenga mas tiempo.
                if (not candidato) or precio[cid] < p_alli or (precio[cid] == p_alli and h > horas):
                    candidato, p_alli, horas = cid, precio[cid], h

        rows.extend(
            cluster_context_rows(
                workload_id,
                "cost_candidate",
                candidato,
                metric_values,
                f"Cheapest cost-eligible candidate cluster for {workload_id}",
            )
        )
        for nombre, valor, tipo, desc in (
            ("cost_price_current", round(p_aqui, 4) if p_aqui is not None else 0.0,
             "price_per_hour", f"Compute price where {workload_id} runs now"),
            ("cost_candidate_price", round(p_alli, 4) if p_alli is not None else 0.0,
             "price_per_hour", f"Compute price of the cost candidate for {workload_id}"),
            ("cost_hours_until_change", round(horas, 4), "hours",
             "Hours the price advantage lasts (first band change of either cluster)"),
            ("cost_net_saving",
             round((p_aqui - p_alli) * horas - move_cost, 4)
             if (candidato and p_aqui is not None and p_alli is not None) else 0.0,
             "price", "Saving over the remaining advantage MINUS the cost of moving: "
                      "(price_here - price_there) x hours_until_change - move_cost"),
        ):
            rows.append(make_row(f"{workload_id}_{nombre}", valor, tipo, desc,
                                 workload_id=workload_id))

    return rows


# ============================================================
# 4. Estabilidad (stateless, derivada de logs/actions/, rotado por día)
# ============================================================

def resolve_actions_log_dir(config: dict) -> Path:
    configured = config.get("files", {}).get("actions_dir", "logs/actions")
    path = Path(configured)

    if path.is_absolute():
        return path

    return BASE_DIR / path


def read_recent_action_events(config: dict, action_types, max_lines: int = 2000) -> list[dict]:
    """
    Lee del log de acciones (ROTADO POR DÍA: logs/actions/YYYY-MM-DD.jsonl) las
    acciones EJECUTADAS cuyo action_type esté en action_types, con timestamp
    parseado. Tolerante a líneas corruptas.

    Se leen HOY + AYER: las ventanas de estabilidad (actions_window_minutes=30,
    rollback_observation=600s) cruzan la medianoche, y con la rotación la lectura
    queda acotada a como mucho un día de log (antes, un actions.jsonl único de
    278MB releído cada ciclo llevó el ciclo de 3,5s a >14s).
    """

    log_dir = resolve_actions_log_dir(config)
    now_local = datetime.now().astimezone()
    days = [
        (now_local - timedelta(days=1)).date().isoformat(),
        now_local.date().isoformat(),
    ]

    lines: list[str] = []
    for day in days:
        path = log_dir / f"{day}.jsonl"
        if not path.exists():
            continue
        with open(path, "r", encoding="utf-8", errors="replace") as f:
            lines.extend(f.readlines())
    lines = lines[-max_lines:]

    events: list[dict] = []

    for line in lines:
        line = line.strip()

        if not line:
            continue

        try:
            event = json.loads(line)
        except json.JSONDecodeError:
            continue

        result = event.get("result", {}) or {}

        if result.get("action_type") not in action_types:
            continue

        if not result.get("executed", False):
            continue

        try:
            timestamp = datetime.fromisoformat(event.get("timestamp"))
        except (TypeError, ValueError):
            continue

        if timestamp.tzinfo is None:
            timestamp = timestamp.replace(tzinfo=timezone.utc)

        events.append(
            {
                "timestamp": timestamp,
                "workload_id": event.get("workload_id") or result.get("workload_id"),
                "action_type": result.get("action_type"),
                "from_cluster": result.get("from_cluster"),
                "to_cluster": result.get("to_cluster"),
            }
        )

    return events


def read_recent_placement_events(config: dict, max_lines: int = 2000) -> list[dict]:
    """MOVE_WORKLOAD / ROLLBACK_PLACEMENT ejecutados (estabilidad/rollback)."""
    return read_recent_action_events(config, PLACEMENT_ACTIONS, max_lines)


def calculate_restart_recency_metrics(config: dict) -> list[dict]:
    """
    Por workload (B. Health recovery), derivado de logs/actions/ (rotado):
      restart_recent        1 si se ejecutó un RESTART_WORKLOAD en los últimos
                            stability.restart_observation_seconds (remediación ya
                            intentada hace poco; guard de B01/B02/B03 y exclusión
                            mutua con B04).
      restarts_last_window  Nº de RESTART_WORKLOAD ejecutados en la ventana
                            stability.actions_window_minutes (cuántas veces se ha
                            intentado reiniciar; B04 aísla cuando >= 3).
    """

    stability = config.get("stability", {})
    window = as_float(stability.get("restart_observation_seconds", 300), 300)
    window_minutes = as_float(stability.get("actions_window_minutes", 30), 30)

    now = datetime.now(timezone.utc)
    window_start = now - timedelta(minutes=window_minutes)
    events = read_recent_action_events(config, ["RESTART_WORKLOAD"])

    rows = []
    for workload_id in get_enabled_workloads(config):
        wl_events = [e for e in events if e["workload_id"] == workload_id]
        last = max(wl_events, key=lambda e: e["timestamp"], default=None)

        restart_recent = 0
        if last and (now - last["timestamp"]).total_seconds() < window:
            restart_recent = 1

        restarts_last_window = len([e for e in wl_events if e["timestamp"] >= window_start])

        rows.append(
            make_row(
                f"{workload_id}_restart_recent",
                restart_recent,
                "boolean",
                f"1 if a RESTART_WORKLOAD was executed in the last {window}s",
                workload_id=workload_id,
            )
        )
        rows.append(
            make_row(
                f"{workload_id}_restarts_last_window",
                restarts_last_window,
                "count",
                f"Number of RESTART_WORKLOAD executed in the last {window_minutes} min",
                workload_id=workload_id,
            )
        )

    return rows


ACTUATOR_ACTION_TYPES = ["RESTART_WORKLOAD", "SET_POD_LIMITS", "SCALE_REPLICAS",
                         "MOVE_WORKLOAD", "ROLLBACK_PLACEMENT", "ISOLATE_WORKLOAD"]


def calculate_remediation_cooldown(config: dict) -> list[dict]:
    """Por workload: actuation_recent = 1 si se ejecutó CUALQUIER acción actuadora en
    los últimos stability.remediation_cooldown_seconds. Es el PACING de la escalera:
    tras actuar, esperar a que el efecto se vea antes de avanzar de peldaño. Sin esto
    la escalera corría restart->C01->C02->...->isolate en ~2 min sin comprobar si el
    restart bastaba (sobre-remediación medida en s4 a/b/c, 2026-07-22). La guarda que
    lo consume está en actions_executor.check_blocked."""
    stability = config.get("stability", {})
    cooldown = as_float(stability.get("remediation_cooldown_seconds", 90), 90)
    now = datetime.now(timezone.utc)
    events = read_recent_action_events(config, ACTUATOR_ACTION_TYPES)
    rows = []
    for workload_id in get_enabled_workloads(config):
        wl = [e for e in events if e["workload_id"] == workload_id]
        last = max(wl, key=lambda e: e["timestamp"], default=None)
        recent = 1 if (last and (now - last["timestamp"]).total_seconds() < cooldown) else 0
        rows.append(make_row(
            f"{workload_id}_actuation_recent", recent, "boolean",
            f"1 if any actuator action executed in the last {cooldown:.0f}s (escalera pacing)",
            workload_id=workload_id,
        ))
    return rows


def calculate_stability_metrics(config: dict) -> list[dict]:
    """
    Por workload (C. Evitar oscilaciones / F. Rollback placement):

      moves_last_window     Nº de MOVE/ROLLBACK ejecutados en la ventana.
      cooldown_active       1 si el último movimiento es más reciente que
                            stability.cooldown_seconds.
      recent_move           1 si hay un MOVE candidato a rollback (edad entre
                            rollback_stabilization y rollback_observation).
      previous_cluster      from_cluster de ese MOVE (destino del rollback).
      move_age_seconds      Edad del último MOVE ejecutado.

    Global:
      reconfigurations_last_window  Total de movimientos en la ventana.
    """

    stability = config.get("stability", {})
    window_minutes = as_float(stability.get("actions_window_minutes", 30), 30)
    cooldown_seconds = as_float(stability.get("cooldown_seconds", 300), 300)
    rollback_min_age = as_float(stability.get("rollback_stabilization_seconds", 60), 60)
    rollback_max_age = as_float(stability.get("rollback_observation_seconds", 600), 600)

    now = datetime.now(timezone.utc)
    window_start = now - timedelta(minutes=window_minutes)

    events = read_recent_placement_events(config)

    rows = []
    total_in_window = 0

    for workload_id in get_enabled_workloads(config):
        workload_events = [e for e in events if e["workload_id"] == workload_id]
        in_window = [e for e in workload_events if e["timestamp"] >= window_start]
        total_in_window += len(in_window)

        last_event = max(workload_events, key=lambda e: e["timestamp"], default=None)

        cooldown_active = 0
        move_age_seconds = -1.0
        recent_move = 0
        rollback_recent = 0
        previous_cluster = ""

        if last_event:
            move_age_seconds = round((now - last_event["timestamp"]).total_seconds(), 1)

            if move_age_seconds < cooldown_seconds:
                cooldown_active = 1

            # Candidato a rollback: solo MOVE (no re-deshacer un rollback),
            # dentro de la ventana de observación y tras la estabilización.
            if (
                last_event["action_type"] == "MOVE_WORKLOAD"
                and rollback_min_age <= move_age_seconds <= rollback_max_age
                and last_event.get("from_cluster")
            ):
                recent_move = 1
                previous_cluster = last_event["from_cluster"]

            # Enlace D03 -> B04: el ULTIMO evento fue un ROLLBACK ya estabilizado
            # (>= rollback_stabilization_seconds) Y dentro de la ventana de observación
            # (<= rollback_observation_seconds). El tope superior es OBLIGATORIO: sin él
            # un rollback de hace horas dejaba rollback_recent=1 para siempre y B04 se
            # armaba de forma permanente -> ante cualquier degradación aislaba el pod
            # saltándose la escalera (colapso s3 2026-07-21, el rollback de la noche
            # anterior seguía "vigente"). Si el pod sigue degradado pasada la ventana,
            # la escalera se re-dispara desde arriba (restart->...->move->rollback) y
            # llega a B04 con un rollback FRESCO. Misma ventana que recent_move.
            if (
                last_event["action_type"] == "ROLLBACK_PLACEMENT"
                and rollback_min_age <= move_age_seconds <= rollback_max_age
            ):
                rollback_recent = 1

        rows.append(
            make_row(
                f"{workload_id}_moves_last_window",
                len(in_window),
                "count",
                f"MOVE/ROLLBACK executed for {workload_id} in the last {window_minutes} min",
                workload_id=workload_id,
            )
        )
        rows.append(
            make_row(
                f"{workload_id}_cooldown_active",
                cooldown_active,
                "boolean",
                f"1 if last placement change is newer than {cooldown_seconds}s",
                workload_id=workload_id,
            )
        )
        rows.append(
            make_row(
                f"{workload_id}_recent_move",
                recent_move,
                "boolean",
                "1 if there is a recent MOVE eligible for rollback",
                workload_id=workload_id,
            )
        )
        rows.append(
            make_row(
                f"{workload_id}_rollback_recent",
                rollback_recent,
                "boolean",
                "1 if the last placement event was a ROLLBACK already stabilized "
                "(move->rollback path exhausted; link D03 -> B04)",
                workload_id=workload_id,
            )
        )
        rows.append(
            make_row(
                f"{workload_id}_previous_cluster",
                previous_cluster,
                "string",
                "Source cluster of the rollback-eligible MOVE",
                workload_id=workload_id,
            )
        )
        rows.append(
            make_row(
                f"{workload_id}_move_age_seconds",
                move_age_seconds,
                "seconds",
                "Age of the last executed placement change (-1 if none)",
                workload_id=workload_id,
            )
        )

    rows.append(
        make_row(
            "reconfigurations_last_window",
            total_in_window,
            "count",
            f"Total placement changes executed in the last {window_minutes} min",
        )
    )

    return rows


# ============================================================
# 5. Capacidad (config)
# ============================================================

def calculate_capacity_metrics(config: dict) -> list[dict]:
    rows = []

    for workload_id, workload_def in get_enabled_workloads(config).items():
        rows.append(
            make_row(
                f"{workload_id}_max_replicas",
                as_float(workload_def.get("max_replicas", 1), 1),
                "count",
                "Maximum replicas allowed for this workload (config.yaml)",
                workload_id=workload_id,
            )
        )
        rows.append(
            make_row(
                f"{workload_id}_cpu_limit_target",
                as_float(workload_def.get("cpu_limit_target", 0)),
                "millicores",
                "Target CPU limit (mcores) SET_POD_LIMITS raises to / cap (config.yaml)",
                workload_id=workload_id,
            )
        )
        rows.append(
            make_row(
                f"{workload_id}_memory_limit_target",
                as_float(workload_def.get("memory_limit_target", 0)),
                "MiB",
                "Target memory limit (MiB) SET_POD_LIMITS raises to / cap (config.yaml)",
                workload_id=workload_id,
            )
        )

    return rows


# ============================================================
# Entry point
# ============================================================

def probe_direct_reachability(pod_ip, port, path: str = "/health",
                              samples: int = DIRECT_PROBE_SAMPLES,
                              timeout: float = DIRECT_PROBE_TIMEOUT_SECONDS) -> int:
    """
    Sonda HTTP directa por IP: 1 si LAS `samples` peticiones a
    http://<pod_ip>:<port><path> responden 2xx; 0 si falta pod_ip/port o si ALGUNA
    falla (no responde, timeout o no-2xx). Aislada para poder testear con
    requests.get monkeypatched.

    Son varias muestras a propósito: el veredicto que E01 necesita es "el camino
    directo está LIMPIO", y eso es una afirmación estadística. Ver DIRECT_PROBE_SAMPLES
    para la justificación medida y la tabla de sensibilidad.

    SALIDA TEMPRANA al primer fallo: en cuanto una petición falla ya se sabe que el
    camino no está limpio, así que no se sondea más. Por eso el caso "pod que no
    responde" cuesta lo mismo que con una sola muestra, y el peor caso del ciclo no
    crece: sigue siendo ~timeout x nº de workloads.

    Las peticiones son SECUENCIALES, no en paralelo: cada una espera su respuesta, así
    que se reparten en el tiempo (~latencia x K) en vez de caer todas en el mismo
    instante. Importa cuando la causa es el reparto de CPU por cuotas: K muestras
    apiladas en 5 ms podrían caer todas en la misma rendija buena y volver a mentir.
    """

    if not pod_ip or not port:
        return 0

    url = f"http://{pod_ip}:{port}{path}"

    for _ in range(max(1, int(samples))):
        try:
            resp = requests.get(url, timeout=timeout)
        except requests.RequestException:
            return 0
        if not (200 <= resp.status_code < 300):
            return 0

    return 1


# Timeout de la resolucion del nombre de clusterset (dns_resolves).
DNS_RESOLVE_TIMEOUT_SECONDS = 2.0


def dentro_del_cluster() -> bool:
    """True si el proceso corre como pod, la unica situacion en la que el DNS de clusterset es
    resoluble. `KUBERNETES_SERVICE_HOST` lo inyecta el kubelet en todo contenedor."""

    return bool(os.environ.get("KUBERNETES_SERVICE_HOST"))


def resolve_clusterset_name(service: str, namespace: str, esperada: str | None = None) -> int | None:
    """1 si `<service>.<namespace>.svc.clusterset.local` resuelve —y, si se pasa `esperada`,
    resuelve a esa IP—; 0 en caso contrario. Aislada para poder testear con getaddrinfo
    monkeypatched.

    POR QUE EXISTE (2026-08-18). E01 afirma "fallo de DNS / Lighthouse" pero NUNCA comprobaba
    el DNS: lo DEDUCIA de dos senales indirectas (el pod responde por IP + se pierden peticiones
    por nombre). Esa deduccion se rompe siempre que la app va lenta, porque entonces las
    peticiones por nombre se pierden por culpa de la APP y no del nombre. Medido en `s7_b`
    (asfixia de CPU): 9-16 alertas E01 por run, con hasta 9 reinicios bloqueados que SI hacian
    falta. Era un error del controller: bloqueaba la remediacion de una averia real.

    Ahora la regla comprueba lo que afirma. Los tres casos que importan:
      · app degradada (CPU/RAM/QoS)      -> el nombre resuelve       -> 1 -> E01 NO dispara
      · ServiceExport borrado (s9)       -> el nombre no resuelve    -> 0 -> E01 dispara
      · ServiceImport rancio (17-ago)    -> resuelve a una IP MUERTA -> 0 -> E01 dispara
    El tercero es el fallo de fabric que se llevo tres runs de s6_f: el nombre resolvia a un
    ClusterIP que ya no existia. Es un fallo de service-discovery de libro, y con la
    comparacion contra el ClusterIP vigente E01 lo caza en vez de confundirlo con la app.
    """

    nombre = f"{service}.{namespace}.svc.clusterset.local"
    antes = socket.getdefaulttimeout()
    try:
        socket.setdefaulttimeout(DNS_RESOLVE_TIMEOUT_SECONDS)
        infos = socket.getaddrinfo(nombre, None, socket.AF_INET, socket.SOCK_STREAM)
    except Exception:
        # Fuera de un pod el sufijo .svc.clusterset.local NO es resoluble (el host no usa el DNS
        # del cluster), asi que el fallo no dice NADA del fabric: la medida es DESCONOCIDA
        # (NO_DATA), no "roto" (0). Con un 0, el banco on-demand fabricaria E01 espureas y su
        # BLOCK_RESTART impediria reinicios que si hacen falta. Misma semantica que el resto:
        # una hoja sin dato es falsa y queda visible como NO_DATA.
        return 0 if dentro_del_cluster() else None
    finally:
        socket.setdefaulttimeout(antes)
    ips = {i[4][0] for i in infos}
    if not ips:
        return 0
    if esperada and esperada not in ips:
        return 0          # resuelve, pero a una IP que ya no es la del Service: discovery rancio
    return 1


def calculate_dns_resolves(metric_values: dict, config: dict) -> list[dict]:
    """<workload>_dns_resolves: 1 si el nombre de clusterset del workload resuelve al ClusterIP
    vigente. Es el discriminador REAL de E01 (ver resolve_clusterset_name).

    Si no se conoce el ClusterIP (metrica ausente) se comprueba solo que resuelva: NO se inventa
    un fallo por falta de dato, porque un 0 aqui habilita un BLOCK_RESTART."""

    rows = []
    for workload_id, workload_def in get_enabled_workloads(config).items():
        service = workload_def.get("name") or workload_def.get("deployment")
        namespace = workload_def.get("namespace")
        esperada = metric_values.get(f"{workload_id}_service_cluster_ip")
        value = resolve_clusterset_name(service, namespace, esperada) if service and namespace else None
        rows.append(
            make_row(
                f"{workload_id}_dns_resolves",
                value,
                "boolean",
                f"Clusterset DNS of {service} resolves"
                + (f" to the live ClusterIP ({esperada})" if esperada else " (ClusterIP unknown)")
                + "; E01 discriminator",
                workload_id=workload_id,
                # No medible fuera de un pod: la fila SALE, pero como NO_DATA, para que se vea que
                # no se ha medido en vez de desaparecer del snapshot.
                status="OK_DERIVED" if value is not None else "NO_DATA",
            )
        )
    return rows


def calculate_direct_reachability(metric_values: dict, config: dict) -> list[dict]:
    """
    <workload>_direct_reachability: sonda HTTP DIRECTA por IP hecha por el propio
    controller (management alcanza el pod CIDR vía Submariner), bypass del service
    discovery por nombre. Discriminador de E01:
      - by-name (clusterset) falla + by-IP limpio -> DNS/Submariner (app viva) -> E01.
      - by-name falla + by-IP tambien falla       -> fallo de app -> NO E01 (B reinicia).

    "by-IP limpio" son `execution.direct_probe_samples` peticiones seguidas en 2xx, no
    una: con una sola, una app medio rota (que contesta a parte de las peticiones) pasaba
    por camino roto y su BLOCK_RESTART impedia reiniciarla. Ver DIRECT_PROBE_SAMPLES.

    El nº de muestras usado va en la DESCRIPCION de la fila, y por tanto queda escrito en
    la evidencia de cada decision en actions.jsonl: asi cualquier analisis posterior sabe
    con que discriminador se tomo cada decision sin tener que datar el codigo.

    Valor REAL siempre (1/0); en el on-demand un override por defecto lo pone a 0
    encima (E01 dormido), y la UI muestra valor real + override.
    """

    rows = []
    ejec = config.get("execution") or {}
    samples = int(as_float(ejec.get("direct_probe_samples", DIRECT_PROBE_SAMPLES),
                           DIRECT_PROBE_SAMPLES))
    timeout = as_float(ejec.get("direct_probe_timeout_seconds", DIRECT_PROBE_TIMEOUT_SECONDS),
                       DIRECT_PROBE_TIMEOUT_SECONDS)
    if timeout <= 0:
        timeout = DIRECT_PROBE_TIMEOUT_SECONDS

    for workload_id, workload_def in get_enabled_workloads(config).items():
        pod_ip = metric_values.get(f"{workload_id}_pod_ip")
        port = workload_def.get("health_port")
        path = workload_def.get("health_path", "/health")

        value = probe_direct_reachability(pod_ip, port, path, samples, timeout)

        rows.append(
            make_row(
                f"{workload_id}_direct_reachability",
                value,
                "boolean",
                f"Direct-by-IP health probe of {workload_id} pod, {samples} sample(s) "
                f"@ {timeout:.2f}s (1=all 2xx, 0=any failure/no pod_ip); E01 discriminator",
                workload_id=workload_id,
            )
        )

    return rows


def calculate_all_derived(rows: list[dict], metric_values: dict, config: dict) -> list[dict]:
    """
    Calcula todas las métricas derivadas en orden de dependencia:
    request loss y observabilidad primero, luego contexto de placement
    (necesita current_cluster), estabilidad y capacidad.
    """

    derived = []
    derived.extend(calculate_request_loss_metrics(metric_values, config))
    derived.extend(calculate_direct_reachability(metric_values, config))
    derived.extend(calculate_dns_resolves(metric_values, config))
    derived.extend(calculate_observability_metrics(rows))
    derived.extend(calculate_a04_metrics_availability(rows, config))
    derived.extend(calculate_placement_context(metric_values, config))
    derived.extend(calculate_cost_context(metric_values, config))
    derived.extend(calculate_stability_metrics(config))
    derived.extend(calculate_restart_recency_metrics(config))
    derived.extend(calculate_remediation_cooldown(config))
    derived.extend(calculate_capacity_metrics(config))

    # AL FINAL a proposito: `<workload>_placement_metrics_available` necesita las derivadas de
    # placement, estabilidad, cooldown y capacidad que se acaban de calcular en esta pasada y
    # que todavia no estan en `metric_values` (que solo lleva las filas crudas del snapshot).
    derived.extend(calculate_placement_observability(derived, metric_values, config))

    return derived
