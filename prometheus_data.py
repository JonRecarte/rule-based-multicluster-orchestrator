import math
import os
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime
from pathlib import Path
from typing import Any, Callable, Iterable

import requests
import yaml


BASE_DIR = Path(__file__).resolve().parent

CONFIG_FILE = BASE_DIR / "config.yaml"
ACTIONS_FILE = BASE_DIR / "actions.yaml"
METRICS_FILE = BASE_DIR / "metrics.yaml"


def now_iso() -> str:
    """Timestamp en hora local de la máquina (con offset), no UTC."""
    return datetime.now().astimezone().isoformat(timespec="milliseconds")


def apply_env_overrides(config: dict) -> dict:
    """
    Permite redirigir Prometheus sin tocar config.yaml.

    Útil para tests locales y para la web Flask en entornos de prueba:
      ORCHESTRATOR_PROMETHEUS_URL=http://localhost:9090 python auto_controller.py
    """

    # Public name first; retain the original variable as a compatibility alias for
    # existing deployments created before the repository was published.
    env_url = (os.environ.get("ORCHESTRATOR_PROMETHEUS_URL")
               or os.environ.get("P0_PROMETHEUS_URL"))

    if env_url:
        config.setdefault("prometheus", {})["url"] = env_url

    return config


def load_yaml(path: Path) -> dict:
    if not path.exists():
        raise FileNotFoundError(f"Missing required file: {path}")

    with open(path, "r", encoding="utf-8") as f:
        data = yaml.safe_load(f)

    if data is None:
        raise ValueError(f"YAML file is empty: {path}")

    return data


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


def get_cluster_regex(config: dict) -> str:
    enabled_clusters = get_enabled_clusters(config)
    labels = []

    for cluster_id, cluster_def in enabled_clusters.items():
        labels.append(str(cluster_def.get("prometheus_cluster_label", cluster_id)))

    if not labels:
        return ".*"

    return "|".join(labels)


def render_template(value: Any, context: dict) -> Any:
    """
    Render mínimo de templates para YAML.

    Soporta:
      {{ workload_id }}
      {{ workload.<field> }}
      {{ cluster_id }}
      {{ cluster.<field> }}
      {{ clusters.regex }}
      {{ observability.<field> }}

    No pretende ser Jinja completo; es deliberadamente simple y explícito.
    """

    if not isinstance(value, str):
        return value

    rendered = value

    scalar_values = {
        "workload_id": context.get("workload_id"),
        "cluster_id": context.get("cluster_id"),
        "clusters.regex": context.get("clusters_regex"),
    }

    for key, item_value in scalar_values.items():
        if item_value is not None:
            rendered = rendered.replace("{{ " + key + " }}", str(item_value))

    for object_name in ["workload", "cluster", "observability"]:
        object_value = context.get(object_name, {}) or {}
        for key, item_value in object_value.items():
            rendered = rendered.replace(
                "{{ " + object_name + "." + key + " }}",
                str(item_value),
            )

    return rendered


def render_metric_def(metric_def: dict, context: dict) -> dict:
    rendered = {}

    for key, value in metric_def.items():
        rendered[key] = render_template(value, context)

    return rendered


def expand_metrics_catalog(config: dict, metrics_catalog: dict) -> dict:
    """
    Expande metrics.yaml genérico.

    Soporta tres bloques:
      global_metrics:
        cloudprober_up: ...

      workload_metric_templates:
        success_rate: ...

      cluster_metric_templates:
        cpu_percent: ...

    Resultado:
      metrics:
        cloudprober_up
        client_success_rate
        target_success_rate
        edge_cpu_percent
        fog_cpu_percent
        cloud_cpu_percent

    También mantiene compatibilidad con el formato antiguo:
      metrics:
        client_success_rate: ...
    """

    if "metrics" in metrics_catalog:
        return metrics_catalog["metrics"]

    expanded_metrics = {}
    enabled_workloads = get_enabled_workloads(config)
    enabled_clusters = get_enabled_clusters(config)
    global_context = {
        "clusters_regex": get_cluster_regex(config),
        "observability": config.get("observability", {}),
    }

    for metric_name, metric_def in metrics_catalog.get("global_metrics", {}).items():
        expanded_metrics[metric_name] = render_metric_def(metric_def, global_context)

    cluster_templates = metrics_catalog.get("cluster_metric_templates", {})

    for cluster_id, cluster_def in enabled_clusters.items():
        context = {
            "cluster_id": cluster_id,
            "cluster": cluster_def,
            "clusters_regex": get_cluster_regex(config),
            "observability": config.get("observability", {}),
        }

        for template_name, template_def in cluster_templates.items():
            metric_name = f"{cluster_id}_{template_name}"
            expanded_metrics[metric_name] = render_metric_def(template_def, context)
            expanded_metrics[metric_name]["cluster_id"] = cluster_id
            expanded_metrics[metric_name]["template_name"] = template_name
            expanded_metrics[metric_name]["template_scope"] = "cluster"

    workload_templates = metrics_catalog.get("workload_metric_templates", {})

    for workload_id, workload_def in enabled_workloads.items():
        context = {
            "workload_id": workload_id,
            "workload": workload_def,
            "clusters_regex": get_cluster_regex(config),
            "observability": config.get("observability", {}),
        }

        for template_name, template_def in workload_templates.items():
            metric_name = f"{workload_id}_{template_name}"
            expanded_metrics[metric_name] = render_metric_def(template_def, context)
            expanded_metrics[metric_name]["workload_id"] = workload_id
            expanded_metrics[metric_name]["template_name"] = template_name
            expanded_metrics[metric_name]["template_scope"] = "workload"

    return expanded_metrics


def prometheus_query(prometheus_url: str, query: str, timeout_seconds: int) -> list[dict]:
    endpoint = prometheus_url.rstrip("/") + "/api/v1/query"

    response = requests.get(
        endpoint,
        params={"query": query},
        timeout=timeout_seconds,
    )

    response.raise_for_status()
    payload = response.json()

    if payload.get("status") != "success":
        raise RuntimeError(f"Prometheus query failed: {payload}")

    return payload.get("data", {}).get("result", [])


def parse_prometheus_value(result: list[dict], metric_def: dict) -> Any:
    collection = metric_def.get("collection")

    if not result:
        return None

    if collection == "promql_scalar":
        value = result[0].get("value")
        if not value or len(value) < 2:
            return None

        parsed = float(value[1])

        # Prometheus puede devolver NaN/+Inf/-Inf (por ejemplo, divisiones
        # 0/0 en rates sin tráfico). Esos valores no son JSON válido para
        # el navegador y tampoco son evidencia utilizable por las reglas:
        # se tratan como "sin dato" (None -> default_if_missing o NO_DATA).
        if not math.isfinite(parsed):
            return None

        return parsed

    if collection == "promql_label":
        label_name = metric_def.get("label")
        for item in result:
            labels = item.get("metric", {})
            if label_name in labels:
                return labels[label_name]
        return None

    return None


def normalize_metric_filter(
    metric_filter: Callable[[str], bool] | Iterable[str] | None,
) -> Callable[[str], bool] | None:
    """
    Normaliza el filtro de métricas a un callable name -> bool.

    Acepta:
    - None: sin filtro (todas las métricas).
    - callable: se usa tal cual.
    - iterable de nombres: pertenencia exacta.
    """

    if metric_filter is None:
        return None

    if callable(metric_filter):
        return metric_filter

    allowed = set(metric_filter)
    return lambda name: name in allowed


def fetch_metric_row(
    row: dict,
    metric_def: dict,
    prometheus_url: str,
    timeout_seconds: int,
) -> dict:
    """
    Ejecuta la query PromQL de una métrica y rellena value/status/error.
    Pensada para ejecutarse en paralelo: no comparte estado mutable.
    """

    try:
        result = prometheus_query(
            prometheus_url=prometheus_url,
            query=row["query"],
            timeout_seconds=timeout_seconds,
        )

        value = parse_prometheus_value(result, metric_def)

        if value is None:
            if "default_if_missing" in metric_def:
                row["status"] = "OK"
                row["value"] = metric_def["default_if_missing"]
            else:
                row["status"] = "NO_DATA"
        else:
            row["status"] = "OK"
            row["value"] = value

    except Exception as exc:
        row["status"] = "ERROR"
        row["error"] = str(exc)

    return row


def check_prometheus_unreachable(prometheus_url: str, timeout_seconds: float) -> str | None:
    """
    Pre-check de alcanzabilidad: UNA query trivial (vector(1)) con timeout corto,
    antes de lanzar el catálogo completo. Sin esto, con Prometheus caído cada una
    de las ~176 queries agota su timeout en oleadas y el ciclo pasa de ~5s a ~70s
    justo durante el outage (medido en vivo el 2026-07-02, 10:07-11:27).

    Devuelve el motivo si Prometheus NO es alcanzable (solo fallo de CONEXIÓN o
    timeout), o None si responde. Un servidor que contesta con error de aplicación
    (HTTP 5xx, payload raro) cuenta como ALCANZABLE: esos fallos son rápidos por
    query y no deben saltarse el catálogo (no enmascarar fallos parciales).
    """

    try:
        prometheus_query(prometheus_url, "vector(1)", timeout_seconds)
        return None
    except (requests.ConnectionError, requests.Timeout) as exc:
        return f"{type(exc).__name__}: {exc}"
    except Exception:
        return None


def collect_metrics(
    config: dict,
    metrics_catalog: dict,
    metric_filter: Callable[[str], bool] | Iterable[str] | None = None,
) -> list[dict]:
    """
    Lee métricas desde Prometheus.

    Soporta:
    - Formato antiguo:
        metrics:
          metric_name: ...
    - Formato genérico:
        global_metrics:
          metric_name: ...
        workload_metric_templates:
          template_name: ...
        cluster_metric_templates:
          template_name: ...

    El formato genérico genera automáticamente:
      <workload_id>_<template_name>
      <cluster_id>_<template_name>

    Parámetros:
    - metric_filter: opcional. Limita qué métricas se consultan. Permite
      snapshots parciales eficientes, por ejemplo durante el polling de
      recuperación de un workload concreto:
        metric_filter=lambda name: name.startswith("target_")

    Las queries se ejecutan en paralelo según prometheus.parallel_queries,
    preservando el orden original de las filas.
    """

    prometheus_url = config["prometheus"]["url"]
    timeout_seconds = config["prometheus"].get("timeout_seconds", 5)
    parallel_queries = max(1, int(config["prometheus"].get("parallel_queries", 1)))

    metrics = expand_metrics_catalog(config, metrics_catalog)
    accepts = normalize_metric_filter(metric_filter)

    rows = []
    pending = []

    for metric_name, metric_def in metrics.items():
        if accepts is not None and not accepts(metric_name):
            continue

        collection = metric_def.get("collection")
        source = metric_def.get("source", "")
        metric_type = metric_def.get("type", "")
        query = metric_def.get("promql")

        row = {
            "metric": metric_name,
            "source": source,
            "type": metric_type,
            "collection": collection,
            "query": query,
            "value": None,
            "status": "PENDING",
            "error": None,
            "workload_id": metric_def.get("workload_id"),
            "cluster_id": metric_def.get("cluster_id"),
            "template_name": metric_def.get("template_name"),
            "template_scope": metric_def.get("template_scope"),
        }

        rows.append(row)

        if collection in ["derived", "internal"]:
            row["status"] = "SKIPPED_LOCAL_OR_DERIVED"
            row["error"] = "This metric is not queried directly from Prometheus"
            continue

        if collection not in ["promql_scalar", "promql_label"]:
            row["status"] = "SKIPPED_UNKNOWN_COLLECTION"
            row["error"] = f"Unsupported collection type: {collection}"
            continue

        if not query:
            row["status"] = "ERROR"
            row["error"] = "Missing promql field"
            continue

        pending.append((row, metric_def))

    if pending:
        # Pre-check de alcanzabilidad (prometheus.precheck_timeout_seconds, 0 = off):
        # si Prometheus no responde a UNA query trivial, no se lanzan las N del
        # catálogo (condenadas a timeout). Las filas quedan ERROR, prometheus_up
        # se deriva a 0 y A02 dispara igual — pero el ciclo mantiene su cadencia.
        precheck_timeout = float(config["prometheus"].get("precheck_timeout_seconds", 2))

        if precheck_timeout > 0:
            unreachable = check_prometheus_unreachable(prometheus_url, precheck_timeout)

            if unreachable:
                for row, _metric_def in pending:
                    row["status"] = "ERROR"
                    row["error"] = f"Prometheus unreachable (pre-check): {unreachable}"
                return rows

        if parallel_queries == 1 or len(pending) == 1:
            for row, metric_def in pending:
                fetch_metric_row(row, metric_def, prometheus_url, timeout_seconds)
        else:
            workers = min(parallel_queries, len(pending))

            with ThreadPoolExecutor(max_workers=workers) as executor:
                futures = [
                    executor.submit(
                        fetch_metric_row,
                        row,
                        metric_def,
                        prometheus_url,
                        timeout_seconds,
                    )
                    for row, metric_def in pending
                ]

                for future in futures:
                    future.result()

    return rows


def get_prometheus_metrics(
    metric_filter: Callable[[str], bool] | Iterable[str] | None = None,
) -> list[dict]:
    config = apply_env_overrides(load_yaml(CONFIG_FILE))
    metrics_catalog = load_yaml(METRICS_FILE)

    rows = collect_metrics(config, metrics_catalog, metric_filter=metric_filter)

    return rows


def rows_to_metric_values(rows: list[dict]) -> dict:
    metric_values = {}

    for row in rows:
        if row["status"] == "OK":
            metric_values[row["metric"]] = row["value"]

    return metric_values


def get_prometheus_metric_values() -> dict:
    rows = get_prometheus_metrics()
    return rows_to_metric_values(rows)


def print_metrics_table(rows: list[dict]) -> None:
    print()
    print("=" * 150)
    print(f"[{now_iso()}] P0 Prometheus data snapshot")
    print("=" * 150)

    header = (
        f"{'METRIC':40} "
        f"{'STATUS':26} "
        f"{'VALUE':28} "
        f"{'SOURCE':24} "
        f"{'SCOPE':10} "
        f"{'COLLECTION':20}"
    )
    print(header)
    print("-" * len(header))

    for row in rows:
        metric = str(row["metric"])[:40]
        status = str(row["status"])[:26]
        value = str(row["value"])[:28]
        source = str(row["source"])[:24]
        scope = str(row.get("template_scope") or "global")[:10]
        collection = str(row["collection"])[:20]

        print(f"{metric:40} {status:26} {value:28} {source:24} {scope:10} {collection:20}")

    print("-" * len(header))

    ok_count = sum(1 for r in rows if r["status"] == "OK")
    ok_overridden_count = sum(1 for r in rows if r["status"] == "OK_OVERRIDDEN")
    ok_derived_count = sum(1 for r in rows if r["status"] == "OK_DERIVED")
    no_data_count = sum(1 for r in rows if r["status"] == "NO_DATA")
    error_count = sum(1 for r in rows if r["status"] == "ERROR")
    skipped_count = sum(1 for r in rows if str(r["status"]).startswith("SKIPPED"))

    print(
        f"OK={ok_count} | "
        f"OK_OVERRIDDEN={ok_overridden_count} | "
        f"OK_DERIVED={ok_derived_count} | "
        f"NO_DATA={no_data_count} | "
        f"ERROR={error_count} | "
        f"SKIPPED={skipped_count}"
    )
    print("=" * 150)

    problem_rows = [r for r in rows if r["status"] in ["ERROR", "NO_DATA"]]

    if problem_rows:
        print()
        print("Metrics with ERROR or NO_DATA")
        print("-" * 150)

        for row in problem_rows:
            print()
            print(f"Metric: {row['metric']}")
            print(f"Status: {row['status']}")
            print(f"Value:  {row['value']}")
            print(f"Error:  {row['error']}")
            print(f"Query:  {row['query']}")

        print("-" * 150)


def main() -> None:
    config = apply_env_overrides(load_yaml(CONFIG_FILE))
    actions = load_yaml(ACTIONS_FILE)
    metrics_catalog = load_yaml(METRICS_FILE)

    expanded_metrics = expand_metrics_catalog(config, metrics_catalog)

    print("P0 Prometheus data reader")
    print(f"Controller:       {config['controller']['name']}")
    print(f"Prometheus URL:   {config['prometheus']['url']}")
    print(f"Actions loaded:   {len(actions.get('actions', {}))}")
    print(f"Metrics loaded:   {len(expanded_metrics)}")
    print(f"Workloads enabled:{len(get_enabled_workloads(config))}")
    print(f"Clusters enabled: {len(get_enabled_clusters(config))}")

    rows = collect_metrics(config, metrics_catalog)
    print_metrics_table(rows)


if __name__ == "__main__":
    main()
