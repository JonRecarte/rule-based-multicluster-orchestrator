#!/usr/bin/env python3
"""
P0 CONTROLLER AUTÓNOMO (p0-controller-auto) — bucle + web en UN SOLO proceso.

Ejecutas SOLO esto:
    python3 auto_controller.py

y arranca a la vez:
  1) El BUCLE de control (hilo de fondo): cada `auto.interval_seconds` (10 s)
     captura métricas REALES de Prometheus, evalúa las 17 reglas y, si alguna
     casa, ACTÚA de verdad (kubectl/Karmada). Sin overrides, sin simulación.
  2) La WEB de trazabilidad: acciones y
     alertas SIEMPRE visibles (con el PORQUÉ: métricas que dispararon), y el
     "latido" de cada ciclo guardado por día y filtrable por rango de fechas.

Persistencia (logs/) — TODO rotado por día (rotación 2026-07-13: un actions.jsonl
único creció 278MB en 4 días y releerlo cada ciclo llevó el bucle de 3,5s a >14s):
  - actions/YYYY-MM-DD.jsonl : acciones (mismo formato que el on-demand; fuente
    del estado stateless). Incluyen `evidence` (el porqué).
  - alerts/YYYY-MM-DD.jsonl  : alertas (ídem).
  - cycles/YYYY-MM-DD.jsonl  : un "latido" por ciclo (resumen).

Un único modo de ejecución (sin flags):
    python3 auto_controller.py

Actuar en real o en "sombra" se decide en config.yaml:
    execution.actuation_enabled: true   -> actúa de verdad (kubectl/Karmada)
    execution.actuation_enabled: false  -> evalúa y registra, NO ejecuta kubectl

Parada limpia con Ctrl-C / SIGTERM: para la web, detiene el bucle tras el ciclo
en curso y sale.
"""

import json
import signal
import sys
import threading
import time
import traceback
from datetime import datetime
from pathlib import Path

from flask import Flask, jsonify, render_template, request

sys.path.insert(0, str(Path(__file__).resolve().parent))

from controller_core import (  # noqa: E402
    ACTIONS_FILE,
    CONFIG_FILE,
    COST_FILE,
    METRICS_FILE,
    RULES_FILE,
    apply_env_overrides,
    configure_timezone,
    get_enabled_clusters,
    get_enabled_workloads,
    load_yaml,
    now_iso,
    run_cycle,
)
from actions_executor import resolve_log_dir  # noqa: E402

BASE_DIR = Path(__file__).resolve().parent
app = Flask(__name__)

# Estado del bucle compartido con la web (solo lectura desde Flask).
_STATE = {"running": False, "cycle": 0, "last_cycle": None, "started_at": None}
_STATE_LOCK = threading.Lock()
_STOP = threading.Event()


# ============================================================
# Config y rutas de logs
# ============================================================

def load_config() -> dict:
    config = apply_env_overrides(load_yaml(CONFIG_FILE))
    # `setdefault` y no asignacion directa: si algun override de entorno ya trajo `cost`, manda
    # el override. Sin la clave, `calculate_cost_context` sale a 0 y H02 queda indisparable.
    # CARGA TOLERANTE a proposito: `cost_config.yaml` es el UNICO fichero OPCIONAL del
    # controller. Si falta, H02 queda indisparable (`cost_metrics_available = 0`) y las otras 16
    # reglas siguen funcionando — que es infinitamente mejor que tumbar el controller entero.
    # POR QUE (medido el 2026-08-25): `load_yaml` LANZA FileNotFoundError, asi que el `or {}` no
    # protegia de nada. Se añadio la clave al ConfigMap pero no su `volumeMount` (se montan uno a
    # uno con subPath), el fichero no llego al pod y el controller entro en CrashLoopBackOff en el
    # arranque. Un fichero opcional no puede ser un punto unico de fallo.
    try:
        config.setdefault("cost", load_yaml(COST_FILE) or {})
    except FileNotFoundError:
        print(f"AVISO: {COST_FILE} no existe; H02 queda indisparable", flush=True)
        config.setdefault("cost", {})
    return config


def cycles_dir(config: dict) -> Path:
    """Carpeta de latidos, junto a actions_dir: logs/cycles/."""
    d = resolve_log_dir(config, "actions_dir", "logs/actions").parent / "cycles"
    d.mkdir(parents=True, exist_ok=True)
    return d


def log_day_files(log_dir: Path, date_from, date_to) -> list:
    """
    Ficheros-día (YYYY-MM-DD.jsonl) de un log rotado cuyo DÍA cae en el rango,
    en orden cronológico. El filtrado fino (hora:min:seg) lo hace después
    iter_lines_in_range dentro de cada fichero de los extremos.
    """
    f_norm = normalize_from(date_from)
    t_norm = normalize_to(date_to)
    day_from = f_norm[:10] if f_norm else None
    day_to = t_norm[:10] if t_norm else None

    out = []
    for f in sorted(log_dir.glob("*.jsonl")):
        if day_from and f.stem < day_from:
            continue
        if day_to and f.stem > day_to:
            continue
        out.append(f)
    return out


def decision_summaries(decisions: list) -> list:
    """Resumen CONTEXTUAL de las decisiones del ciclo, para el latido.

    Motivo (2026-09-08): el latido solo guardaba `rule_ids`, una lista agregada que PIERDE a qué
    workload o cluster pertenece cada decisión. El controller evalúa `client` y `target` en el
    mismo ciclo, así que en un run de S6f sobre `target` un B01 de `client` aparecía en los
    primeros latidos y `compute_kpis.py` lo tomaba por la detección del fallo de `target`:
    `t_detect_s` de 0-1 s cuando la detección real (B02 de `target`) llegaba en t+20 s.

    Se guarda SOLO el contexto necesario para atribuir la decisión —ni evidencia ni acciones, que
    ya viven en `logs/actions/`— deduplicado por (rule_id, scope, workload_id, cluster_id) y
    ordenado para que el latido sea estable y diffable.

    `workload_id` y `cluster_id` se conservan como `None` cuando no aplican: un `""` sería
    indistinguible de un identificador vacío y rompería el filtrado por igualdad exacta.

    `rule_ids` se mantiene intacto y en el mismo formato: lo consumen la API, la web y los
    latidos históricos.
    """

    vistos = set()
    resumen = []

    for d in decisions:
        clave = (d.get("rule_id"), d.get("scope"), d.get("workload_id"), d.get("cluster_id"))
        if clave in vistos:
            continue
        vistos.add(clave)
        resumen.append({
            "rule_id": clave[0],
            "scope": clave[1],
            "workload_id": clave[2],
            "cluster_id": clave[3],
        })

    # Orden estable; `None` no es comparable con str, así que se normaliza solo para ORDENAR
    # (el valor emitido sigue siendo None).
    resumen.sort(key=lambda r: (r["rule_id"] or "", r["scope"] or "",
                                r["workload_id"] or "", r["cluster_id"] or ""))
    return resumen


def hysteresis_summary(decision_result: dict) -> list:
    """Resumen CONTEXTUAL de la histéresis de A01-A04 para el latido.

    Motivo (2026-09-10): con la histéresis, `rule_ids` y `decision_summaries` dejan de
    contar toda la historia. Una regla puede estar bloqueando SIN que su condición
    instantánea case (estado RECOVERING), o bloquear provisionalmente antes de estar
    confirmada (PENDING_ACTIVATION). Sin este campo, al auditar una campaña sería
    imposible distinguir "A03 volvió a disparar" de "A03 sigue sin soltarse", que son
    diagnósticos MUY distintos.

    Se guarda solo el contexto: ni evidencia ni snapshots —el fichero de estado y
    `logs/actions/` ya los tienen—. Ordenado para que el latido sea diffable.

    `rule_ids`, `decision_summaries` y el resto de campos históricos se mantienen
    intactos: los consumen la API, la web, `compute_kpis.py` y los latidos antiguos.
    """

    resumen = decision_result.get("hysteresis") or []

    return sorted(
        (
            {
                "rule_id": r.get("rule_id"),
                "cluster_id": r.get("cluster_id"),
                "state": r.get("state"),
                "raw_status": r.get("raw_status"),
                "recovery_status": r.get("recovery_status"),
                "effective": r.get("effective"),
                "provisional": r.get("provisional"),
                "held_by_hysteresis": r.get("held_by_hysteresis"),
                "bad_samples": r.get("bad_samples"),
                "recovery_samples": r.get("recovery_samples"),
                "state_since": r.get("state_since"),
                # `transition` solo lleva valor en el ciclo en que ocurre; `last_transition`
                # conserva el histórico. Publicar el histórico como si fuera del ciclo hacía
                # que una activación antigua reapareciese en cada latido posterior.
                "transition": r.get("transition"),
                "last_transition": r.get("last_transition"),
                # Origen del EPISODIO: no lo reinicia una recaída, así que
                # `timestamp - activated_at` mide lo que de verdad lleva puesto el guard.
                "activated_at": r.get("activated_at"),
                "last_reactivated_at": r.get("last_reactivated_at"),
            }
            for r in resumen
        ),
        key=lambda r: (r["rule_id"] or "", r["cluster_id"] or ""),
    )


def write_heartbeat(config: dict, record: dict) -> None:
    """Un fichero por día (hora local): logs/cycles/YYYY-MM-DD.jsonl."""
    day = str(record.get("timestamp", ""))[:10] or "unknown"
    path = cycles_dir(config) / f"{day}.jsonl"
    with open(path, "a", encoding="utf-8") as f:
        f.write(json.dumps(record, ensure_ascii=False) + "\n")


# ============================================================
# Lectura de logs para la web
# ============================================================

ALLOWED_PAGE_SIZES = (20, 50, 100)


_TS_KEY = '"timestamp": "'


def normalize_from(v):
    """Rango 'desde': acepta fecha (YYYY-MM-DD), fecha+hora con o sin segundos."""
    if not v:
        return None
    if len(v) == 10:
        return v + "T00:00:00"
    if len(v) == 16:
        return v + ":00"
    return v[:19]


def normalize_to(v):
    """Rango 'hasta': el extremo se rellena al final del periodo (inclusive)."""
    if not v:
        return None
    if len(v) == 10:
        return v + "T23:59:59"
    if len(v) == 16:
        return v + ":59"
    return v[:19]


def _line_ts(line: str):
    """Timestamp (YYYY-MM-DDTHH:MM:SS) de una línea JSONL SIN parsear el JSON."""
    i = line.find(_TS_KEY)
    if i < 0:
        return None
    j = i + len(_TS_KEY)
    return line[j:j + 19]


def iter_lines_in_range(path: Path, date_from, date_to):
    """
    Itera las líneas de un JSONL filtrando por fecha+hora con un chequeo de
    string ANTES de parsear JSON. Clave para logs grandes: tras días de bucle,
    el log de un día puede pesar decenas de MB; cargarlo entero + parsearlo por
    petición reventaba la memoria del pod (OOMKilled, visto el 2026-07-13 con
    266MB/208k líneas). Esto mantiene el coste acotado al rango pedido.
    """

    f_norm = normalize_from(date_from)
    t_norm = normalize_to(date_to)

    if not path.exists():
        return
    with open(path, "r", encoding="utf-8", errors="replace") as f:
        for line in f:
            line = line.strip()
            if not line:
                continue
            ts = _line_ts(line)
            if ts is None:
                continue
            if f_norm and ts < f_norm:
                continue
            if t_norm and ts > t_norm:
                continue
            yield line


def read_jsonl_all(path: Path) -> list:
    """Todas las líneas de un JSONL (tolerante a corruptas)."""
    if not path.exists():
        return []
    out = []
    with open(path, "r", encoding="utf-8", errors="replace") as f:
        for line in f:
            line = line.strip()
            if not line:
                continue
            try:
                out.append(json.loads(line))
            except json.JSONDecodeError:
                continue
    return out


def in_date_range(record: dict, date_from, date_to) -> bool:
    """Filtra por la fecha (YYYY-MM-DD) del timestamp del registro."""
    day = str(record.get("timestamp", ""))[:10]
    if date_from and day < date_from:
        return False
    if date_to and day > date_to:
        return False
    return True


def paginate(items: list, page: int, page_size: int) -> dict:
    """Envelope de paginación (items ya ordenados; reciente primero). Páginas de page_size."""
    if page_size not in ALLOWED_PAGE_SIZES:
        page_size = 20
    total = len(items)
    total_pages = max(1, (total + page_size - 1) // page_size)
    page = min(max(1, page), total_pages)
    start = (page - 1) * page_size
    return {
        "items": items[start:start + page_size],
        "page": page,
        "page_size": page_size,
        "total": total,
        "total_pages": total_pages,
    }


def read_heartbeats(config: dict, date_from, date_to) -> list:
    """
    Latidos en el rango [from, to] con precisión de HORA, reciente primero.
    Selecciona los ficheros por día (YYYY-MM-DD.jsonl) y filtra los registros
    por timestamp completo dentro de cada fichero.
    """
    f_norm = normalize_from(date_from)
    t_norm = normalize_to(date_to)
    day_from = f_norm[:10] if f_norm else None
    day_to = t_norm[:10] if t_norm else None

    records = []
    for f in sorted(cycles_dir(config).glob("*.jsonl")):
        day = f.stem
        if day_from and day < day_from:
            continue
        if day_to and day > day_to:
            continue
        for rec in read_jsonl_all(f):
            ts = str(rec.get("timestamp", ""))[:19]
            if f_norm and ts < f_norm:
                continue
            if t_norm and ts > t_norm:
                continue
            records.append(rec)
    records.reverse()
    return records


def heartbeat_dates(config: dict) -> list:
    return sorted((f.stem for f in cycles_dir(config).glob("*.jsonl")), reverse=True)


# ============================================================
# El bucle de control
# ============================================================

def control_loop(config, rules_data, metrics_catalog, actions_catalog, interval, verbose) -> None:
    with _STATE_LOCK:
        _STATE["running"] = True
        _STATE["started_at"] = now_iso()

    cycle = 0
    while not _STOP.is_set():
        cycle += 1
        started = time.perf_counter()
        record = {"timestamp": now_iso(), "cycle": cycle}

        try:
            result = run_cycle(config, rules_data, metrics_catalog, actions_catalog, verbose=verbose)
            decisions = result["decision_result"].get("decisions", [])
            results = result.get("action_results", [])
            executed = sum(1 for r in results if r.get("executed"))
            blocked = sum(1 for r in results if r.get("blocked"))
            rule_ids = sorted({d.get("rule_id") for d in decisions})
            record.update({
                "duration_ms": result["duration_ms"],
                "actuation_enabled": result["actuation_enabled"],
                "decision_count": len(decisions),
                "rule_ids": rule_ids,
                "decision_summaries": decision_summaries(decisions),
                "hysteresis": hysteresis_summary(result["decision_result"]),
                "actions_executed": executed,
                "actions_blocked": blocked,
                "error": None,
            })
            print(
                f"[{record['timestamp']}] ciclo #{cycle}: {len(decisions)} decisión(es) {rule_ids} "
                f"| acciones exec={executed} bloqueadas={blocked} | {result['duration_ms']}ms",
                flush=True,
            )
        except Exception:
            record.update({
                "duration_ms": round((time.perf_counter() - started) * 1000, 3),
                "actuation_enabled": bool(config.get("execution", {}).get("actuation_enabled", False)),
                "decision_count": 0, "rule_ids": [], "decision_summaries": [],
                "hysteresis": [],
                "actions_executed": 0, "actions_blocked": 0,
                "error": traceback.format_exc(),
            })
            print(f"[{record['timestamp']}] ciclo #{cycle} ERROR (detalle en el latido)", flush=True)

        try:
            write_heartbeat(config, record)
        except Exception:
            print(f"[{now_iso()}] aviso: no se pudo escribir el latido", flush=True)

        with _STATE_LOCK:
            _STATE["cycle"] = cycle
            _STATE["last_cycle"] = record

        # Espera interrumpible hasta el siguiente tick (sin solaparse).
        _STOP.wait(max(0.0, interval - (time.perf_counter() - started)))

    with _STATE_LOCK:
        _STATE["running"] = False


# ============================================================
# Web (Flask) — solo lectura de logs
# ============================================================

@app.get("/")
def index():
    return render_template("index.html")


@app.get("/api/state")
def api_state():
    config = load_config()
    with _STATE_LOCK:
        loop_state = dict(_STATE)
    return jsonify({
        "controller": config.get("controller", {}).get("name"),
        "prometheus_url": config.get("prometheus", {}).get("url"),
        "actuation_enabled": bool(config.get("execution", {}).get("actuation_enabled", False)),
        "loop_enabled": bool(config.get("auto", {}).get("loop_enabled", True)),
        "interval_seconds": float(config.get("auto", {}).get("interval_seconds", 10)),
        "clusters": list(get_enabled_clusters(config)),
        "workloads": list(get_enabled_workloads(config)),
        "loop": loop_state,
        "dates": heartbeat_dates(config),
    })


# Caché de consultas: clave = (endpoint, filtros) -> (firma del fichero, respuesta).
# La firma es (mtime, tamaño): si el log no ha cambiado, la misma consulta se sirve
# al instante. Crítico porque el auto-refresco de la web repite la misma consulta
# cada pocos segundos y con logs de días el parseo repetido saturaba la CPU del pod.
_QUERY_CACHE: dict = {}
_QUERY_CACHE_MAX = 64


def _file_sig(path: Path):
    try:
        st = path.stat()
        return (st.st_mtime_ns, st.st_size)
    except OSError:
        return None


def _files_sig(paths: list) -> tuple:
    """Firma de un CONJUNTO de ficheros-día: cambia si cambia cualquiera (o la lista)."""
    return tuple((str(p), _file_sig(p)) for p in paths)


def cache_get(key, sig):
    hit = _QUERY_CACHE.get(key)
    if hit and hit[0] == sig:
        return hit[1]
    return None


def cache_put(key, sig, value):
    if len(_QUERY_CACHE) >= _QUERY_CACHE_MAX:
        _QUERY_CACHE.pop(next(iter(_QUERY_CACHE)))
    _QUERY_CACHE[key] = (sig, value)


def paged_flat_log(log_key: str, default_dir: str):
    """
    Log rotado por día (actions/alerts) filtrado por rango de fecha y paginado.

    Eficiente con logs grandes: selecciona SOLO los ficheros-día del rango,
    filtra líneas por fecha SIN parsear (streaming), y solo hace json.loads de
    las líneas de la página pedida (los ficheros son append-only y se recorren
    por día, así que el conjunto ya está en orden cronológico; página 1 = el final).
    """
    cfg = load_config()
    date_from = request.args.get("from")
    date_to = request.args.get("to")
    page = request.args.get("page", default=1, type=int)
    page_size = request.args.get("page_size", default=20, type=int)
    if page_size not in ALLOWED_PAGE_SIZES:
        page_size = 20

    files = log_day_files(resolve_log_dir(cfg, log_key, default_dir), date_from, date_to)
    sig = _files_sig(files)
    key = ("log", log_key, date_from, date_to, page, page_size)
    cached = cache_get(key, sig)
    if cached is not None:
        return jsonify(cached)

    lines = []  # strings, cronológico (ficheros-día en orden + append-only)
    for f in files:
        lines.extend(iter_lines_in_range(f, date_from, date_to))
    total = len(lines)
    total_pages = max(1, (total + page_size - 1) // page_size)
    page = min(max(1, page), total_pages)

    # reciente primero: la página 1 es el final del fichero
    end = total - (page - 1) * page_size
    start = max(0, end - page_size)
    items = []
    for line in reversed(lines[start:end]):
        try:
            items.append(json.loads(line))
        except json.JSONDecodeError:
            continue

    payload = {"items": items, "page": page, "page_size": page_size,
               "total": total, "total_pages": total_pages}
    cache_put(key, sig, payload)
    return jsonify(payload)


@app.get("/api/logs/actions")
def api_actions():
    return paged_flat_log("actions_dir", "logs/actions")


@app.get("/api/logs/alerts")
def api_alerts():
    return paged_flat_log("alerts_dir", "logs/alerts")


@app.get("/api/heartbeat")
def api_heartbeat():
    page = request.args.get("page", default=1, type=int)
    page_size = request.args.get("page_size", default=20, type=int)
    records = read_heartbeats(load_config(), request.args.get("from"), request.args.get("to"))
    return jsonify(paginate(records, page, page_size))


def build_episode_summary(records: list, gap_seconds: float = 60.0) -> list:
    """
    Colapsa las acciones en EPISODIOS por SITUACIÓN: un episodio son ciclos
    consecutivos con la MISMA FIRMA (mismo conjunto afectado->reglas). Si la
    situación cambia (aparece o desaparece una regla o un afectado), se abre un
    episodio nuevo aunque no haya hueco temporal — así situaciones distintas no
    quedan fundidas en una sola fila. Un hueco > gap_seconds también corta.
    """

    # 1) agrupar registros por CICLO real = ráfaga de escritura (las acciones de
    # un mismo ciclo se escriben en <1s pero pueden cruzar el cambio de segundo;
    # huecos <=3s pertenecen al mismo ciclo — el bucle corre cada ~10s).
    parsed = []
    for r in records:
        try:
            parsed.append((datetime.fromisoformat(r.get("timestamp", "")), r))
        except (TypeError, ValueError):
            continue
    parsed.sort(key=lambda x: x[0])

    bursts = []
    cur = None
    for t, r in parsed:
        if cur and (t - cur["last"]).total_seconds() <= 3.0:
            cur["last"] = t
            cur["recs"].append(r)
        else:
            if cur:
                bursts.append(cur)
            cur = {"first": t, "last": t, "recs": [r]}
    if cur:
        bursts.append(cur)

    # 2) episodios: ciclos (ráfagas) consecutivos con la MISMA FIRMA y sin hueco grande
    groups = []
    cur = None
    for b in bursts:
        sig = frozenset(
            (r.get("workload_id") or r.get("cluster_id") or "global", r.get("rule_id"))
            for r in b["recs"]
        )
        if cur and cur["sig"] == sig and (b["first"] - cur["last"]).total_seconds() <= gap_seconds:
            cur["last"] = b["last"]
            cur["burst_starts"].append(b["first"])
            cur["recs"].extend(b["recs"])
        else:
            if cur:
                groups.append(cur)
            cur = {"sig": sig, "first": b["first"], "last": b["last"],
                   "burst_starts": [b["first"]], "recs": list(b["recs"])}
    if cur:
        groups.append(cur)

    # Partición POR DÍA: un episodio que cruza medianoche produce un segmento por
    # cada día que toca (con marcas continues_from/continues_to), de modo que el
    # resumen se lee día a día — sin esto, un episodio de 87h quedaba colgado solo
    # del día en que empezó y los días intermedios parecían "vacíos".
    episodes = []
    for g in groups:
        by_day = {}
        for r in g["recs"]:
            by_day.setdefault(str(r.get("timestamp", ""))[:10], []).append(r)
        days = sorted(by_day)
        episode_total = round((g["last"] - g["first"]).total_seconds(), 1)

        for di, day in enumerate(days):
            recs = by_day[day]
            targets = {}
            executed = blocked = 0
            for r in recs:
                target = r.get("workload_id") or r.get("cluster_id") or "global"
                targets.setdefault(target, set()).add(r.get("rule_id"))
                res = r.get("result") or {}
                if res.get("blocked"):
                    blocked += 1
                elif res.get("executed"):
                    executed += 1
            day_cycles = sum(1 for b in g["burst_starts"] if b.date().isoformat() == day)
            try:
                seg_dur = round((datetime.fromisoformat(recs[-1]["timestamp"])
                                 - datetime.fromisoformat(recs[0]["timestamp"])).total_seconds(), 1)
            except (TypeError, ValueError):
                seg_dur = 0.0
            episodes.append({
                "date": day,
                "start": recs[0]["timestamp"],
                "end": recs[-1]["timestamp"],
                "duration_seconds": seg_dur,
                "episode_total_seconds": episode_total,
                "continues_from": di > 0,
                "continues_to": di < len(days) - 1,
                "cycles": day_cycles,
                "actions_total": len(recs),
                "actions_executed": executed,
                "actions_blocked": blocked,
                "targets": [
                    {"target": t, "rules": sorted(rs)} for t, rs in sorted(targets.items())
                ],
            })

    episodes.sort(key=lambda e: e["start"], reverse=True)  # reciente primero
    return episodes


@app.get("/api/summary")
def api_summary():
    cfg = load_config()
    date_from = request.args.get("from")
    date_to = request.args.get("to")
    page = request.args.get("page", default=1, type=int)
    page_size = request.args.get("page_size", default=20, type=int)
    files = log_day_files(resolve_log_dir(cfg, "actions_dir", "logs/actions"), date_from, date_to)
    sig = _files_sig(files)
    key = ("summary", date_from, date_to, page, page_size)
    cached = cache_get(key, sig)
    if cached is not None:
        return jsonify(cached)

    # Streaming + registros REDUCIDOS (solo los campos que usa el resumen): la
    # memoria queda acotada aunque el rango cubra cientos de miles de acciones.
    reduced = []
    for f in files:
        for line in iter_lines_in_range(f, date_from, date_to):
            try:
                e = json.loads(line)
            except json.JSONDecodeError:
                continue
            res = e.get("result") or {}
            reduced.append({
                "timestamp": e.get("timestamp"),
                "rule_id": e.get("rule_id"),
                "workload_id": e.get("workload_id"),
                "cluster_id": e.get("cluster_id"),
                "result": {"executed": bool(res.get("executed")), "blocked": bool(res.get("blocked"))},
            })

    payload = paginate(build_episode_summary(reduced), page, page_size)
    cache_put(key, sig, payload)
    return jsonify(payload)


@app.get("/healthz")
def api_healthz():
    """
    Liveness para k8s: 503 si el bucle está habilitado pero lleva más de
    auto.healthz_stale_seconds sin completar un ciclo (bucle colgado -> el
    kubelet reinicia el pod). En modo visor (loop_enabled=false) siempre sano.
    """

    config = load_config()

    if not bool(config.get("auto", {}).get("loop_enabled", True)):
        return jsonify({"status": "ok", "mode": "viewer-only"})

    stale_after = float(config.get("auto", {}).get("healthz_stale_seconds", 180))

    with _STATE_LOCK:
        last = _STATE.get("last_cycle")
        started_at = _STATE.get("started_at")

    def age_of(ts):
        try:
            return (datetime.now().astimezone() - datetime.fromisoformat(ts)).total_seconds()
        except (TypeError, ValueError):
            return None

    if last is None:
        # Arranque: sin primer ciclo aún. Sano salvo que llevemos demasiado así
        # (bucle muerto antes del primer ciclo).
        boot_age = age_of(started_at)
        if boot_age is not None and boot_age > stale_after:
            return jsonify({"status": "stale", "mode": "starting", "age_seconds": boot_age}), 503
        return jsonify({"status": "ok", "mode": "starting"})

    age = age_of(last.get("timestamp"))

    if age is None or age > stale_after:
        return jsonify({"status": "stale", "last_cycle_age_seconds": age, "threshold": stale_after}), 503

    return jsonify({"status": "ok", "last_cycle_age_seconds": round(age, 1)})


# ============================================================
# Arranque
# ============================================================

def print_banner(config: dict, interval: float, port: int, loop_enabled: bool) -> None:
    actuation = bool(config.get("execution", {}).get("actuation_enabled", False))
    print("=" * 74, flush=True)
    print(f"[{now_iso()}] P0 CONTROLLER AUTÓNOMO", flush=True)
    if loop_enabled:
        print(
            "  BUCLE: ACTIVO (evalúa cada ciclo) · ACTUACIÓN REAL: "
            + ("SÍ — kubectl/Karmada"
               if actuation
               else "NO (sombra) — execution.actuation_enabled=false"),
            flush=True,
        )
        print(f"  interval:   {interval}s   prometheus: {config.get('prometheus', {}).get('url')}", flush=True)
        print(f"  clusters:   {list(get_enabled_clusters(config))}   workloads: {list(get_enabled_workloads(config))}", flush=True)
    else:
        print("  BUCLE: DESACTIVADO (auto.loop_enabled=false) — SOLO VISOR de logs/, no evalúa ni actúa", flush=True)
    print(f"  WEB (trazabilidad): http://0.0.0.0:{port}", flush=True)
    print("  Ctrl-C / SIGTERM para parar.", flush=True)
    print("=" * 74, flush=True)


def main() -> int:
    config = load_config()
    configure_timezone(config)

    interval = float(config.get("auto", {}).get("interval_seconds", 10))
    port = int(config.get("auto", {}).get("viewer_port", 8090))
    loop_enabled = bool(config.get("auto", {}).get("loop_enabled", True))
    rules_data = load_yaml(RULES_FILE)
    metrics_catalog = load_yaml(METRICS_FILE)
    actions_catalog = load_yaml(ACTIONS_FILE).get("actions", {})

    print_banner(config, interval, port, loop_enabled)

    # La web (Flask) SIEMPRE se sirve (lee de logs/, independiente del bucle).
    # El bucle de control solo arranca si auto.loop_enabled=true.
    loop_thread = None
    if loop_enabled:
        loop_thread = threading.Thread(
            target=control_loop,
            args=(config, rules_data, metrics_catalog, actions_catalog, interval, False),
            name="control-loop", daemon=True,
        )
        loop_thread.start()

    # SIGTERM (p. ej. systemd stop) -> se comporta como Ctrl-C: sale de app.run
    # y el finally detiene el bucle limpiamente.
    def _on_sigterm(signum, frame):
        raise KeyboardInterrupt

    signal.signal(signal.SIGTERM, _on_sigterm)

    try:
        app.run(host="0.0.0.0", port=port, threaded=True)
    except KeyboardInterrupt:
        pass
    finally:
        _STOP.set()
        if loop_thread:
            loop_thread.join(timeout=interval + 10)
        print(f"[{now_iso()}] Detenido.", flush=True)

    return 0


if __name__ == "__main__":
    sys.exit(main())
