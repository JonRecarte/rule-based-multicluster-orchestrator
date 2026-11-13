"""
Histeresis bidireccional, persistente y contextual de los guardrails A01-A04.

POR QUE EXISTE
--------------
Hasta el 2026-09-10 A01-A04 se evaluaban de forma INSTANTANEA en cada ciclo de 10 s: la
condicion casaba, se emitia el bloqueo, y en el momento en que una sola muestra volvia a
parecer sana el guard desaparecia. Un `node_ready` que parpadea un scrape, un
`kube_state_metrics_up` que se cae y vuelve, o un pico de CPU que baja de 80 % durante diez
segundos abrian una ventana en la que la escalera de remediacion podia actuar sobre una
infraestructura que seguia inestable. Se midio en las campanas de S6f: A01 aparecia y
desaparecia entre latidos consecutivos.

Esto NO es un cooldown. Un cooldown espera X segundos a ciegas. Aqui el controller exige
EVIDENCIA CONSECUTIVA en las dos direcciones:

  - para CONFIRMAR una regla: N muestras malas seguidas y una duracion minima;
  - para SOLTARLA: M muestras sanas seguidas y una duracion minima, contra un umbral de
    salida MAS EXIGENTE que el de entrada (banda intermedia).

Y no es una espera fija: una recaida reinicia la cuenta.

DONDE SE SITUA
--------------
    Prometheus
      -> evaluacion instantanea de reglas (evaluate_rules)
      -> MOTOR DE HISTERESIS (este modulo)
      -> decisiones efectivas
      -> actions_executor

Es una capa GENERICA. Solo actua sobre las reglas que declaran una seccion `hysteresis` en
`rules.yaml`; el resto (B01-H02) atraviesa la capa sin tocarse, con exactamente el mismo
comportamiento que antes.

MAQUINA DE ESTADOS por (rule_id, cluster_id)
--------------------------------------------
    NORMAL --entrada TRUE--> PENDING_ACTIVATION --N malas + T_in--> ACTIVE
       ^                            |                                  |
       |                       entrada FALSE                     recuperacion TRUE
       |                            |                                  v
       +----------------------------+                             RECOVERING
       ^                                                               |
       +---------------- M sanas + T_out ------------------------------+

No existe transicion directa ACTIVE -> NORMAL: una regla activa SIEMPRE pasa por
RECOVERING. Es la propiedad que impide que un reinicio del controller, o una muestra sana
aislada, liberen un guard.

Durante PENDING_ACTIVATION el guard YA bloquea (bloqueo PROVISIONAL): la duda se resuelve a
favor de la seguridad. Lo que todavia no se emite es la alerta como incidencia confirmada.
Durante RECOVERING el guard SIGUE bloqueando: una regla en recuperacion es una regla
efectiva.

POLITICA DE UNKNOWN
-------------------
La evaluacion es TERNARIA (TRUE / FALSE / UNKNOWN) porque `NO_DATA` no es lo mismo que
"refutado". `UNKNOWN` NUNCA confirma una activacion y NUNCA cuenta como recuperacion:

  - NORMAL          + UNKNOWN -> NORMAL. No se activa por falta de datos; esa laguna la
                                 cubre A02, que es precisamente la regla de observabilidad.
  - PENDING         + UNKNOWN -> sigue PENDING, rompe la racha, MANTIENE el bloqueo
                                 provisional hasta tener una muestra valida.
  - ACTIVE          + UNKNOWN -> sigue ACTIVE.
  - RECOVERING      + UNKNOWN -> sigue RECOVERING, cancela la racha de recuperacion.

Es decir: el desconocimiento nunca abre la puerta, solo puede mantenerla cerrada.

PERSISTENCIA
------------
El estado vive en `files.guard_hysteresis_state_file` (JSON), por (rule_id, cluster_id), y
sobrevive a reinicios. Se escribe ATOMICAMENTE (fichero temporal + os.replace) bajo un
cerrojo `flock` para que el Flask on-demand no pueda pisar un ciclo en curso. Fail-closed:
un fichero corrupto o un error de E/S ABORTA el ciclo antes del ejecutor. Nunca se
reinicializa un estado corrupto en silencio, porque hacerlo liberaria todos los guards.

El autonomo y el on-demand NO comparten fichero: cada uno resuelve la ruta relativa contra
su propio directorio.
"""

import fcntl
import json
import math
import os
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable

BASE_DIR = Path(__file__).resolve().parent


# ============================================================
# Vocabulario
# ============================================================

# Evaluacion ternaria.
TRUE = "TRUE"
FALSE = "FALSE"
UNKNOWN = "UNKNOWN"

# Estados de la maquina.
NORMAL = "NORMAL"
PENDING_ACTIVATION = "PENDING_ACTIVATION"
ACTIVE = "ACTIVE"
RECOVERING = "RECOVERING"

ESTADOS = (NORMAL, PENDING_ACTIVATION, ACTIVE, RECOVERING)

# Estados en los que el guard TIENE EFECTO sobre el ejecutor.
ESTADOS_EFECTIVOS = (PENDING_ACTIVATION, ACTIVE, RECOVERING)

# Acciones que SON el guard. Durante el bloqueo provisional solo se emiten estas: A01-A03
# aportan BLOCK_ACTUATION y A04 aporta BLOCK_NON_RELIEF_ACTIONS (con su allow-list intacta).
# ALERT_ONLY queda fuera a proposito: una sospecha todavia no es una incidencia confirmada.
GUARD_ACTION_TYPES = (
    "BLOCK_ACTUATION",
    "BLOCK_NON_RELIEF_ACTIONS",
    "BLOCK_RESTART",
    "LOCK_POLICY_TEMPORARILY",
)

# Version del formato del fichero de estado.
STATE_VERSION = 1

# Valores por defecto si `rules.yaml` no los declara. Estan aqui y no en `config.yaml`
# a proposito: son LOGICA de la regla, no ajuste operativo del despliegue.
DEFAULTS = {
    "enter_consecutive_samples": 3,
    "enter_minimum_duration_seconds": 20,
    "exit_consecutive_samples": 6,
    "exit_minimum_duration_seconds": 50,
    "max_sample_gap_seconds": 30,
    "pending_entry_policy": "APPLY_GUARD_ONLY",
    "unknown_policy": "HOLD_IF_ACTIVE",
}

POLITICAS_PENDIENTE = ("APPLY_GUARD_ONLY",)
POLITICAS_UNKNOWN = ("HOLD_IF_ACTIVE",)


# Operadores que el evaluador de condiciones sabe aplicar. Se declaran aqui para poder
# VALIDAR el arbol de `exit.conditions` en la carga sin importar `controller_core` ni
# `p0_controller` (import circular). `test_controller_parity` comprueba que esta lista sigue
# coincidiendo con la del motor: si alguien anade un operador alli y no aqui, un YAML valido
# seria rechazado, y al reves un operador inexistente pasaria la validacion.
OPERADORES_SOPORTADOS = ("==", "!=", ">", ">=", "<", "<=", "in", "not_in")

# Claves que pueden aportar el operando derecho de una hoja.
OPERANDOS_DERECHOS = ("value", "value_metric", "value_metric_ref")


class HysteresisStateError(RuntimeError):
    """Fallo de carga, cerrojo o escritura del estado. SIEMPRE aborta el ciclo.

    Se distingue de cualquier otra excepcion para que el integrador pueda decir con
    precision, en el latido, que el ciclo no actuo porque la histeresis no pudo garantizar
    su estado — y no por un fallo de Prometheus o del ejecutor.
    """


# ============================================================
# Evaluacion ternaria
# ============================================================

def ternary_all(estados: list[str]) -> str:
    """`all`: algun FALSE -> FALSE; sin FALSE pero con UNKNOWN -> UNKNOWN; si no TRUE."""
    if FALSE in estados:
        return FALSE
    if UNKNOWN in estados:
        return UNKNOWN
    return TRUE


def ternary_any(estados: list[str]) -> str:
    """`any`: algun TRUE -> TRUE; sin TRUE pero con UNKNOWN -> UNKNOWN; si no FALSE."""
    if TRUE in estados:
        return TRUE
    if UNKNOWN in estados:
        return UNKNOWN
    return FALSE


def ternary_not(estado: str) -> str:
    """`not`: TRUE<->FALSE, y UNKNOWN se propaga (negar lo que no se sabe no lo hace saber)."""
    if estado == TRUE:
        return FALSE
    if estado == FALSE:
        return TRUE
    return UNKNOWN


def evaluate_ternary(
    conditions: Any,
    leaf_evaluator: Callable[[dict], tuple[str, dict]],
) -> tuple[str, list[dict]]:
    """
    Recorre el MISMO arbol de condiciones que `evaluate_conditions`, pero en logica ternaria.

    `leaf_evaluator(condition) -> (TRUE|FALSE|UNKNOWN, evidence)` lo aporta quien llama: es
    la unica pieza que necesita conocer `metric_values`, el workload y el cluster, y asi
    este modulo no depende de `controller_core` ni de `p0_controller` (evita el import
    circular y permite que las dos copias sean byte a byte identicas).

    Una lista suelta se combina con `all`, igual que en el evaluador booleano.
    """

    if isinstance(conditions, list):
        estados, evidencia = [], []
        for item in conditions:
            estado, ev = evaluate_ternary(item, leaf_evaluator)
            estados.append(estado)
            evidencia.extend(ev)
        return ternary_all(estados), evidencia

    if not isinstance(conditions, dict):
        raise ValueError(f"Invalid condition block: {conditions}")

    for bloque, combinador in (("all", ternary_all), ("any", ternary_any)):
        if bloque in conditions:
            estados, evidencia = [], []
            for item in conditions[bloque]:
                estado, ev = evaluate_ternary(item, leaf_evaluator)
                estados.append(estado)
                evidencia.extend(ev)
            return combinador(estados), evidencia

    if "not" in conditions:
        estado, evidencia = evaluate_ternary(conditions["not"], leaf_evaluator)
        return ternary_not(estado), evidencia

    if "metric" in conditions or "metric_ref" in conditions:
        estado, evidencia = leaf_evaluator(conditions)
        return estado, [evidencia]

    raise ValueError(f"Invalid condition block: {conditions}")


# ============================================================
# Configuracion de histeresis de una regla
# ============================================================

def _entero_minimo(valor: Any, rule_id: str, parametro: str, minimo: int) -> int:
    """Entero >= minimo. Rechaza booleanos y decimales SIN truncarlos.

    `int(2.5)` daria 2 en silencio: la regla se confirmaria con dos muestras en vez de con
    las tres que el YAML aparenta pedir. Y `True` es un `int` en Python, asi que
    `consecutive_samples: true` habria pasado como 1.
    """

    if isinstance(valor, bool) or not isinstance(valor, int):
        raise ValueError(
            f"{rule_id}: hysteresis.{parametro} debe ser un ENTERO >= {minimo}; "
            f"recibido {valor!r} ({type(valor).__name__}). No se trunca ni se convierte: "
            "un 2.5 silenciosamente truncado cambiaria el criterio de la regla."
        )

    if valor < minimo:
        raise ValueError(
            f"{rule_id}: hysteresis.{parametro} = {valor}; debe ser >= {minimo}. "
            "Con 0 muestras la transicion seria inmediata y la histeresis no existiria."
        )

    return valor


def _segundos_positivos(valor: Any, rule_id: str, parametro: str) -> float:
    """Numero FINITO y estrictamente positivo. Rechaza booleanos, inf y NaN.

    `inf` haria la transicion inalcanzable —un guard que no se suelta nunca, o que no se
    confirma nunca— y `NaN` es peor: toda comparacion con el es falsa, asi que el fallo
    seria silencioso y solo se notaria al auditar la campana.
    """

    if isinstance(valor, bool) or not isinstance(valor, (int, float)):
        raise ValueError(
            f"{rule_id}: hysteresis.{parametro} debe ser un numero de segundos; "
            f"recibido {valor!r} ({type(valor).__name__})."
        )

    numero = float(valor)

    if not math.isfinite(numero):
        raise ValueError(
            f"{rule_id}: hysteresis.{parametro} = {valor!r} no es finito. Un umbral "
            "infinito o NaN vuelve la transicion inalcanzable sin ningun error visible."
        )

    if numero <= 0:
        raise ValueError(
            f"{rule_id}: hysteresis.{parametro} = {numero}; debe ser > 0."
        )

    return numero


def validate_condition_tree(
    conditions: Any, rule_id: str, campo: str = "hysteresis.exit.conditions", ruta: str = "",
) -> None:
    """Valida que un arbol de condiciones sea EVALUABLE, sin necesitar metricas.

    Comprueba lo mismo que recorre `evaluate_ternary`, y falla en la carga en vez de en
    mitad de un ciclo. Importa porque `exit.conditions` es la unica salida de ACTIVE: un
    arbol roto haria que cada ciclo lanzase al evaluar la recuperacion y, con la politica
    fail-closed, el controller no volveria a actuar hasta que alguien arreglase el YAML.
    """

    donde = f"{campo}{ruta}"

    if isinstance(conditions, list):
        if not conditions:
            raise ValueError(f"{rule_id}: {donde} es una lista VACIA")
        for i, item in enumerate(conditions):
            validate_condition_tree(item, rule_id, campo, f"{ruta}[{i}]")
        return

    if not isinstance(conditions, dict):
        raise ValueError(
            f"{rule_id}: {donde} no es un bloque de condicion valido: {conditions!r}"
        )

    for bloque in ("all", "any"):
        if bloque in conditions:
            hijos = conditions[bloque]
            if not isinstance(hijos, list) or not hijos:
                raise ValueError(
                    f"{rule_id}: {donde}.{bloque} debe ser una lista NO vacia; "
                    f"recibido {hijos!r}"
                )
            for i, item in enumerate(hijos):
                validate_condition_tree(item, rule_id, campo, f"{ruta}.{bloque}[{i}]")
            return

    if "not" in conditions:
        validate_condition_tree(conditions["not"], rule_id, campo, f"{ruta}.not")
        return

    if "metric" in conditions or "metric_ref" in conditions:
        operador = conditions.get("operator")
        if operador is None:
            raise ValueError(f"{rule_id}: {donde} es una hoja sin `operator`")
        if operador not in OPERADORES_SOPORTADOS:
            raise ValueError(
                f"{rule_id}: {donde} usa el operador '{operador}', que el motor no "
                f"soporta (validos: {list(OPERADORES_SOPORTADOS)})"
            )
        if not any(clave in conditions for clave in OPERANDOS_DERECHOS):
            raise ValueError(
                f"{rule_id}: {donde} es una hoja sin valor con el que comparar "
                f"(se esperaba uno de {list(OPERANDOS_DERECHOS)})"
            )
        return

    raise ValueError(
        f"{rule_id}: {donde} no es ni `all`/`any`/`not` ni una hoja con "
        f"`metric`/`metric_ref`: {sorted(conditions)}"
    )


def read_hysteresis_config(rule: dict) -> dict | None:
    """
    Normaliza la seccion `hysteresis` de una regla a un dict plano, o None si la regla no
    esta sometida a histeresis (o la declara `enabled: false`).

    Se valida aqui, en la carga y no en el uso, para que un YAML mal escrito falle rapido y
    no produzca una histeresis silenciosamente permisiva.
    """

    seccion = rule.get("hysteresis")
    if not isinstance(seccion, dict) or not seccion.get("enabled", False):
        return None

    rule_id = rule.get("id") or "<regla sin id>"

    entrada = seccion.get("enter")
    salida = seccion.get("exit")

    for nombre, bloque in (("enter", entrada), ("exit", salida)):
        if bloque is None:
            raise ValueError(f"{rule_id}: falta el bloque hysteresis.{nombre}")
        if not isinstance(bloque, dict):
            raise ValueError(
                f"{rule_id}: hysteresis.{nombre} debe ser un mapa; recibido {bloque!r}"
            )

    scope = seccion.get("scope", "cluster")
    if scope != "cluster":
        raise ValueError(
            f"{rule_id}: hysteresis.scope = {scope!r}; el unico alcance soportado es "
            "'cluster'. Un alcance global romperia el aislamiento contextual: un guard de "
            "edge bloquearia tambien fog y cloud, que es el defecto que D01 costo en la "
            "campana de s6_f del 2026-09-07."
        )

    if "conditions" not in salida:
        raise ValueError(
            f"{rule_id}: hysteresis.exit.conditions es OBLIGATORIA. Sin condicion "
            "explicita de recuperacion la regla no podria salir nunca de ACTIVE."
        )

    validate_condition_tree(salida["conditions"], rule_id)

    pending_entry_policy = seccion.get(
        "pending_entry_policy", DEFAULTS["pending_entry_policy"]
    )
    if pending_entry_policy not in POLITICAS_PENDIENTE:
        raise ValueError(
            f"{rule_id}: hysteresis.pending_entry_policy desconocida "
            f"{pending_entry_policy!r} (soportadas: {list(POLITICAS_PENDIENTE)})"
        )

    unknown_policy = seccion.get("unknown_policy", DEFAULTS["unknown_policy"])
    if unknown_policy not in POLITICAS_UNKNOWN:
        raise ValueError(
            f"{rule_id}: hysteresis.unknown_policy desconocida {unknown_policy!r} "
            f"(soportadas: {list(POLITICAS_UNKNOWN)})"
        )

    return {
        "scope": scope,
        "enter_consecutive_samples": _entero_minimo(
            entrada.get("consecutive_samples", DEFAULTS["enter_consecutive_samples"]),
            rule_id, "enter.consecutive_samples", 1,
        ),
        "enter_minimum_duration_seconds": _segundos_positivos(
            entrada.get("minimum_duration_seconds",
                        DEFAULTS["enter_minimum_duration_seconds"]),
            rule_id, "enter.minimum_duration_seconds",
        ),
        "exit_consecutive_samples": _entero_minimo(
            salida.get("consecutive_samples", DEFAULTS["exit_consecutive_samples"]),
            rule_id, "exit.consecutive_samples", 1,
        ),
        "exit_minimum_duration_seconds": _segundos_positivos(
            salida.get("minimum_duration_seconds",
                       DEFAULTS["exit_minimum_duration_seconds"]),
            rule_id, "exit.minimum_duration_seconds",
        ),
        "exit_conditions": salida["conditions"],
        "max_sample_gap_seconds": _segundos_positivos(
            seccion.get("max_sample_gap_seconds", DEFAULTS["max_sample_gap_seconds"]),
            rule_id, "max_sample_gap_seconds",
        ),
        "pending_entry_policy": pending_entry_policy,
        "unknown_policy": unknown_policy,
    }


# ============================================================
# Estado persistente
# ============================================================

def resolve_state_path(config: dict, base_dir: Path | None = None) -> Path:
    """
    Ruta del fichero de estado (`files.guard_hysteresis_state_file`).

    Relativa -> se resuelve contra el directorio del PROPIO controller, igual que
    `resolve_log_dir`. Por eso el autonomo y el on-demand nunca comparten fichero aunque la
    ruta configurada sea la misma cadena: en el autonomo cae bajo `logs/`, que es el
    hostPath del pod, asi que el estado sobrevive a un reinicio del contenedor.
    """

    configurada = (config.get("files") or {}).get(
        "guard_hysteresis_state_file", "logs/state/guard_hysteresis.json"
    )
    ruta = Path(configurada)

    if ruta.is_absolute():
        return ruta

    return (base_dir or BASE_DIR) / ruta


def utc_now() -> datetime:
    """Reloj del motor: UTC CON zona horaria.

    Deliberadamente distinto de `now_iso()` del resto del controller, que emite hora local
    para que los logs se lean comodos. Aqui se restan instantes entre ciclos y entre
    reinicios del proceso: un cambio de zona o un horario de verano no puede alterar una
    duracion minima de activacion.
    """
    return datetime.now(timezone.utc)


def _parse_ts(valor: Any) -> datetime | None:
    if not valor:
        return None
    try:
        marca = datetime.fromisoformat(str(valor))
    except ValueError as exc:
        raise HysteresisStateError(f"timestamp invalido en el estado: {valor!r}") from exc
    if marca.tzinfo is None:
        raise HysteresisStateError(f"timestamp sin zona horaria en el estado: {valor!r}")
    return marca


def estado_inicial() -> dict:
    return {
        "state": NORMAL,
        "bad_samples": 0,
        "recovery_samples": 0,
        "first_bad_at": None,
        "first_recovery_at": None,
        "last_sample_at": None,
        # Origen del EPISODIO: se fija al confirmar la activacion y solo se limpia al
        # alcanzar NORMAL de verdad. Una recaida RECOVERING -> ACTIVE no lo toca.
        "activated_at": None,
        # Ultimo regreso a ACTIVE desde RECOVERING dentro del mismo episodio, si lo hubo.
        "last_reactivated_at": None,
        "state_since": None,
        # HISTORICO: la ultima transicion que ocurrio alguna vez. Sobrevive a los ciclos en
        # los que no pasa nada, y eso es correcto para esta clave.
        #
        # La transicion DEL CICLO ACTUAL no vive aqui: `step` la calcula en una variable
        # local y la devuelve en una COPIA del estado. Si se persistiera, el ciclo siguiente
        # la releeria y la publicaria como si acabase de ocurrir.
        "last_transition": None,
        "trigger_evidence": [],
    }


class HysteresisEngine:
    """
    Estado persistente de la histeresis, con cerrojo y escritura atomica.

    Uso previsto (el `finally` es obligatorio: suelta el cerrojo pase lo que pase):

        motor = HysteresisEngine(resolve_state_path(config, BASE_DIR))
        try:
            motor.load()
            ...  # apply_hysteresis
            motor.save()
        finally:
            motor.close()

    Cualquier fallo lanza `HysteresisStateError` y, como el integrador no lo captura, el
    ciclo termina ANTES de `execute_decisions`. Es intencionado: si no se puede garantizar
    el estado de los guards, no se actua.
    """

    def __init__(self, state_path: Path, clock: Callable[[], datetime] | None = None):
        self.state_path = Path(state_path)
        self.lock_path = self.state_path.with_suffix(self.state_path.suffix + ".lock")
        self.clock = clock or utc_now
        self.states: dict[str, dict] = {}
        self._lock_fd: int | None = None
        self._loaded = False

    # -- cerrojo ------------------------------------------------------------

    def _acquire(self) -> None:
        try:
            self.state_path.parent.mkdir(parents=True, exist_ok=True)
            self._lock_fd = os.open(self.lock_path, os.O_CREAT | os.O_RDWR, 0o644)
            fcntl.flock(self._lock_fd, fcntl.LOCK_EX)
        except OSError as exc:
            self.close()
            raise HysteresisStateError(
                f"no se pudo tomar el cerrojo de histeresis {self.lock_path}: {exc}"
            ) from exc

    def close(self) -> None:
        if self._lock_fd is not None:
            try:
                fcntl.flock(self._lock_fd, fcntl.LOCK_UN)
            except OSError:
                pass
            try:
                os.close(self._lock_fd)
            except OSError:
                pass
            self._lock_fd = None

    # -- carga / guardado ---------------------------------------------------

    def load(self) -> None:
        """Carga el estado. Fichero ausente = primer arranque legitimo (todo en NORMAL)."""

        self._acquire()

        if not self.state_path.exists():
            self.states = {}
            self._loaded = True
            return

        try:
            crudo = self.state_path.read_text(encoding="utf-8")
        except OSError as exc:
            raise HysteresisStateError(
                f"no se pudo leer el estado de histeresis {self.state_path}: {exc}"
            ) from exc

        if not crudo.strip():
            # Un fichero VACIO no es un primer arranque: es una escritura que se quedo a
            # medias. Tratarlo como "todo NORMAL" liberaria en silencio cualquier guard
            # activo, que es exactamente el fallo que la histeresis existe para evitar.
            raise HysteresisStateError(
                f"estado de histeresis vacio en {self.state_path}: escritura truncada. "
                "No se reinicializa en silencio; revisar y decidir explicitamente."
            )

        try:
            datos = json.loads(crudo)
        except json.JSONDecodeError as exc:
            raise HysteresisStateError(
                f"estado de histeresis corrupto en {self.state_path}: {exc}. "
                "No se reinicializa en silencio; revisar y decidir explicitamente."
            ) from exc

        if not isinstance(datos, dict) or not isinstance(datos.get("states"), dict):
            raise HysteresisStateError(
                f"estado de histeresis con estructura invalida en {self.state_path}: "
                "se esperaba {'version': int, 'states': {...}}"
            )

        version = datos.get("version")
        if version != STATE_VERSION:
            raise HysteresisStateError(
                f"estado de histeresis con version {version!r} en {self.state_path}; "
                f"este controller escribe la version {STATE_VERSION}. Migrar de forma "
                "explicita antes de arrancar."
            )

        estados = {}
        for clave, valor in datos["states"].items():
            if not isinstance(valor, dict) or valor.get("state") not in ESTADOS:
                raise HysteresisStateError(
                    f"estado de histeresis invalido para '{clave}' en {self.state_path}: "
                    f"{valor!r}"
                )
            fusionado = estado_inicial()
            fusionado.update(valor)
            # Valida los timestamps en la CARGA: un instante ilegible descubierto a mitad
            # de una transicion dejaria el ciclo a medio aplicar.
            for campo in ("first_bad_at", "first_recovery_at", "last_sample_at",
                          "activated_at", "last_reactivated_at", "state_since"):
                _parse_ts(fusionado.get(campo))
            estados[clave] = fusionado

        self.states = estados
        self._loaded = True

    def save(self) -> None:
        """Escritura ATOMICA: temporal en el mismo directorio + os.replace + fsync."""

        if not self._loaded:
            raise HysteresisStateError("save() sin load() previo: estado no garantizado")

        payload = {"version": STATE_VERSION, "states": self.states}
        tmp = self.state_path.with_name(f".{self.state_path.name}.tmp.{os.getpid()}")

        try:
            self.state_path.parent.mkdir(parents=True, exist_ok=True)
            with open(tmp, "w", encoding="utf-8") as f:
                json.dump(payload, f, ensure_ascii=False, indent=2, sort_keys=True)
                f.flush()
                os.fsync(f.fileno())
            os.replace(tmp, self.state_path)
        except OSError as exc:
            try:
                tmp.unlink(missing_ok=True)
            except OSError:
                pass
            raise HysteresisStateError(
                f"no se pudo escribir el estado de histeresis {self.state_path}: {exc}"
            ) from exc

    # -- maquina de estados -------------------------------------------------

    def get(self, key: str) -> dict:
        return self.states.get(key) or estado_inicial()

    def step(
        self,
        key: str,
        entry_status: str,
        recovery_status: str,
        cfg: dict,
        entry_evidence: list[dict] | None = None,
        now: datetime | None = None,
    ) -> dict:
        """
        Avanza la maquina UNA muestra y devuelve el estado resultante (ya persistido en
        memoria; el volcado a disco lo hace `save`).

        `entry_status` y `recovery_status` son ternarios. El evidence de entrada solo se
        usa para congelar `trigger_evidence` en el instante de la activacion.
        """

        if not self._loaded:
            raise HysteresisStateError("step() sin load() previo: estado no garantizado")

        ahora = now or self.clock()
        st = dict(self.get(key))
        anterior = st["state"]

        # Transicion de ESTE ciclo. Local a proposito: nunca se guarda en `self.states`, asi
        # que no puede sobrevivir a la muestra que la produjo.
        current_transition = None

        ultima = _parse_ts(st.get("last_sample_at"))
        hueco = (ahora - ultima).total_seconds() if ultima else None

        # HUECO entre muestras: si el controller ha estado parado (o el ciclo se ha
        # alargado) mas de `max_sample_gap_seconds`, las muestras dejan de ser consecutivas
        # y las rachas se rompen. Nunca libera un guard: solo puede RETRASAR una
        # confirmacion o una liberacion, jamas adelantarlas.
        hueco_roto = hueco is not None and hueco > cfg["max_sample_gap_seconds"]
        if hueco_roto:
            st["bad_samples"] = 0
            st["first_bad_at"] = None
            st["recovery_samples"] = 0
            st["first_recovery_at"] = None

        st["last_sample_at"] = ahora.isoformat()

        if anterior == NORMAL:
            self._paso_normal(st, entry_status, ahora)
        elif anterior == PENDING_ACTIVATION:
            self._paso_pendiente(st, entry_status, cfg, ahora, entry_evidence)
        elif anterior == ACTIVE:
            self._paso_activo(st, entry_status, recovery_status, ahora)
        elif anterior == RECOVERING:
            self._paso_recuperando(st, entry_status, recovery_status, cfg, ahora)
        else:
            raise HysteresisStateError(f"estado desconocido para '{key}': {anterior!r}")

        # Antes se publicaba `last_transition` como si fuera la transicion del ciclo, y eso
        # hacia que una transicion antigua reapareciese en cada ciclo posterior: un latido
        # con `NORMAL_TO_PENDING_ACTIVATION` en el ciclo 2 se leia como si el guard acabase
        # de activarse otra vez, cuando lo unico que pasaba era que seguia pendiente. Al
        # auditar una campana eso es indistinguible de un parpadeo real de la senial.
        if st["state"] != anterior:
            current_transition = f"{anterior}_TO_{st['state']}"
            st["last_transition"] = current_transition
            st["state_since"] = ahora.isoformat()
        elif not st.get("state_since"):
            st["state_since"] = ahora.isoformat()

        # Solo lo PERSISTENTE va a `self.states`.
        self.states[key] = st

        # Lo TRANSITORIO viaja en una copia: vale para este ciclo y muere con el.
        return {**st, "transition": current_transition, "gap_broken": bool(hueco_roto)}

    # Cada transicion en su propio metodo: la tabla del docstring de cabecera debe poder
    # leerse una a una contra el codigo, sin un arbol de `if` de cuarenta lineas.

    def _paso_normal(self, st: dict, entrada: str, ahora: datetime) -> None:
        if entrada == TRUE:
            # Primera muestra mala -> BLOQUEO PROVISIONAL desde YA. La duda se resuelve a
            # favor de la seguridad: es preferible frenar una accion legitima un ciclo que
            # actuar sobre una infraestructura que se esta cayendo.
            st["state"] = PENDING_ACTIVATION
            st["bad_samples"] = 1
            st["first_bad_at"] = ahora.isoformat()
            st["recovery_samples"] = 0
            st["first_recovery_at"] = None
            return

        # FALSE o UNKNOWN: no se activa. UNKNOWN tampoco, porque la falta de observabilidad
        # ya tiene su propia regla (A02) y activar A03 "por si acaso" cuando no hay datos
        # duplicaria el bloqueo con un diagnostico falso.
        st["bad_samples"] = 0
        st["first_bad_at"] = None

    def _paso_pendiente(
        self, st: dict, entrada: str, cfg: dict, ahora: datetime,
        evidencia: list[dict] | None,
    ) -> None:
        if entrada == FALSE:
            # Muestra VALIDA que refuta la condicion: era un parpadeo. Se cancela.
            st.update(estado_inicial())
            st["state"] = NORMAL
            st["last_sample_at"] = ahora.isoformat()
            return

        if entrada == UNKNOWN:
            # Rompe la consecutividad pero MANTIENE el estado precautorio y el bloqueo.
            st["bad_samples"] = 0
            st["first_bad_at"] = None
            return

        st["bad_samples"] = int(st.get("bad_samples") or 0) + 1
        if not st.get("first_bad_at"):
            st["first_bad_at"] = ahora.isoformat()

        primera = _parse_ts(st["first_bad_at"])
        transcurrido = (ahora - primera).total_seconds() if primera else 0.0

        # Las DOS condiciones a la vez: contar muestras protege de un ciclo lento que
        # confirmaria con una sola lectura; exigir duracion protege de una rafaga de ciclos
        # rapidos que confirmaria en dos segundos.
        if (st["bad_samples"] >= cfg["enter_consecutive_samples"]
                and transcurrido >= cfg["enter_minimum_duration_seconds"]):
            st["state"] = ACTIVE
            st["activated_at"] = ahora.isoformat()
            st["recovery_samples"] = 0
            st["first_recovery_at"] = None
            st["trigger_evidence"] = [
                ev for ev in (evidencia or []) if ev.get("matched") is True
            ]

    def _paso_activo(self, st: dict, entrada: str, recuperacion: str, ahora: datetime) -> None:
        if entrada == TRUE:
            st["recovery_samples"] = 0
            st["first_recovery_at"] = None
            return

        if entrada == UNKNOWN or recuperacion != TRUE:
            # UNKNOWN o banda intermedia (ni dispara ni se ha recuperado): sigue ACTIVE sin
            # acumular nada. Este es el caso que hace la histeresis BIDIRECCIONAL: con CPU
            # al 75 % A03 no vuelve a disparar, pero tampoco se suelta.
            st["recovery_samples"] = 0
            st["first_recovery_at"] = None
            return

        st["state"] = RECOVERING
        st["recovery_samples"] = 1
        st["first_recovery_at"] = ahora.isoformat()

    def _paso_recuperando(
        self, st: dict, entrada: str, recuperacion: str, cfg: dict, ahora: datetime,
    ) -> None:
        if entrada == TRUE:
            # RECAIDA: vuelve a ACTIVE y la recuperacion empieza de cero.
            #
            # `activated_at` NO se toca. El guard nunca llego a NORMAL, asi que esto sigue
            # siendo el MISMO episodio y su origen sigue siendo la activacion original.
            # Sobrescribirlo hacia que un nodo inestable —que recae cada pocos ciclos—
            # pareciese recien activado en cada recaida, y la duracion real del episodio se
            # perdia justo en el caso en que mas importa medirla. Por lo mismo se conserva
            # `trigger_evidence`: describe el disparo que abrio el episodio.
            #
            # El instante del REGRESO queda en `state_since` (lo fija `step`) y, explicito,
            # en `last_reactivated_at`.
            st["state"] = ACTIVE
            st["last_reactivated_at"] = ahora.isoformat()
            st["recovery_samples"] = 0
            st["first_recovery_at"] = None
            return

        if entrada == UNKNOWN or recuperacion != TRUE:
            # UNKNOWN o banda intermedia: cancela la racha, MANTIENE el guard.
            st["recovery_samples"] = 0
            st["first_recovery_at"] = None
            return

        st["recovery_samples"] = int(st.get("recovery_samples") or 0) + 1
        if not st.get("first_recovery_at"):
            st["first_recovery_at"] = ahora.isoformat()

        primera = _parse_ts(st["first_recovery_at"])
        transcurrido = (ahora - primera).total_seconds() if primera else 0.0

        if (st["recovery_samples"] >= cfg["exit_consecutive_samples"]
                and transcurrido >= cfg["exit_minimum_duration_seconds"]):
            # Aqui SI termina el episodio: se limpia su origen y su evidencia. La proxima
            # activacion sera un episodio nuevo con su propio `activated_at`.
            st["state"] = NORMAL
            st["bad_samples"] = 0
            st["first_bad_at"] = None
            st["recovery_samples"] = 0
            st["first_recovery_at"] = None
            st["activated_at"] = None
            st["last_reactivated_at"] = None
            st["trigger_evidence"] = []


# ============================================================
# Aplicacion sobre el resultado de evaluate_rules
# ============================================================

def state_key(rule_id: str, workload_id: str | None, cluster_id: str | None) -> str:
    """Clave contextual. `A03_resource_pressure:fog` bloquea fog y NO toca edge ni cloud."""
    return f"{rule_id}:{cluster_id or workload_id or 'global'}"


def guard_actions(rule: dict) -> list[dict]:
    """Solo las acciones de guard de la regla (para el bloqueo provisional)."""
    return [a for a in rule.get("actions", []) if a.get("type") in GUARD_ACTION_TYPES]


def apply_hysteresis(
    rules_data: dict,
    evaluation: dict,
    engine: HysteresisEngine,
    ternary_evaluator: Callable[[Any, str | None, str | None], tuple[str, list[dict]]],
    now: datetime | None = None,
) -> dict:
    """
    Convierte el resultado INSTANTANEO de `evaluate_rules` en el resultado EFECTIVO.

    - Las reglas sin seccion `hysteresis` pasan intactas: mismas decisiones, mismo orden,
      mismos campos. B01-H02 no se enteran de que esta capa existe.
    - Las reglas con histeresis se reescriben: `matched` pasa a ser la decision EFECTIVA
      (que puede ser cierta con `raw_matched` falso, si la regla esta en RECOVERING) y su
      decision se emite, se recorta al guard, o se retira.

    `ternary_evaluator(conditions, workload_id, cluster_id) -> (estado, evidence)` lo aporta
    el controller: es la unica pieza que conoce `metric_values`.

    Devuelve un dict NUEVO con la misma forma que `evaluate_rules` mas la clave
    `hysteresis` (resumen contextual para el latido).
    """

    configuraciones = {}
    reglas = {}
    for rule in rules_data.get("rules", []):
        if not rule.get("enabled", False):
            continue
        cfg = read_hysteresis_config(rule)
        if cfg:
            configuraciones[rule["id"]] = cfg
            reglas[rule["id"]] = rule

    if not configuraciones:
        return evaluation

    ahora = now or engine.clock()

    # Las decisiones de reglas SIN histeresis se conservan tal cual y en su orden original.
    decisiones = [
        d for d in evaluation.get("decisions", [])
        if d.get("rule_id") not in configuraciones
    ]
    evaluadas = []
    resumen = []

    for entrada_eval in evaluation.get("evaluated_rules", []):
        rule_id = entrada_eval.get("rule_id")

        if rule_id not in configuraciones:
            evaluadas.append(entrada_eval)
            continue

        cfg = configuraciones[rule_id]
        rule = reglas[rule_id]
        workload_id = entrada_eval.get("workload_id")
        cluster_id = entrada_eval.get("cluster_id")

        # Una regla que no se pudo evaluar (error de resolucion de metrica) es UNKNOWN, no
        # FALSE: no confirma nada y no libera nada.
        if entrada_eval.get("error"):
            estado_entrada, ev_entrada = UNKNOWN, []
            estado_recuperacion, ev_recuperacion = UNKNOWN, []
        else:
            estado_entrada, ev_entrada = ternary_evaluator(
                rule["conditions"], workload_id, cluster_id
            )
            estado_recuperacion, ev_recuperacion = ternary_evaluator(
                cfg["exit_conditions"], workload_id, cluster_id
            )

        clave = state_key(rule_id, workload_id, cluster_id)
        st = engine.step(
            key=clave,
            entry_status=estado_entrada,
            recovery_status=estado_recuperacion,
            cfg=cfg,
            entry_evidence=ev_entrada,
            now=ahora,
        )

        estado = st["state"]
        efectiva = estado in ESTADOS_EFECTIVOS
        provisional = estado == PENDING_ACTIVATION

        nueva = dict(entrada_eval)
        nueva.update({
            # `matched` conserva su contrato historico —lo consumen la web, la API y
            # `compute_kpis.py`— pero pasa a significar la decision EFECTIVA, que es la que
            # llega al ejecutor. `raw_matched` guarda lo instantaneo para poder auditarlo.
            "matched": efectiva,
            "raw_matched": estado_entrada == TRUE,
            "raw_status": estado_entrada,
            "recovery_status": estado_recuperacion,
            "effective_matched": efectiva,
            "hysteresis_state": estado,
            "bad_samples": st.get("bad_samples", 0),
            "recovery_samples": st.get("recovery_samples", 0),
            "provisional_block": provisional,
            "held_by_hysteresis": efectiva and estado_entrada != TRUE,
            "state_since": st.get("state_since"),
            # `transition` = lo que ha pasado EN ESTE CICLO (None si nada). El historico se
            # publica aparte para no perderlo: son dos preguntas distintas.
            "transition": st.get("transition"),
            "last_transition": st.get("last_transition"),
            # Origen del EPISODIO (no del estado): sobrevive a las recaidas, asi que
            # `ahora - activated_at` mide lo que de verdad lleva puesto el guard.
            "activated_at": st.get("activated_at"),
            "last_reactivated_at": st.get("last_reactivated_at"),
            "trigger_evidence": st.get("trigger_evidence", []),
            "current_entry_evidence": ev_entrada,
            "current_recovery_evidence": ev_recuperacion,
            "hysteresis_gap_broken": st.get("gap_broken", False),
        })
        evaluadas.append(nueva)

        resumen.append({
            "rule_id": rule_id,
            "cluster_id": cluster_id,
            "workload_id": workload_id,
            "state": estado,
            "raw_status": estado_entrada,
            "recovery_status": estado_recuperacion,
            "effective": efectiva,
            "provisional": provisional,
            "held_by_hysteresis": efectiva and estado_entrada != TRUE,
            "bad_samples": st.get("bad_samples", 0),
            "recovery_samples": st.get("recovery_samples", 0),
            "state_since": st.get("state_since"),
            # `transition` = lo que ha pasado EN ESTE CICLO (None si nada). El historico se
            # publica aparte para no perderlo: son dos preguntas distintas.
            "transition": st.get("transition"),
            "last_transition": st.get("last_transition"),
            # Origen del EPISODIO (no del estado): sobrevive a las recaidas, asi que
            # `ahora - activated_at` mide lo que de verdad lleva puesto el guard.
            "activated_at": st.get("activated_at"),
            "last_reactivated_at": st.get("last_reactivated_at"),
        })

        if not efectiva:
            continue

        # APPLY_GUARD_ONLY: mientras la activacion no esta confirmada solo se emite el
        # guard, sin ALERT_ONLY. Confirmada (ACTIVE) o en recuperacion (RECOVERING), la
        # regla emite su juego completo de acciones.
        acciones = guard_actions(rule) if provisional else rule.get("actions", [])
        if not acciones:
            continue

        decision = {
            "rule_id": rule_id,
            "family": entrada_eval.get("family") or rule.get("family"),
            "decision": rule.get("decision"),
            "scope": entrada_eval.get("scope"),
            "workload_id": workload_id,
            "workload": entrada_eval.get("workload"),
            "cluster_id": cluster_id,
            "cluster": entrada_eval.get("cluster"),
            "actions": acciones,
            "evaluation_metrics": rule.get("evaluation_metrics", []),
            "error": entrada_eval.get("error"),
            # La evidencia persistida con la decision es la de la MUESTRA ACTUAL, para que
            # `actions.jsonl` siga contando por que se bloqueo este ciclo. La del disparo
            # original queda aparte en `trigger_evidence`.
            "evidence": ev_entrada,
            "hysteresis_state": estado,
            "raw_matched": estado_entrada == TRUE,
            "raw_status": estado_entrada,
            "recovery_status": estado_recuperacion,
            "effective_matched": True,
            "provisional_block": provisional,
            "held_by_hysteresis": estado_entrada != TRUE,
            "bad_samples": st.get("bad_samples", 0),
            "recovery_samples": st.get("recovery_samples", 0),
            "state_since": st.get("state_since"),
            # `transition` = lo que ha pasado EN ESTE CICLO (None si nada). El historico se
            # publica aparte para no perderlo: son dos preguntas distintas.
            "transition": st.get("transition"),
            "last_transition": st.get("last_transition"),
            # Origen del EPISODIO (no del estado): sobrevive a las recaidas, asi que
            # `ahora - activated_at` mide lo que de verdad lleva puesto el guard.
            "activated_at": st.get("activated_at"),
            "last_reactivated_at": st.get("last_reactivated_at"),
            "trigger_evidence": st.get("trigger_evidence", []),
        }
        decisiones.append(decision)

    # Orden estable por regla: las decisiones de reglas sin histeresis conservan su orden
    # original y las de A01-A04 se reinsertan al final. El ejecutor no depende del orden
    # (hace una pasada 0 de recogida de bloqueos), pero un orden estable hace los latidos
    # diffables.
    return {
        "matched": len(decisiones) > 0,
        "decision_count": len(decisiones),
        "decisions": decisiones,
        "evaluated_rules": evaluadas,
        "hysteresis": resumen,
    }
