from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any, Dict, Optional, Tuple

ALLOWED_SOURCES = {"simulated", "modeled_adc", "sensor"}
MAX_AGE_SECONDS = 300


class ValidationError(Exception):
    """Помилка валідації вхідного контракту телеметрії."""
    pass


@dataclass
class TankState:
    pump_on: bool = False
    low_streak: int = 0
    overflow: bool = False
    last_level: Optional[float] = None


def parse_utc_iso(ts: str) -> datetime:
    if not isinstance(ts, str) or not ts.endswith("Z"):
        raise ValidationError("Час observed_at має бути рядком у форматі ISO-8601 UTC (закінчуватись на 'Z')")
    try:
        dt = datetime.fromisoformat(ts.replace("Z", "+00:00"))
        return dt.astimezone(timezone.utc)
    except ValueError as exc:
        raise ValidationError(f"Некоректний формат часу: {ts}") from exc


def validate_telemetry(payload: Dict[str, Any], topic_device_id: str, now_utc: Optional[datetime] = None) -> None:
    if not isinstance(payload, dict):
        raise ValidationError("Payload має бути JSON-об'єктом")

    required_fields = {
        "schema_version", "event_id", "device_id",
        "observed_at", "metric", "value", "unit", "source"
    }
    missing = required_fields - payload.keys()
    if missing:
        raise ValidationError(f"Відсутні обов'язкові поля: {sorted(missing)}")

    if payload["schema_version"] != 1:
        raise ValidationError(f"Непідтримувана версія схеми: {payload['schema_version']}")

    if not isinstance(payload["event_id"], str) or not (4 <= len(payload["event_id"]) <= 64):
        raise ValidationError("Некоректний event_id")

    if payload["device_id"] != topic_device_id:
        raise ValidationError(
            f"Невідповідність device_id: у темі '{topic_device_id}', у тілі '{payload['device_id']}'"
        )

    metric = payload["metric"]
    unit = payload["unit"]
    val = payload["value"]

    if metric == "water_level":
        if unit != "%":
            raise ValidationError(f"Для water_level очікується unit='%', отримано '{unit}'")
        if type(val) not in (int, float) or not (0.0 <= float(val) <= 100.0):
            raise ValidationError(f"Рівень води поза діапазоном [0..100]: {val!r}")
    elif metric == "overflow_alarm":
        if unit != "state":
            raise ValidationError(f"Для overflow_alarm очікується unit='state', отримано '{unit}'")
        if type(val) is not int or val not in (0, 1):
            raise ValidationError(f"Значення overflow_alarm має бути цілим 0 або 1, отримано: {val!r}")
    else:
        raise ValidationError(f"Невідома метрика '{metric}'")

    if payload["source"] not in ALLOWED_SOURCES:
        raise ValidationError(f"Невідоме джерело даних: {payload['source']}")

    obs_dt = parse_utc_iso(payload["observed_at"])
    ref_now = now_utc or datetime.now(timezone.utc)
    age = (ref_now - obs_dt).total_seconds()

    if age > MAX_AGE_SECONDS:
        raise ValidationError(f"Подія застаріла ({int(age)} с > {MAX_AGE_SECONDS} с)")
    if age < -30:
        raise ValidationError("Час події випереджає серверний час більш ніж на 30 с")


def advance_tank(state: TankState, metric: str, value: float) -> Tuple[TankState, Optional[str]]:
    """
    Чиста функція автомата станів для Варіанта 5 (Ємність води + аварійний поплавок):
    - overflow_alarm == 1 -> аварійний перелив, негайна команда pump_off
    - water_level < 20.0 два виміри підряд (за відсутності переливу) -> pump_on
    - water_level > 80.0 -> pump_off
    """
    if metric == "overflow_alarm":
        is_overflow = int(value) == 1
        if is_overflow:
            action = "pump_off" if state.pump_on else None
            return TankState(
                pump_on=False,
                low_streak=0,
                overflow=True,
                last_level=state.last_level
            ), action
        return TankState(
            pump_on=state.pump_on,
            low_streak=state.low_streak,
            overflow=False,
            last_level=state.last_level
        ), None

    level = float(value)

    if state.overflow:
        action = "pump_off" if state.pump_on else None
        return TankState(pump_on=False, low_streak=0, overflow=True, last_level=level), action

    if state.pump_on:
        if level > 80.0:
            return TankState(pump_on=False, low_streak=0, overflow=False, last_level=level), "pump_off"
        return TankState(pump_on=True, low_streak=0, overflow=False, last_level=level), None

    # Якщо насос вимкнено
    if level < 20.0:
        new_streak = state.low_streak + 1
        if new_streak >= 2:
            return TankState(pump_on=True, low_streak=0, overflow=False, last_level=level), "pump_on"
        return TankState(pump_on=False, low_streak=new_streak, overflow=False, last_level=level), None

    return TankState(pump_on=False, low_streak=0, overflow=False, last_level=level), None
