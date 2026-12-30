"""The workshop's manager: evaluates the machines, keeps the jobs, runs the automations, feeds the panel."""

from __future__ import annotations

import asyncio
import logging
import re
import uuid
from copy import deepcopy
from datetime import datetime, timedelta
from math import ceil, isfinite
from typing import Any

from homeassistant.config_entries import ConfigEntry
from homeassistant.core import CALLBACK_TYPE, Event, HomeAssistant, callback
from homeassistant.helpers import device_registry as dr
from homeassistant.helpers import entity_registry as er
from homeassistant.helpers.debounce import Debouncer
from homeassistant.helpers.dispatcher import async_dispatcher_send
from homeassistant.helpers.event import async_track_state_change_event, async_track_time_interval
from homeassistant.helpers.storage import Store
from homeassistant.util import dt as dt_util

from . import const as k
from .history import (
    Tracker,
    correct_cost,
    expected_cost,
    has_interval,
    job_cost_parts,
    last_days,
    mark_done,
    new_task,
    period_stats,
    previous_month_start,
    start_of_day,
    start_of_month,
    suggest_tasks,
    task_status,
)
from .machines import (
    Machine,
    all_machines,
    cooled_down,
    energy_kwh,
    finite,
    machine_state,
    material,
    max_nozzle_temp,
    number,
    rack_heads,
    says_nothing,
    snapshot,
)
from .materials import TagIndex, job_kg_price, kg_price, link_spooltracker, link_trays, loaded_units, low_stock, stock
from .texts import notify_text

_LOGGER = logging.getLogger(__name__)
MAX_SENT_JOBS = 500
LOW_STOCK_REPEAT = timedelta(days=7)
PAUSE_ANSWER = timedelta(minutes=2)  # a pause this soon after the panel asked for it is the user's
HOT_IDLE_GRACE = timedelta(minutes=5)


def _power_domain(entity_id: str) -> str:
    return "fan" if entity_id.startswith("fan.") else "switch"


def options_of(entry: ConfigEntry) -> dict[str, Any]:
    return {**k.DEFAULTS, **entry.options}


def _parse_hhmm(value: str) -> int | None:
    parts = value.strip().split(":")
    if len(parts) != 2 or not all(p.isdigit() for p in parts):
        return None
    hour, minute = int(parts[0]), int(parts[1])
    return hour * 60 + minute if 0 <= hour < 24 and 0 <= minute < 60 else None


def in_quiet_hours(options: dict[str, Any], now: datetime) -> bool:
    start = _parse_hhmm(str(options.get(k.CONF_QUIET_START) or ""))
    end = _parse_hhmm(str(options.get(k.CONF_QUIET_END) or ""))
    if start is None or end is None or start == end:
        return False
    local = dt_util.as_local(now)
    minute = local.hour * 60 + local.minute
    return start <= minute < end if start < end else minute >= start or minute < end


def _format_duration(seconds: float) -> str:
    total_min = max(0, round(seconds / 60))
    hours, mins = divmod(total_min, 60)
    return f"{hours} h {mins:02d}" if hours else f"{mins} min"


_BACKUP_MAX_TASKS = 200
_BACKUP_JOB_NUMS = (
    "duration_s",
    "material_g",
    "energy_kwh",
    "cost",
    "cost_material",
    "cost_energy",
    "cost_wear",
    "paused_s",
)
_BACKUP_ID = re.compile(r"[\w.:-]{1,100}")
_BACKUP_RESULTS = ("finished", "failed", "cancelled")


def _nonneg_float(value: Any, label: str) -> float:
    if isinstance(value, bool) or not isinstance(value, int | float) or not isfinite(value) or value < 0:
        raise ValueError(f"Invalid {label}")
    return float(value)


def _strict_nonneg_int(value: Any, label: str) -> int:
    if isinstance(value, bool) or not isinstance(value, int) or value < 0:
        raise ValueError(f"Invalid {label}")
    return value


def _nonempty_str(value: Any, label: str) -> str:
    if not isinstance(value, str) or not value.strip():
        raise ValueError(f"Invalid {label}")
    return value.strip()


def _backup_id(value: Any, label: str) -> str:
    """An id of a job, a task or a machine: the panel writes it in its page, as it is."""
    if not isinstance(value, str) or not _BACKUP_ID.fullmatch(value):
        raise ValueError(f"Invalid {label}")
    return value


def _backup_date(value: Any, label: str) -> str:
    """A date with its time zone: one without could not be compared with the others."""
    parsed = dt_util.parse_datetime(value) if isinstance(value, str) else None
    if parsed is None:
        raise ValueError(f"Invalid {label}")
    return dt_util.as_utc(parsed).isoformat()


def _validate_backup_job(raw: Any) -> dict[str, Any]:
    if not isinstance(raw, dict):
        raise ValueError("Invalid job entry")
    result = raw.get("result")
    if result not in _BACKUP_RESULTS:
        raise ValueError("Invalid job result")
    job: dict[str, Any] = {
        "id": _backup_id(raw.get("id"), "job id"),
        "machine": _backup_id(raw.get("machine"), "job machine"),
        "end": _backup_date(raw.get("end"), "job end"),
        "result": result,
    }
    if raw.get("start") is not None:
        job["start"] = _backup_date(raw["start"], "job start")
    if raw.get("name") is not None:
        if not isinstance(raw["name"], str):
            raise ValueError("Invalid job name")
        job["name"] = raw["name"]
    for key in _BACKUP_JOB_NUMS:
        if key in raw:
            job[key] = None if raw[key] is None else _nonneg_float(raw[key], f"job {key}")
    if "material_unit" in raw and raw["material_unit"] is not None:
        if raw["material_unit"] not in ("g", "ml"):
            raise ValueError("Invalid job material_unit")
        job["material_unit"] = raw["material_unit"]
    if "manual" in raw and raw["manual"] is not None:
        if not isinstance(raw["manual"], bool):
            raise ValueError("Invalid job manual")
        job["manual"] = raw["manual"]
    if "note" in raw and raw["note"] is not None:
        if not isinstance(raw["note"], str):
            raise ValueError("Invalid job note")
        if note := raw["note"].strip()[:200]:
            job["note"] = note
    return job


def _validate_backup_task(raw: Any) -> dict[str, Any]:
    if not isinstance(raw, dict):
        raise ValueError("Invalid task entry")
    task: dict[str, Any] = {
        "id": _backup_id(raw.get("id"), "task id"),
        "machine": _backup_id(raw.get("machine"), "task machine"),
        "done_at": _backup_date(raw.get("done_at"), "task done_at"),
        "hours_at": _nonneg_float(raw.get("hours_at", 0), "task hours_at"),
        "jobs_at": _strict_nonneg_int(raw.get("jobs_at", 0), "task jobs_at"),
    }
    for key in ("key", "name"):
        val = raw.get(key)
        if val is not None and not isinstance(val, str):
            raise ValueError(f"Invalid task {key}")
        task[key] = val
    if (head := raw.get("head")) is not None:
        task["head"] = _nonempty_str(head, "task head")
    eh = raw.get("every_hours")
    ej = raw.get("every_jobs")
    ed = raw.get("every_days")
    task["every_hours"] = None if eh is None else _nonneg_float(eh, "task every_hours")
    task["every_jobs"] = None if ej is None else _strict_nonneg_int(ej, "task every_jobs")
    task["every_days"] = None if ed is None else _strict_nonneg_int(ed, "task every_days")
    if not has_interval(task):
        raise ValueError("Task missing interval")
    log = raw.get("log", [])
    if not isinstance(log, list) or len(log) > 10:
        raise ValueError("Invalid task log")
    task["log"] = [_backup_date(item, "task log") for item in log]
    return task


def _validate_backup(backup: Any) -> dict[str, Any]:
    if not isinstance(backup, dict):
        raise ValueError("Backup must be an object")
    schema = backup.get("schema")
    if isinstance(schema, bool) or schema != 1:
        raise ValueError("Unsupported backup schema")
    raw_jobs = backup.get("jobs")
    raw_tasks = backup.get("tasks")
    if not isinstance(raw_jobs, list) or len(raw_jobs) > k.HISTORY_MAX:
        raise ValueError("Invalid backup jobs")
    if not isinstance(raw_tasks, list) or len(raw_tasks) > _BACKUP_MAX_TASKS:
        raise ValueError("Invalid backup tasks")
    raw_hours = backup.get("hours", {})
    raw_counts = backup.get("job_counts", {})
    if not isinstance(raw_hours, dict) or not isinstance(raw_counts, dict):
        raise ValueError("Invalid backup counters")
    hours = {_backup_id(mid, "hours key"): _nonneg_float(val, "hours value") for mid, val in raw_hours.items()}
    job_counts = {
        _backup_id(mid, "job_counts key"): _strict_nonneg_int(val, "job_counts value")
        for mid, val in raw_counts.items()
    }
    return {
        "jobs": [_validate_backup_job(item) for item in raw_jobs],
        "tasks": [_validate_backup_task(item) for item in raw_tasks],
        "hours": hours,
        "job_counts": job_counts,
    }


class WorkshopManager:
    """One per config entry (single instance)."""

    def __init__(self, hass: HomeAssistant, entry: ConfigEntry) -> None:
        self.hass = hass
        self.entry = entry
        self.store: Store[dict[str, Any]] = Store(hass, k.STORAGE_VERSION, k.STORAGE_KEY)
        self.data: dict[str, Any] = {}
        self.tracker: Tracker | None = None
        self.machines: list[Machine] = []
        self.view: dict[str, Any] = {}
        self._unsubs: list[CALLBACK_TYPE] = []
        self._tracked: CALLBACK_TYPE | None = None
        self._rediscover = True
        self._paused_here: dict[str, datetime] = {}  # paused from the panel: not worth a notification
        self._safety_sent: set[tuple[str, str]] = set()
        self._safety_active: list[dict[str, Any]] = []
        self._save_due: float | None = None
        self._refresh_lock = asyncio.Lock()
        self._debounce = Debouncer(hass, _LOGGER, cooldown=1, immediate=False, function=self.async_refresh)

    @property
    def options(self) -> dict[str, Any]:
        return options_of(self.entry)

    @callback
    def _stored(self) -> dict[str, Any]:
        self._save_due = None
        return self.data

    @callback
    def _save_soon(self, delay: float = 5) -> None:
        """Save within `delay` s, or when Home Assistant stops; an earlier save already planned is kept."""
        now = self.hass.loop.time()
        if self._save_due is not None and now < self._save_due <= now + delay:
            return
        self._save_due = now + delay
        self.store.async_delay_save(self._stored, delay)

    async def _save_now(self) -> None:
        await self.store.async_save(self._stored())

    async def async_start(self) -> None:
        self.data = await self.store.async_load() or {}
        self.tracker = Tracker(self.data)
        # What the automations still have to undo, kept across restarts: the end of the last job of each machine
        # (automatic power off), the extractors the workshop turned on and until when they run.
        self.auto: dict[str, Any] = self.data.setdefault("auto", {})
        self.auto.setdefault("ended", {})
        self.auto.setdefault("extractors_on", [])
        self.auto.setdefault("extract_until", None)
        self.auto.setdefault("dryer_since", {})
        self.auto.setdefault("paused_since", {})
        self.auto.setdefault("hot_idle_since", {})
        await self.async_refresh()
        self._unsubs.append(async_track_time_interval(self.hass, self._tick, timedelta(seconds=k.UPDATE_INTERVAL)))
        for event in (dr.EVENT_DEVICE_REGISTRY_UPDATED, er.EVENT_ENTITY_REGISTRY_UPDATED):
            self._unsubs.append(self.hass.bus.async_listen(event, self._registry_changed))

    async def async_stop(self) -> None:
        for unsub in self._unsubs:
            unsub()
        if self._tracked:
            self._tracked()
        self._debounce.async_cancel()
        await self._save_now()

    @callback
    def _registry_changed(self, _: Event) -> None:
        self._rediscover = True
        self._debounce.async_schedule_call()

    async def _tick(self, _: datetime) -> None:
        await self.async_refresh()

    @callback
    def _state_changed(self, _: Event) -> None:
        self._debounce.async_schedule_call()

    def options_changed(self) -> None:
        self._rediscover = True

    def _electricity_price(self, options: dict[str, Any]) -> float:
        entity_id = str(options.get(k.CONF_ELECTRICITY_PRICE_ENTITY) or "").strip()
        if entity_id:
            value = number(self.hass.states.get(entity_id))
            if value is not None and value >= 0:
                return value
        return float(options[k.CONF_ELECTRICITY_PRICE])

    def _track(self) -> None:
        ent_reg = er.async_get(self.hass)
        ids = {eid for m in self.machines for role, eid in m.entities.items() if role != "camera"}
        ids.update(eid for m in self.machines for eid in m.equipment.values())
        price_entity = str(self.options.get(k.CONF_ELECTRICITY_PRICE_ENTITY) or "").strip()
        if price_entity:
            ids.add(price_entity)
        for m in self.machines:
            for sub_id in m.sub_devices:
                for entry in er.async_entries_for_device(ent_reg, sub_id):
                    if not entry.disabled_by and entry.domain in ("sensor", "binary_sensor"):
                        ids.add(entry.entity_id)
        if self._tracked:
            self._tracked()
        self._tracked = async_track_state_change_event(self.hass, sorted(ids), self._state_changed) if ids else None

    async def async_refresh(self) -> None:
        async with self._refresh_lock:
            await self._async_refresh()

    async def _async_refresh(self) -> None:
        assert self.tracker is not None
        options = self.options
        now = dt_util.utcnow()
        if self._rediscover:
            self.machines = all_machines(self.hass, options[k.CONF_MACHINES])
            self._rediscover = False
            self._track()
        tags: TagIndex = {}
        stock_rows = stock(self.hass, options[k.CONF_SOURCES], tags)
        price_kg = kg_price(stock_rows, float(options[k.CONF_FILAMENT_PRICE]))
        elec_price = self._electricity_price(options)
        views: list[dict[str, Any]] = []
        for machine in self.machines:
            state = machine_state(self.hass, machine)
            # No reading is not the end of a job: it goes on once the machine speaks again, as after a Wi-Fi drop.
            if machine.id in self.data["open"] and state == k.STATE_IDLE and says_nothing(self.hass, machine):
                state = k.STATE_OFFLINE
            view = snapshot(self.hass, machine, state)
            view["units"] = loaded_units(self.hass, machine) if "ams" in options[k.CONF_SOURCES] else []
            views.append(view)
        if tags:  # before the costs, which follow the spools in use
            link_trays(self.hass, views, stock_rows, tags)
        link_spooltracker(views, stock_rows)
        changed = False
        for machine, view in zip(self.machines, views, strict=True):
            energy = energy_kwh(self.hass.states.get(machine.entities.get("energy", "")))
            weight_state = self.hass.states.get(machine.entities.get("weight", ""))
            weight = material(weight_state)
            open_before = machine.id in self.data["open"]
            closed = self.tracker.update(view, energy, weight, now, machine.planned_weight)
            changed = changed or open_before != (machine.id in self.data["open"]) or closed is not None
            wear_price = machine.settings.get(k.CONF_WEAR_PRICE)
            if closed is not None:
                parts = job_cost_parts(
                    closed,
                    options,
                    machine.kind,
                    closed.pop("kg_price", price_kg),
                    wear_price=wear_price,
                    electricity_price=elec_price,
                )
                closed["cost"] = parts["total"]
                closed["cost_material"] = parts["material"]
                closed["cost_energy"] = parts["energy"]
                closed["cost_wear"] = parts["wear"]
                self.auto["ended"][machine.id] = now.isoformat()
                self._fire_job_event(machine, closed)
                await self._notify_job(machine, closed)
            job = self.data["open"].get(machine.id)
            # While it prepares, the weights may still be the previous job's.
            if job and view["state"] in k.ACTIVE_STATES and view["state"] != k.STATE_PREPARING:
                weights = weight_state.attributes if weight_state else {}
                if used_price := job_kg_price(view["units"], weights, stock_rows):
                    job["kg_price"] = used_price  # kept: the spools may be gone once the job ends
            job_price = job.get("kg_price", price_kg) if job else price_kg
            if job and await self._notify_trouble(machine, job, view, silent=not open_before):
                changed = True
            shortage = self._filament_shortage(job, view, weight_state)
            view["filament_shortage"] = shortage
            if job and shortage and not job.get("shortage_told"):
                told = True
                if options[k.CONF_NOTIFY_LOW_STOCK] or options[k.CONF_NOTIFY_ERROR]:
                    title, message = notify_text(
                        self.hass.config.language,
                        "shortage",
                        machine=machine.name,
                        job=job.get("name") or "",
                        needed=shortage["needed_g"],
                        available=shortage["available_g"],
                    )
                    told = await self._notify(title, message, self._picture(machine), critical=True)
                if told:
                    job["shortage_told"] = True
                    changed = True
            view["job_started"] = job["start"] if job else None
            so_far = job and {
                **job,
                "duration_s": (now - (dt_util.parse_datetime(job["start"]) or now)).total_seconds(),
            }
            live_parts = (
                job_cost_parts(so_far, options, machine.kind, job_price, wear_price, elec_price) if so_far else None
            )
            view["job_cost"] = live_parts["total"] if live_parts else None
            view["job_cost_parts"] = (
                {key: live_parts[key] for key in ("material", "energy", "wear")} if live_parts else None
            )
            view["job_cost_total"] = (
                expected_cost(so_far, view, options, job_price, wear_price, elec_price) if so_far else None
            )
            view["hours"] = round(self.data["hours"].get(machine.id, 0) / 3600, 1)
            view["jobs_done"] = self.data["job_counts"].get(machine.id, 0)
            if not view["hidden"] and suggest_tasks(self.data, view, now):
                changed = True
        await self._automations(views, now)
        await self._safety_alerts(views, options, now)
        await self._notify_stock(stock_rows, options, now)
        self.view = self._build(views, stock_rows, options, now)
        await self._check_budget(options, now)
        await self._notify_upkeep(self.view["tasks"], {v["id"] for v in views if not v["hidden"]}, options, now)
        if changed:
            self._save_soon()
        elif self.data["open"]:  # the hours and the energy grow without any other change
            self._save_soon(k.SAVE_INTERVAL_S)
        async_dispatcher_send(self.hass, k.SIGNAL_UPDATE)

    def _build(
        self, views: list[dict[str, Any]], stock_rows: list[dict[str, Any]], options: dict[str, Any], now: datetime
    ) -> dict[str, Any]:
        jobs = self.data["jobs"]
        shown = [v for v in views if not v["hidden"]]
        shown_ids = {v["id"] for v in shown}
        names = {v["id"]: v["name"] for v in views}
        heads = {(v["id"], h["ref"]): h for v in views for h in v.get("heads", []) if h["ref"]}
        tasks = []
        for task in self.data["tasks"]:
            head = heads.get((task["machine"], task.get("head")))
            status = task_status(task, self.data, now, head)
            status["machine_name"] = names.get(task["machine"], "")
            if head:
                status["slot"] = head["slot"]
            tasks.append(status)
        low = float(options[k.CONF_LOW_STOCK_GRAMS])
        alerts = (
            [
                {
                    "kind": "machine",
                    "machine": v["id"],
                    "name": v["name"],
                    "state": v["state"],
                    "text": v["error"] or v["status_text"],
                }
                for v in shown
                if v["state"] in k.ALERT_STATES or v["has_error"]
            ]
            + [
                {
                    "kind": "shortage",
                    "machine": v["id"],
                    "name": v["name"],
                    "needed_g": v["filament_shortage"]["needed_g"],
                    "available_g": v["filament_shortage"]["available_g"],
                    "slot": v["filament_shortage"]["slot"],
                }
                for v in shown
                if v.get("filament_shortage")
            ]
            + list(self._safety_active)
            + [
                {
                    "kind": "task",
                    "machine": t["machine"],
                    "name": t["machine_name"],
                    "task": t["id"],
                    "slot": t.get("slot"),
                    "key": t["key"],
                    "text": t["name"],
                }
                for t in tasks
                if t["state"] == "overdue" and t["machine"] in shown_ids
            ]
        )
        today = start_of_day(now)
        starts = {
            "today": today,
            "hours24": now - timedelta(hours=24),
            "week": last_days(now, 7),
            "month": start_of_month(now),
            "days30": last_days(now, 30),
        }
        # Send the same bounded set used for stats; a busy machine can exceed 100 jobs.
        earliest = min(starts.values())
        recent = [j for j in jobs if (end := dt_util.parse_datetime(j.get("end") or "")) and earliest <= end <= now]
        # Bounded: short laser jobs add up quickly.
        sent = list(reversed(recent[-MAX_SENT_JOBS:]))
        if sent == (before := self.view.get("jobs")):
            sent = before  # the same list as long as nothing changed in it: websocket.py does not send it again
        timeline = [j for j in jobs if (dt_util.parse_datetime(j.get("end") or "") or now) >= today]
        timeline += [{**j, "end": None, "result": "running"} for j in self.data["open"].values()]
        resin_machines = {v["id"] for v in views if v["kind"] == k.KIND_RESIN}
        # A period still going on is compared with the same part of the one before, not with the whole of it.
        prev_starts = {
            "today": today - timedelta(days=1),
            "week": starts["week"] - timedelta(days=7),
            "days30": starts["days30"] - timedelta(days=30),
            "month": previous_month_start(now),
        }
        stats: dict[str, dict[str, Any]] = {}
        for key, start in starts.items():
            cur = period_stats(recent, start, resin_machines)
            if (p_start := prev_starts.get(key)) is not None:
                prev = period_stats(jobs, p_start, resin_machines, until=min(p_start + (now - start), start))
                if prev["jobs"] > 0:
                    cur["prev_cost"] = prev["cost"]
                    cur["prev_hours"] = prev["hours"]
                    cur["prev_success_rate"] = prev["success_rate"]
            stats[key] = cur
        return {
            "version": k.VERSION,
            "now": now.isoformat(),
            "currency": self.hass.config.currency,
            "options": {key: options[key] for key in k.DEFAULTS if key != k.CONF_MACHINES},
            "machine_settings": options[k.CONF_MACHINES],
            "machines": views,
            "stock": stock_rows,
            "low_stock": [r for r in stock_rows if low_stock(r, low)],
            "jobs": sent,
            "timeline": timeline,
            "period_starts": {key: start.isoformat() for key, start in starts.items()},
            "stats": stats,
            "tasks": sorted(tasks, key=lambda t: -t["ratio"]),
            "alerts": alerts,
            "auto_status": self._auto_status(shown, options, now),
            "running": len([v for v in shown if v["state"] in k.ACTIVE_STATES]),
        }

    def _auto_status(self, shown: list[dict[str, Any]], options: dict[str, Any], now: datetime) -> list[dict[str, Any]]:
        auto = self.auto
        by_id = {m.id: m for m in self.machines}
        items: list[dict[str, Any]] = []
        for view in shown:
            mid = view["id"]
            machine = by_id[mid]
            enabled = machine.settings.get(k.CONF_AUTO_OFF, options[k.CONF_AUTO_OFF])
            ended = dt_util.parse_datetime(auto.get("ended", {}).get(mid) or "")
            if (
                ended is not None
                and enabled
                and "switch" in machine.entities
                and view["switch_on"]
                and view["state"] not in k.ACTIVE_STATES
            ):
                delay = timedelta(minutes=float(options[k.CONF_AUTO_OFF_DELAY]))
                left_min = max(0, ceil((ended + delay - now).total_seconds() / 60))
                cooling = not cooled_down(self.hass, machine, float(options[k.CONF_AUTO_OFF_TEMP]))
                items.append(
                    {"kind": "auto_off", "machine": mid, "name": view["name"], "minutes": left_min, "cooling": cooling}
                )
            dryer_since = dt_util.parse_datetime(auto.get("dryer_since", {}).get(mid) or "")
            if machine.kind == k.KIND_DRYER and options[k.CONF_DRYER_AUTO_OFF] and view["switch_on"] and dryer_since:
                max_h = float(options[k.CONF_DRYER_MAX_HOURS])
                hum = float(options[k.CONF_DRYER_HUMIDITY])
                left_min_opt = (
                    max(0, ceil((dryer_since + timedelta(hours=max_h) - now).total_seconds() / 60))
                    if max_h > 0
                    else None
                )
                items.append(
                    {
                        "kind": "dryer",
                        "machine": mid,
                        "name": view["name"],
                        "minutes": left_min_opt,
                        "humidity": hum or None,
                    }
                )
        until = dt_util.parse_datetime(auto.get("extract_until") or "")
        if auto.get("extractors_on") and until is not None and until > now:
            items.append({"kind": "extractor", "minutes": max(0, ceil((until - now).total_seconds() / 60))})
        return items

    async def _check_budget(self, options: dict[str, Any], now: datetime) -> None:
        budget = float(options[k.CONF_MONTHLY_BUDGET])
        month_cost = float(self.view["stats"]["month"]["cost"] or 0)
        if budget <= 0 or month_cost < budget:
            return
        month_key = dt_util.as_local(now).strftime("%Y-%m")
        if self.data.get("budget_fired") != month_key:
            self.data["budget_fired"] = month_key
            self.hass.bus.async_fire(
                k.EVENT_BUDGET_EXCEEDED,
                {"month": month_key, "cost": month_cost, "budget": budget, "currency": self.hass.config.currency},
            )
            self._save_soon()
        if self.data.get("budget_told") == month_key:
            return
        cur = self.hass.config.currency
        title, msg = notify_text(
            self.hass.config.language,
            "budget_exceeded",
            cost=f"{month_cost:.2f} {cur}",
            budget=f"{budget:.2f} {cur}",
        )
        if await self._notify(title, msg):
            self.data["budget_told"] = month_key
            self._save_soon()

    # ── Automations ──

    async def _automations(self, views: list[dict[str, Any]], now: datetime) -> None:
        options = self.options
        auto = self.auto
        before = repr(auto)
        by_id = {m.id: m for m in self.machines}
        for view in views:
            machine = by_id[view["id"]]
            enabled = machine.settings.get(k.CONF_AUTO_OFF, options[k.CONF_AUTO_OFF])
            ended = dt_util.parse_datetime(auto["ended"].get(view["id"]) or "")
            if ended is None or view["state"] in k.ACTIVE_STATES or not enabled or "switch" not in machine.entities:
                if ended is not None and (view["state"] in k.ACTIVE_STATES or not enabled):
                    del auto["ended"][view["id"]]
                continue
            if self.hass.states.is_state(machine.entities["switch"], "off"):
                # Cut by hand meanwhile: nothing left to do, or the plug would go off at its next start.
                del auto["ended"][view["id"]]
                continue
            cool = cooled_down(self.hass, machine, float(options[k.CONF_AUTO_OFF_TEMP]))
            if now - ended >= timedelta(minutes=float(options[k.CONF_AUTO_OFF_DELAY])) and cool:
                del auto["ended"][view["id"]]
                if view["switch_on"]:
                    eid = machine.entities["switch"]
                    await self._call(_power_domain(eid), "turn_off", eid)
        dryer_since: dict[str, str] = auto.setdefault("dryer_since", {})
        for view in views:
            machine = by_id[view["id"]]
            if machine.kind != k.KIND_DRYER or "switch" not in machine.entities:
                continue
            eid = machine.entities["switch"]
            if not options[k.CONF_DRYER_AUTO_OFF] or self.hass.states.is_state(eid, "off"):
                dryer_since.pop(view["id"], None)
                continue
            if not view["switch_on"]:  # unavailable for a moment: the time already run still counts
                continue
            since = dt_util.parse_datetime(dryer_since.setdefault(view["id"], now.isoformat())) or now
            hum_limit = float(options[k.CONF_DRYER_HUMIDITY])
            max_h = float(options[k.CONF_DRYER_MAX_HOURS])
            dry_enough = hum_limit > 0 and view.get("humidity") is not None and view["humidity"] <= hum_limit
            timed_out = max_h > 0 and now - since >= timedelta(hours=max_h)
            if dry_enough or timed_out:  # asked again at each evaluation until the dryer is really off
                await self._call(_power_domain(eid), "turn_off", eid)
        extractors = [m for m in self.machines if m.kind == k.KIND_EXTRACTOR and "switch" in m.entities]
        aq_limit = float(options.get(k.CONF_AIR_QUALITY_THRESHOLD) or 0)
        air_bad = aq_limit > 0 and any(v.get("air_quality") is not None and v["air_quality"] >= aq_limit for v in views)
        needs = options[k.CONF_EXTRACTOR_FOLLOW] and (
            air_bad
            or any(
                v["state"] == k.STATE_RUNNING
                and (v["kind"] == k.KIND_LASER or by_id[v["id"]].settings.get("needs_extraction"))
                for v in views
            )
        )
        until = dt_util.parse_datetime(auto["extract_until"] or "")
        if needs:
            auto["extract_until"] = (now + timedelta(minutes=float(options[k.CONF_EXTRACTOR_DELAY]))).isoformat()
            for m in extractors:
                eid = m.entities["switch"]
                if self.hass.states.is_state(eid, "off") and m.id not in auto["extractors_on"]:
                    await self._call(_power_domain(eid), "turn_on", eid)
                    auto["extractors_on"].append(m.id)
        elif until is not None and now >= until:
            auto["extract_until"] = None
            for m in extractors:
                if m.id in auto["extractors_on"]:
                    eid = m.entities["switch"]
                    await self._call(_power_domain(eid), "turn_off", eid)
            auto["extractors_on"].clear()
        if repr(auto) != before:
            self._save_soon()

    async def _safety_alerts(self, views: list[dict[str, Any]], options: dict[str, Any], now: datetime) -> None:
        auto = self.auto
        paused_since: dict[str, str] = auto.setdefault("paused_since", {})
        hot_since: dict[str, str] = auto.setdefault("hot_idle_since", {})
        before = (repr(paused_since), repr(hot_since))
        pause_min = float(options[k.CONF_PAUSE_ALERT_MIN])
        hot_temp = float(options[k.CONF_HOT_IDLE_TEMP])
        by_id = {m.id: m for m in self.machines}
        active: list[dict[str, Any]] = []
        live_keys: set[tuple[str, str]] = set()

        async def _emit(
            mid: str, name: str, reason: str, detail: dict[str, Any], view: dict[str, Any], machine: Machine
        ) -> None:
            key = (mid, reason)
            live_keys.add(key)
            active.append({"kind": "safety", "reason": reason, "machine": mid, "name": name, **detail})
            if key in self._safety_sent:
                return
            self._safety_sent.add(key)
            self.hass.bus.async_fire(
                k.EVENT_SAFETY_ALERT,
                {"machine_id": mid, "machine_name": name, "reason": reason, **detail},
            )
            title, msg = notify_text(
                self.hass.config.language, reason, machine=name, job=view.get("job") or "", **detail
            )
            await self._notify(title, msg, self._picture(machine), critical=True)

        for view in views:
            mid, name = view["id"], view["name"]
            if view["hidden"]:
                paused_since.pop(mid, None)
                hot_since.pop(mid, None)
                continue
            if pause_min > 0 and view["state"] == k.STATE_PAUSED:
                since = dt_util.parse_datetime(paused_since.setdefault(mid, now.isoformat())) or now
                if now - since >= timedelta(minutes=pause_min):
                    mins = round((now - since).total_seconds() / 60)
                    await _emit(mid, name, "long_pause", {"minutes": mins}, view, by_id[mid])
            else:
                paused_since.pop(mid, None)
            temp = max_nozzle_temp(self.hass, by_id[mid]) if hot_temp > 0 else None
            if hot_temp > 0 and view["state"] == k.STATE_IDLE and temp is not None and temp >= hot_temp:
                since = dt_util.parse_datetime(hot_since.setdefault(mid, now.isoformat())) or now
                ended = dt_util.parse_datetime(auto["ended"].get(mid) or "")
                if now - since >= HOT_IDLE_GRACE and (ended is None or now - ended >= HOT_IDLE_GRACE):
                    await _emit(mid, name, "hot_idle", {"temp": round(temp)}, view, by_id[mid])
            else:
                hot_since.pop(mid, None)
        self._safety_sent &= live_keys
        self._safety_active = active
        if (repr(paused_since), repr(hot_since)) != before:
            self._save_soon()

    async def _call(self, domain: str, service: str, entity_id: str) -> None:
        try:
            await self.hass.services.async_call(domain, service, {"entity_id": entity_id}, blocking=False)
        except Exception:  # noqa: BLE001 - an automation must never stop the evaluation
            _LOGGER.exception("Could not call %s.%s on %s", domain, service, entity_id)

    # ── Notifications ──

    async def _notify(
        self, title: str, message: str, data: dict[str, Any] | None = None, *, critical: bool = False
    ) -> bool:
        """Send a notification; False when the quiet hours hold it back."""
        target = str(self.options[k.CONF_NOTIFY] or "").strip()
        if not target:
            return True
        if in_quiet_hours(self.options, dt_util.utcnow()) and not (
            critical and self.options[k.CONF_QUIET_ALLOW_ERRORS]
        ):
            return False
        domain, _, service = target.partition(".")
        if not service:
            domain, service = "notify", domain
        try:
            await self.hass.services.async_call(
                domain,
                service,
                {"title": title, "message": message, **({"data": data} if data else {})},
                blocking=False,
            )
        except Exception:  # noqa: BLE001
            _LOGGER.exception("Could not send the notification with %s", target)
        return True

    async def _notify_job(self, machine: Machine, job: dict[str, Any]) -> None:
        options = self.options
        failed = job["result"] == "failed"
        if (failed and not options[k.CONF_NOTIFY_ERROR]) or (not failed and not options[k.CONF_NOTIFY_END]):
            return
        if job["result"] == "cancelled":
            return
        title, message = notify_text(
            self.hass.config.language,
            "failed" if failed else "finished",
            machine=machine.name,
            job=job.get("name") or "",
        )
        if not failed:
            details: list[str] = []
            if (duration := job.get("duration_s") or 0) >= 60:
                details.append(_format_duration(duration))
            if (cost := job.get("cost")) is not None and cost > 0:
                details.append(f"{cost:.2f} {self.hass.config.currency}")
            if details:
                message = f"{message} ({' · '.join(details)})"
        await self._notify(title, message, self._picture(machine), critical=failed)

    @staticmethod
    def _picture(machine: Machine) -> dict[str, Any] | None:
        camera = machine.entities.get("camera")
        return {"image": f"/api/camera_proxy/{camera}"} if camera else None

    async def _notify_trouble(
        self, machine: Machine, job: dict[str, Any], view: dict[str, Any], silent: bool = False
    ) -> bool:
        """Tell once a pause or an error in the middle of a job; True when what was told changed.

        `silent`: a job just seen, whose warnings were there before it.
        """
        state = view["state"]
        if state not in k.ACTIVE_STATES:  # offline for a while: nothing new is known
            return False
        told: list[str] = job.get("told", [])
        paused = state == k.STATE_PAUSED
        warned = view["has_error"] and not view["cancelled"]
        now_told = [key for key, on in (("paused", paused), ("error", warned)) if on]
        if now_told == told:
            return False
        job["told"] = now_told
        asked = self._paused_here.pop(machine.id, None) if paused else None
        by_hand = asked is not None and dt_util.utcnow() - asked < PAUSE_ANSWER
        new = [key for key in now_told if key not in told]
        # A pause often comes with its error: one notification for both.
        if silent or not new or "paused" in told or not self.options[k.CONF_NOTIFY_ERROR]:
            return True
        if new == ["paused"] and by_hand:
            return True
        title, message = notify_text(self.hass.config.language, new[0], machine=machine.name, job=job.get("name") or "")
        await self._notify(
            title, f"{message} {view['error']}" if view["error"] else message, self._picture(machine), critical=True
        )
        return True

    async def _notify_stock(self, rows: list[dict[str, Any]], options: dict[str, Any], now: datetime) -> None:
        if not options[k.CONF_NOTIFY_LOW_STOCK]:
            return
        sent = self.data.setdefault("low_sent", {})
        low = float(options[k.CONF_LOW_STOCK_GRAMS])
        for row in rows:
            identity = row.get("spool_id") or row["name"]
            key = f"{row['source']}:{row['entity_id']}:{identity}"
            # Before 1.8.0 SpoolTracker's spools were Filament Manager's: do not tell them again.
            if row["source"] == "spooltracker" and (
                told := sent.pop(f"filament_manager:{key.partition(':')[2]}", None)
            ):
                sent.setdefault(key, told)
            # An empty spool is not "low" in the panel, but it still deserves a notification.
            grams = row["remaining_g"]
            if grams is None or grams >= low:
                sent.pop(key, None)
                continue
            last = dt_util.parse_datetime(sent.get(key) or "")
            if last is not None and now - last < LOW_STOCK_REPEAT:
                continue
            title, message = notify_text(
                self.hass.config.language, "low_stock", name=row["name"], grams=round(row["remaining_g"])
            )
            if await self._notify(title, message):  # held back by the quiet hours: told once they end
                sent[key] = now.isoformat()
            self._save_soon()

    # ── Actions from the panel ──

    async def async_action(self, machine_id: str, action: str) -> None:
        machine = next((m for m in self.machines if m.id == machine_id), None)
        if machine is None:
            raise KeyError(machine_id)
        ents = machine.entities
        if action in ("pause", "resume", "stop") and action in ents:
            if action == "pause":
                self._paused_here[machine_id] = dt_util.utcnow()
            await self.hass.services.async_call("button", "press", {"entity_id": ents[action]}, blocking=True)
        elif action == "light" and "light" in ents:
            await self.hass.services.async_call("light", "toggle", {"entity_id": ents["light"]}, blocking=True)
        elif action in ("power_on", "power_off") and "switch" in ents:
            eid = ents["switch"]
            await self.hass.services.async_call(
                _power_domain(eid),
                "turn_on" if action == "power_on" else "turn_off",
                {"entity_id": eid},
                blocking=True,
            )
        else:
            raise ValueError(action)
        self._debounce.async_schedule_call()

    def _head_hours(self, machine_id: str, ref: str) -> float:
        machine = next((m for m in self.machines if m.id == machine_id), None)
        if machine:
            for head in rack_heads(self.hass, machine):
                if head["ref"] == ref and head["hours"] is not None:
                    return head["hours"]
        raise ValueError("Head counter unavailable")

    async def async_task(self, op: str, payload: dict[str, Any]) -> None:
        now = dt_util.utcnow()
        tasks: list[dict[str, Any]] = self.data["tasks"]
        if op == "add":
            mid = payload["machine"]
            ref = payload.get("head")
            hours = payload.get("every_hours")
            task = new_task(
                mid,
                "check_nozzle" if ref else None,
                payload.get("name") or "",
                hours,
                payload.get("every_jobs"),
                payload.get("every_days"),
                self.data,
                now,
            )
            if not has_interval(task):
                raise ValueError("Expected an interval in hours, jobs or days")
            if ref:
                if not hours or not isfinite(hours) or hours <= 0 or task["every_jobs"] or task["every_days"]:
                    raise ValueError("Expected a positive interval in hours")
                if any(t.get("head") == ref and t["machine"] == mid for t in tasks):
                    raise ValueError("Head already tracked")
                task.update(head=ref, hours_at=self._head_hours(mid, ref))
            tasks.append(task)
        else:
            task = next((t for t in tasks if t["id"] == payload["id"]), None)
            if task is None:
                raise KeyError(payload["id"])
            if op == "done":
                hours = self._head_hours(task["machine"], task["head"]) if task.get("head") else None
                mark_done(task, self.data, now, hours)
            elif op == "delete":
                tasks.remove(task)
            elif op == "update":
                if task.get("head"):
                    raise ValueError("Head reminders require a new baseline")
                keys = ("name", "every_hours", "every_jobs", "every_days")
                changes = {key: payload[key] for key in keys if key in payload}
                if not has_interval({**task, **changes}):
                    raise ValueError("Expected an interval in hours, jobs or days")
                task.update(changes)
        await self._save_now()
        await self.async_refresh()

    @staticmethod
    def _filament_shortage(
        job: dict[str, Any] | None, view: dict[str, Any], weight_state: Any
    ) -> dict[str, Any] | None:
        """The spool that lacks the most for what is left to print, None when they all have enough."""
        # While it prepares, the weights may still be the previous job's.
        if not job or view["state"] not in k.ACTIVE_STATES or view["state"] == k.STATE_PREPARING:
            return None
        if view["kind"] != k.KIND_PRINTER:
            return None
        planned = job.get("planned_g")
        if not planned or planned <= 0:
            return None
        # What the spools hold goes down as the job prints: compare it with what is left to print, not the whole job.
        to_print = 1 - min(100.0, max(0.0, view.get("progress") or 0)) / 100
        weights = weight_state.attributes if weight_state else {}
        slots = [s for u in view.get("units", []) for s in u.get("slots", []) if not s.get("empty")]
        worst: dict[str, Any] | None = None
        matched = False
        for slot in slots:
            wk = slot.get("weight_key")
            if not wk or wk not in weights:
                continue
            matched = True
            needed = (finite(weights.get(wk)) or 0) * to_print
            avail = slot.get("grams")
            if needed and avail is not None and needed > avail:
                deficit = needed - avail
                if worst is None or deficit > worst["_deficit"]:
                    worst = {
                        "needed_g": round(needed, 1),
                        "available_g": round(avail, 1),
                        "slot": slot.get("name") or slot.get("material") or "",
                        "_deficit": deficit,
                    }
        if not matched:
            active = [s for s in slots if s.get("active") and s.get("grams") is not None]
            if len(active) == 1:
                slot = active[0]
                left_needed = planned * to_print
                if left_needed > slot["grams"]:
                    worst = {
                        "needed_g": round(left_needed, 1),
                        "available_g": round(slot["grams"], 1),
                        "slot": slot.get("name") or slot.get("material") or "",
                    }
        if worst is not None:
            worst.pop("_deficit", None)
        return worst

    def _fire_job_event(self, machine: Machine, job: dict[str, Any]) -> None:
        if job["result"] not in ("finished", "failed"):
            return
        event_type = k.EVENT_JOB_FINISHED if job["result"] == "finished" else k.EVENT_JOB_FAILED
        self.hass.bus.async_fire(
            event_type,
            {
                "machine_id": machine.id,
                "machine_name": machine.name,
                "job_id": job["id"],
                "job_name": job.get("name", ""),
                "duration_s": job.get("duration_s", 0),
                "material_g": job.get("material_g"),
                "material_unit": job.get("material_unit", "g"),
                "energy_kwh": job.get("energy_kwh"),
                "cost": job.get("cost"),
                "result": job["result"],
            },
        )

    async def _notify_upkeep(
        self, tasks: list[dict[str, Any]], shown_ids: set[str], options: dict[str, Any], now: datetime
    ) -> None:
        sent = self.data.setdefault("upkeep_sent", {})
        fired: list[str] = self.data.setdefault("upkeep_fired", [])  # stored: a restart does not fire them again
        overdue = [t for t in tasks if t["state"] == "overdue" and t["machine"] in shown_ids]
        overdue_ids = {t["id"] for t in overdue}
        for task_id in list(sent):
            if task_id not in overdue_ids:
                sent.pop(task_id, None)
        fired[:] = [task_id for task_id in fired if task_id in overdue_ids]
        for task in overdue:
            tid = task["id"]
            last = dt_util.parse_datetime(sent.get(tid) or "")
            task_label = task.get("name") or task.get("key") or ""
            if tid not in fired:
                fired.append(tid)
                self._save_soon()
                self.hass.bus.async_fire(
                    k.EVENT_UPKEEP_DUE,
                    {
                        "task_id": tid,
                        "machine_id": task["machine"],
                        "machine_name": task.get("machine_name", ""),
                        "task_name": task_label,
                    },
                )
            if not options[k.CONF_NOTIFY_UPKEEP] or (last is not None and now - last < LOW_STOCK_REPEAT):
                continue
            title, message = notify_text(
                self.hass.config.language,
                "upkeep_due",
                machine=task.get("machine_name", ""),
                task=task_label,
            )
            if await self._notify(title, message):  # held back by the quiet hours: told once they end
                sent[tid] = now.isoformat()
                self._save_soon()

    async def async_job(self, op: str, payload: dict[str, Any]) -> None:
        jobs: list[dict[str, Any]] = self.data["jobs"]
        if op == "add":
            machine = next((m for m in self.machines if m.id == payload["machine"]), None)
            if machine is None:
                raise KeyError(payload["machine"])
            duration_s = round(float(payload.get("duration_min") or 0) * 60)
            end = dt_util.parse_datetime(payload.get("end") or "") or dt_util.utcnow()
            if end.tzinfo is None:
                end = end.replace(tzinfo=dt_util.get_default_time_zone())
            start = end - timedelta(seconds=duration_s)
            material_g = payload.get("material_g")
            note = str(payload.get("note") or "").strip()[:200]
            job: dict[str, Any] = {
                "id": uuid.uuid4().hex[:12],
                "machine": machine.id,
                "name": str(payload.get("name") or "").strip(),
                "start": start.isoformat(),
                "end": end.isoformat(),
                "duration_s": duration_s,
                "result": payload.get("result") or "finished",
                "energy_kwh": payload.get("energy_kwh"),
                "material_g": material_g,
                "manual": True,
            }
            if machine.kind == k.KIND_RESIN and material_g is not None:
                job["material_unit"] = "ml"
            if note:
                job["note"] = note
            if payload.get("cost") is not None:
                job["cost"] = round(float(payload["cost"]), 4)
            else:
                options = self.options
                price_kg = kg_price(stock(self.hass, options[k.CONF_SOURCES]), float(options[k.CONF_FILAMENT_PRICE]))
                parts = job_cost_parts(
                    job,
                    options,
                    machine.kind,
                    price_kg,
                    wear_price=machine.settings.get(k.CONF_WEAR_PRICE),
                    electricity_price=self._electricity_price(options),
                )
                job["cost"] = parts["total"]
                job["cost_material"] = parts["material"]
                job["cost_energy"] = parts["energy"]
                job["cost_wear"] = parts["wear"]
            jobs.append(job)
            jobs.sort(key=lambda item: item.get("end") or "")
            del jobs[: -k.HISTORY_MAX]
            self.data["job_counts"][machine.id] = self.data["job_counts"].get(machine.id, 0) + 1
            self.data["hours"][machine.id] = self.data["hours"].get(machine.id, 0) + duration_s
        else:
            job = next((j for j in jobs if j.get("id") == payload["id"]), None)
            if job is None:
                raise KeyError(payload["id"])
            if op == "delete":
                jobs.remove(job)
                mid = job.get("machine")
                if mid and self.data["job_counts"].get(mid, 0) > 0:
                    self.data["job_counts"][mid] -= 1
                if mid and job.get("manual"):  # its hours were added with it; a recorded job's were really run
                    self.data["hours"][mid] = max(0, self.data["hours"].get(mid, 0) - (job.get("duration_s") or 0))
            elif op == "update":
                if "result" in payload:
                    job["result"] = payload["result"]
                if "name" in payload:
                    job["name"] = payload["name"].strip()
                if "note" in payload:
                    note = payload["note"].strip()[:200]
                    if note:
                        job["note"] = note
                    else:
                        job.pop("note", None)
                if "cost" in payload and payload["cost"] is not None:
                    correct_cost(job, float(payload["cost"]))
        await self._save_now()
        await self.async_refresh()

    async def async_forget_machine(self, machine_id: str) -> None:
        """Drop stored state for a deleted manual machine while keeping its past jobs."""
        removed = {t["id"] for t in self.data.get("tasks", []) if t.get("machine") == machine_id}
        self.data["tasks"] = [t for t in self.data.get("tasks", []) if t.get("machine") != machine_id]
        sent = self.data.get("upkeep_sent")
        if isinstance(sent, dict):
            for tid in removed:
                sent.pop(tid, None)
        fired = self.data.get("upkeep_fired")
        if isinstance(fired, list):
            fired[:] = [tid for tid in fired if tid not in removed]
        for key in ("open", "hours", "job_counts", "last"):
            self.data.get(key, {}).pop(machine_id, None)
        seeded = self.data.get("seeded")
        if isinstance(seeded, list) and machine_id in seeded:
            seeded.remove(machine_id)
        for auto_key in ("ended", "dryer_since", "paused_since", "hot_idle_since"):
            self.auto.get(auto_key, {}).pop(machine_id, None)
        self._safety_sent = {item for item in self._safety_sent if item[0] != machine_id}
        extractors_on = self.auto.get("extractors_on")
        if isinstance(extractors_on, list) and machine_id in extractors_on:
            extractors_on.remove(machine_id)
        await self._save_now()

    def export_backup(self) -> dict[str, Any]:
        """Return a JSON-serializable snapshot of workshop history, upkeep tasks and counters."""
        return {
            "schema": 1,
            "exported_at": dt_util.utcnow().isoformat(),
            "jobs": deepcopy(self.data.get("jobs", [])),
            "tasks": deepcopy(self.data.get("tasks", [])),
            "hours": dict(self.data.get("hours", {})),
            "job_counts": dict(self.data.get("job_counts", {})),
        }

    async def async_import_backup(self, backup: Any, mode: str = "merge") -> dict[str, int]:
        """Validate and merge or replace stored jobs, tasks and machine counters without touching open jobs."""
        if mode not in ("merge", "replace"):
            raise ValueError("Invalid import mode")
        clean = _validate_backup(backup)
        if mode == "replace":
            jobs = clean["jobs"]
            jobs.sort(key=lambda item: item.get("end") or "")
            del jobs[: -k.HISTORY_MAX]
            self.data["jobs"] = jobs
            self.data["tasks"] = clean["tasks"]
            self.data["hours"] = clean["hours"]
            self.data["job_counts"] = clean["job_counts"]
            added_jobs = len(jobs)
            added_tasks = len(clean["tasks"])
        else:
            jobs = self.data.setdefault("jobs", [])
            seen_jobs = {j.get("id") for j in jobs}
            added_jobs = 0
            for job in clean["jobs"]:
                if job["id"] in seen_jobs:
                    continue
                jobs.append(job)
                seen_jobs.add(job["id"])
                added_jobs += 1
            jobs.sort(key=lambda item: item.get("end") or "")
            del jobs[: -k.HISTORY_MAX]
            tasks: list[dict[str, Any]] = self.data.setdefault("tasks", [])
            seen_tasks = {t.get("id") for t in tasks}
            seen_heads = {(t.get("machine"), t.get("head")) for t in tasks if t.get("head")}
            added_tasks = 0
            for task in clean["tasks"]:
                head_key = (task["machine"], task["head"]) if task.get("head") else None
                if task["id"] in seen_tasks or (head_key is not None and head_key in seen_heads):
                    continue
                tasks.append(task)
                seen_tasks.add(task["id"])
                if head_key is not None:
                    seen_heads.add(head_key)
                added_tasks += 1
            hours: dict[str, float] = self.data.setdefault("hours", {})
            for mid, val in clean["hours"].items():
                hours[mid] = max(float(hours.get(mid, 0)), val)
            counts: dict[str, int] = self.data.setdefault("job_counts", {})
            for mid, val in clean["job_counts"].items():
                counts[mid] = max(int(counts.get(mid, 0)), val)
        await self._save_now()
        await self.async_refresh()
        return {"jobs": added_jobs, "tasks": added_tasks}

    def diagnostics(self) -> dict[str, Any]:
        return {
            "machines": [
                {
                    "id": m.id,
                    "kind": m.kind,
                    "integration": m.integration,
                    "model": m.model,
                    "roles": sorted(m.entities),
                }
                for m in self.machines
            ],
            "jobs": len(self.data.get("jobs", [])),
            "open": list(self.data.get("open", {})),
            "tasks": len(self.data.get("tasks", [])),
        }
