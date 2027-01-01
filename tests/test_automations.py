"""The automations remember what they still have to undo across a restart, and the month cost resets monthly."""

from __future__ import annotations

from datetime import timedelta

from homeassistant.core import HomeAssistant, ServiceCall
from homeassistant.util import dt as dt_util
from pytest_homeassistant_custom_component.common import MockConfigEntry, async_mock_service

from custom_components.workshop import const as k
from custom_components.workshop.const import DOMAIN

LASER = {"name": "Laser", "kind": k.KIND_LASER, "manual": True, "entities": {"running": "binary_sensor.laser_busy"}}
FAN = {"name": "Fan", "kind": k.KIND_EXTRACTOR, "manual": True, "entities": {"switch": "switch.fan"}}


async def _setup(hass: HomeAssistant) -> MockConfigEntry:
    options = {
        k.CONF_MACHINES: {"manual_laser": LASER, "manual_fan": FAN},
        k.CONF_EXTRACTOR_DELAY: 5,
        k.CONF_EXTRACTOR_FOLLOW: True,
    }
    entry = MockConfigEntry(domain=DOMAIN, title="Workshop", data={}, options=options)
    entry.add_to_hass(hass)
    assert await hass.config_entries.async_setup(entry.entry_id)
    await hass.async_block_till_done()
    return entry


async def test_extractor_follows_the_laser_and_survives_a_restart(hass: HomeAssistant, hass_storage) -> None:
    on: list[ServiceCall] = async_mock_service(hass, "switch", "turn_on")
    off: list[ServiceCall] = async_mock_service(hass, "switch", "turn_off")
    hass.states.async_set("switch.fan", "off")
    hass.states.async_set("binary_sensor.laser_busy", "on")
    entry = await _setup(hass)
    manager = entry.runtime_data
    assert len(on) == 1 and manager.auto["extractors_on"] == ["manual_fan"]
    # The user turns the fan off by hand: the workshop does not switch it back on at every evaluation.
    await manager.async_refresh()
    assert len(on) == 1

    # Home Assistant restarts while cutting: the new manager still knows it turned the fan on.
    await hass.config_entries.async_unload(entry.entry_id)
    assert hass_storage[k.STORAGE_KEY]["data"]["auto"]["extractors_on"] == ["manual_fan"]
    hass.states.async_set("binary_sensor.laser_busy", "off")
    assert await hass.config_entries.async_setup(entry.entry_id)
    await hass.async_block_till_done()
    manager = entry.runtime_data
    manager.auto["extract_until"] = (dt_util.utcnow() - timedelta(seconds=1)).isoformat()
    await manager.async_refresh()
    assert len(off) == 1 and manager.auto["extractors_on"] == []


async def test_month_cost_resets_on_the_first(hass: HomeAssistant) -> None:
    await _setup(hass)
    state = hass.states.get("sensor.workshop_cost_this_month")
    assert state is not None
    reset = dt_util.parse_datetime(state.attributes["last_reset"])
    assert reset is not None and dt_util.as_local(reset).day == 1 and dt_util.as_local(reset).hour == 0


async def test_a_low_spooltracker_spool_is_not_told_again_after_the_update(hass: HomeAssistant, hass_storage) -> None:
    sent: list[ServiceCall] = async_mock_service(hass, "notify", "phone")
    told = dt_util.utcnow().isoformat()
    spools = "sensor.spooltracker_available_spools"
    hass_storage[k.STORAGE_KEY] = {
        "version": k.STORAGE_VERSION,
        "data": {"low_sent": {f"filament_manager:{spools}:a": told}},
    }
    hass.states.async_set(
        spools,
        "2",
        {"spools": [{"id": "a", "name": "Told", "remaining_g": 40}, {"id": "b", "name": "New", "remaining_g": 40}]},
    )
    entry = MockConfigEntry(domain=DOMAIN, title="Workshop", data={}, options={k.CONF_NOTIFY: "notify.phone"})
    entry.add_to_hass(hass)
    assert await hass.config_entries.async_setup(entry.entry_id)
    await hass.async_block_till_done()
    assert [("New" in str(call.data), "Told" in str(call.data)) for call in sent] == [(True, False)]
    assert entry.runtime_data.data["low_sent"][f"spooltracker:{spools}:a"] == told


async def test_extractor_starts_on_air_quality_threshold(hass: HomeAssistant) -> None:
    on: list[ServiceCall] = async_mock_service(hass, "switch", "turn_on")
    hass.states.async_set("switch.fan", "off")
    hass.states.async_set("binary_sensor.laser_busy", "off")
    hass.states.async_set("sensor.laser_pm25", "10")
    laser = {**LASER, "entities": {**LASER["entities"], "air_quality": "sensor.laser_pm25"}}
    options = {
        k.CONF_MACHINES: {"manual_laser": laser, "manual_fan": FAN},
        k.CONF_EXTRACTOR_FOLLOW: True,
        k.CONF_AIR_QUALITY_THRESHOLD: 0,
    }
    entry = MockConfigEntry(domain=DOMAIN, title="Workshop", data={}, options=options)
    entry.add_to_hass(hass)
    assert await hass.config_entries.async_setup(entry.entry_id)
    await hass.async_block_till_done()
    hass.states.async_set("sensor.laser_pm25", "80")
    await entry.runtime_data.async_refresh()
    assert len(on) == 0
    hass.config_entries.async_update_entry(entry, options={**options, k.CONF_AIR_QUALITY_THRESHOLD: 35})
    await hass.async_block_till_done()
    assert len(on) == 1
    assert await hass.config_entries.async_unload(entry.entry_id)


async def test_upkeep_notification_and_event_fire_once_per_week(hass: HomeAssistant, freezer) -> None:
    sent: list[ServiceCall] = async_mock_service(hass, "notify", "phone")
    events = []
    hass.bus.async_listen(k.EVENT_UPKEEP_DUE, lambda ev: events.append(ev.data))
    options = {
        k.CONF_MACHINES: {"manual_laser": LASER},
        k.CONF_NOTIFY: "notify.phone",
        k.CONF_NOTIFY_UPKEEP: True,
    }
    entry = MockConfigEntry(domain=DOMAIN, title="Workshop", data={}, options=options)
    entry.add_to_hass(hass)
    assert await hass.config_entries.async_setup(entry.entry_id)
    await hass.async_block_till_done()
    manager = entry.runtime_data
    await manager.async_task("add", {"machine": "manual_laser", "name": "Lens", "every_days": 1})
    manager.data["tasks"][-1]["done_at"] = (dt_util.utcnow() - timedelta(days=3)).isoformat()
    await manager.async_refresh()
    await hass.async_block_till_done()
    assert len(sent) == 1 and len(events) == 1 and events[0]["task_name"] == "Lens"
    await manager.async_refresh()
    await hass.async_block_till_done()
    assert len(sent) == 1 and len(events) == 1
    freezer.tick(timedelta(days=8))
    await manager.async_refresh()
    await hass.async_block_till_done()
    assert len(sent) == 2 and len(events) == 1
    assert await hass.config_entries.async_unload(entry.entry_id)


async def test_extractor_supports_fan_entity(hass: HomeAssistant) -> None:
    on: list[ServiceCall] = async_mock_service(hass, "fan", "turn_on")
    off: list[ServiceCall] = async_mock_service(hass, "fan", "turn_off")
    hass.states.async_set("fan.atelier", "off")
    hass.states.async_set("binary_sensor.laser_busy", "on")
    fan = {"name": "Fan", "kind": k.KIND_EXTRACTOR, "manual": True, "entities": {"switch": "fan.atelier"}}
    options = {
        k.CONF_MACHINES: {"manual_laser": LASER, "manual_fan": fan},
        k.CONF_EXTRACTOR_DELAY: 5,
        k.CONF_EXTRACTOR_FOLLOW: True,
    }
    entry = MockConfigEntry(domain=DOMAIN, title="Workshop", data={}, options=options)
    entry.add_to_hass(hass)
    assert await hass.config_entries.async_setup(entry.entry_id)
    await hass.async_block_till_done()
    assert len(on) == 1 and on[0].data["entity_id"] == "fan.atelier"
    hass.states.async_set("binary_sensor.laser_busy", "off")
    manager = entry.runtime_data
    manager.auto["extract_until"] = (dt_util.utcnow() - timedelta(seconds=1)).isoformat()
    await manager.async_refresh()
    await hass.async_block_till_done()
    assert len(off) == 1 and off[0].data["entity_id"] == "fan.atelier"
    assert await hass.config_entries.async_unload(entry.entry_id)


async def test_dryer_auto_off_on_humidity_and_timeout(hass: HomeAssistant, freezer) -> None:
    off: list[ServiceCall] = async_mock_service(hass, "switch", "turn_off")
    hass.states.async_set("switch.d1", "on")
    hass.states.async_set("sensor.d1_hum", "22")
    hass.states.async_set("switch.d2", "on")
    d1 = {
        "name": "Dryer 1",
        "kind": k.KIND_DRYER,
        "manual": True,
        "entities": {"switch": "switch.d1", "humidity": "sensor.d1_hum"},
    }
    d2 = {"name": "Dryer 2", "kind": k.KIND_DRYER, "manual": True, "entities": {"switch": "switch.d2"}}
    options = {
        k.CONF_MACHINES: {"manual_d1": d1, "manual_d2": d2},
        k.CONF_DRYER_AUTO_OFF: True,
        k.CONF_DRYER_HUMIDITY: 15,
        k.CONF_DRYER_MAX_HOURS: 6,
    }
    entry = MockConfigEntry(domain=DOMAIN, title="Workshop", data={}, options=options)
    entry.add_to_hass(hass)
    assert await hass.config_entries.async_setup(entry.entry_id)
    await hass.async_block_till_done()
    assert len(off) == 0
    hass.states.async_set("sensor.d1_hum", "14")
    await entry.runtime_data.async_refresh()
    await hass.async_block_till_done()
    assert [c.data["entity_id"] for c in off] == ["switch.d1"]
    hass.states.async_set("switch.d1", "off")
    # A plug that drops off the network for a moment does not start the safety time again.
    freezer.tick(timedelta(hours=3))
    hass.states.async_set("switch.d2", "unavailable")
    await entry.runtime_data.async_refresh()
    hass.states.async_set("switch.d2", "on")
    freezer.tick(timedelta(hours=3, minutes=1))
    await entry.runtime_data.async_refresh()
    await hass.async_block_till_done()
    assert {c.data["entity_id"] for c in off} == {"switch.d1", "switch.d2"}
    # Still on, the order was lost: it is given again.
    given = len(off)
    await entry.runtime_data.async_refresh()
    await hass.async_block_till_done()
    assert len(off) > given and off[-1].data["entity_id"] == "switch.d2"
    hass.states.async_set("switch.d2", "off")
    await entry.runtime_data.async_refresh()
    assert entry.runtime_data.auto["dryer_since"] == {}
    assert await hass.config_entries.async_unload(entry.entry_id)


async def test_safety_alerts_long_pause_and_hot_idle(hass: HomeAssistant, freezer) -> None:
    sent: list[ServiceCall] = async_mock_service(hass, "notify", "phone")
    events = []
    hass.bus.async_listen(k.EVENT_SAFETY_ALERT, lambda ev: events.append(ev.data))
    hass.states.async_set("sensor.p1s_status", "paused")
    hass.states.async_set("sensor.p1s_nozzle", "210", {"unit_of_measurement": "°C"})
    printer = {
        "name": "P1S",
        "kind": k.KIND_PRINTER,
        "manual": True,
        "entities": {"status": "sensor.p1s_status", "nozzle": "sensor.p1s_nozzle"},
    }
    options = {
        k.CONF_MACHINES: {"manual_p1s": printer},
        k.CONF_NOTIFY: "notify.phone",
        k.CONF_QUIET_START: "00:00",
        k.CONF_QUIET_END: "23:59",
        k.CONF_QUIET_ALLOW_ERRORS: True,
        k.CONF_PAUSE_ALERT_MIN: 10,
        k.CONF_HOT_IDLE_TEMP: 80,
    }
    entry = MockConfigEntry(domain=DOMAIN, title="Workshop", data={}, options=options)
    entry.add_to_hass(hass)
    assert await hass.config_entries.async_setup(entry.entry_id)
    await hass.async_block_till_done()
    manager = entry.runtime_data
    assert len(events) == 0
    freezer.tick(timedelta(minutes=11))
    await manager.async_refresh()
    await hass.async_block_till_done()
    assert any(a["kind"] == "safety" and a["reason"] == "long_pause" for a in manager.view["alerts"])
    assert len(events) == 1 and len(sent) == 1

    hass.states.async_set("sensor.p1s_status", "idle")
    await manager.async_refresh()
    assert not any(a["kind"] == "safety" for a in manager.view["alerts"])
    freezer.tick(timedelta(minutes=6))
    await manager.async_refresh()
    await hass.async_block_till_done()
    assert any(a["kind"] == "safety" and a["reason"] == "hot_idle" for a in manager.view["alerts"])
    assert len(events) == 2 and len(sent) == 2

    hass.states.async_set("sensor.p1s_nozzle", "40", {"unit_of_measurement": "°C"})
    await manager.async_refresh()
    assert not any(a["kind"] == "safety" for a in manager.view["alerts"])
    assert await hass.config_entries.async_unload(entry.entry_id)


async def test_auto_status_and_monthly_budget_alert(hass: HomeAssistant, freezer) -> None:
    freezer.move_to("2026-12-19T12:00:00+00:00")
    sent: list[ServiceCall] = async_mock_service(hass, "notify", "phone")
    events = []
    hass.bus.async_listen(k.EVENT_BUDGET_EXCEEDED, lambda ev: events.append(ev.data))
    hass.states.async_set("switch.p1s", "on")
    hass.states.async_set("sensor.p1s_status", "idle")
    hass.states.async_set("sensor.p1s_nozzle", "95", {"unit_of_measurement": "°C"})
    hass.states.async_set("switch.fan", "off")
    hass.states.async_set("switch.dryer", "on")
    hass.states.async_set("binary_sensor.laser_busy", "on")
    printer = {
        "name": "P1S",
        "kind": k.KIND_PRINTER,
        "manual": True,
        "entities": {"status": "sensor.p1s_status", "nozzle": "sensor.p1s_nozzle", "switch": "switch.p1s"},
    }
    dryer = {"name": "Dryer", "kind": k.KIND_DRYER, "manual": True, "entities": {"switch": "switch.dryer"}}
    options = {
        k.CONF_MACHINES: {"manual_p1s": printer, "manual_fan": FAN, "manual_laser": LASER, "manual_dryer": dryer},
        k.CONF_AUTO_OFF: True,
        k.CONF_AUTO_OFF_DELAY: 10,
        k.CONF_AUTO_OFF_TEMP: 50,
        k.CONF_EXTRACTOR_FOLLOW: True,
        k.CONF_EXTRACTOR_DELAY: 5,
        k.CONF_DRYER_AUTO_OFF: True,
        k.CONF_DRYER_HUMIDITY: 15,
        k.CONF_DRYER_MAX_HOURS: 6,
        k.CONF_MONTHLY_BUDGET: 10.0,
        k.CONF_NOTIFY: "notify.phone",
    }
    entry = MockConfigEntry(domain=DOMAIN, title="Workshop", data={}, options=options)
    entry.add_to_hass(hass)
    assert await hass.config_entries.async_setup(entry.entry_id)
    await hass.async_block_till_done()
    manager = entry.runtime_data
    manager.auto["ended"]["manual_p1s"] = dt_util.utcnow().isoformat()
    manager.data["jobs"].append(
        {"id": "j1", "machine": "manual_p1s", "end": dt_util.utcnow().isoformat(), "result": "finished", "cost": 12.5}
    )
    await manager.async_refresh()
    await hass.async_block_till_done()
    kinds = {item["kind"] for item in manager.view["auto_status"]}
    assert kinds == {"auto_off", "dryer", "extractor"}
    assert len(events) == 1 and events[0]["cost"] == 12.5 and len(sent) == 1
    await manager.async_refresh()
    await hass.async_block_till_done()
    assert len(events) == 1 and len(sent) == 1
    assert await hass.config_entries.async_unload(entry.entry_id)


async def test_quiet_hours_hold_back_the_reminders_and_a_restart_fires_no_event_again(
    hass: HomeAssistant, freezer
) -> None:
    await hass.config.async_set_time_zone("UTC")
    freezer.move_to("2026-12-20 23:00:00+00:00")
    sent: list[ServiceCall] = async_mock_service(hass, "notify", "phone")
    events = []
    hass.bus.async_listen(k.EVENT_UPKEEP_DUE, lambda ev: events.append(ev.data))
    options = {
        k.CONF_MACHINES: {"manual_laser": LASER},
        k.CONF_NOTIFY: "notify.phone",
        k.CONF_NOTIFY_UPKEEP: True,
        k.CONF_QUIET_START: "22:00",
        k.CONF_QUIET_END: "07:00",
    }
    entry = MockConfigEntry(domain=DOMAIN, title="Workshop", data={}, options=options)
    entry.add_to_hass(hass)
    assert await hass.config_entries.async_setup(entry.entry_id)
    await hass.async_block_till_done()
    manager = entry.runtime_data
    await manager.async_task("add", {"machine": "manual_laser", "name": "Lens", "every_days": 1})
    manager.data["tasks"][-1]["done_at"] = (dt_util.utcnow() - timedelta(days=3)).isoformat()
    low = [{"source": "spoolman", "entity_id": "sensor.spool", "name": "PLA", "remaining_g": 10}]
    await manager.async_refresh()
    await manager._notify_stock(low, manager.options, dt_util.utcnow())
    await hass.async_block_till_done()
    assert sent == [] and len(events) == 1

    assert await hass.config_entries.async_reload(entry.entry_id)
    await hass.async_block_till_done()
    assert sent == [] and len(events) == 1

    freezer.move_to("2026-12-21 07:01:00+00:00")
    manager = entry.runtime_data
    await manager._notify_stock(low, manager.options, dt_util.utcnow())
    await manager.async_refresh()
    await hass.async_block_till_done()
    assert len(sent) == 2 and len(events) == 1
    assert await hass.config_entries.async_unload(entry.entry_id)
