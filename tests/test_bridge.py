"""The integration end to end: HA state in, OCPP messages out to the local backend."""

from __future__ import annotations

import asyncio
from datetime import timedelta
import json
from unittest.mock import patch

import pytest

from pytest_homeassistant_custom_component.common import MockConfigEntry

from homeassistant.config_entries import ConfigEntryState
from homeassistant.core import HomeAssistant
from homeassistant.data_entry_flow import FlowResultType
from homeassistant.helpers import device_registry as dr, entity_registry as er, issue_registry as ir
from homeassistant.util import dt as dt_util

from custom_components.ocpp_bridge.const import DOMAIN, ISSUE_OFFLINE
from custom_components.ocpp_bridge.diagnostics import async_get_config_entry_diagnostics

from .conftest import CHARGING, CONNECTED, ENERGY, POWER, STATION, entry_data, set_source
from .csms import REMOTE_TAG, Csms


async def setup_bridge(hass: HomeAssistant, csms: Csms) -> MockConfigEntry:
    entry = MockConfigEntry(domain=DOMAIN, data=entry_data(csms.url), unique_id="test", title="OCPP Bridge")
    entry.add_to_hass(hass)
    assert await hass.config_entries.async_setup(entry.entry_id)
    await hass.async_block_till_done()
    await csms.wait_for(lambda: entry.runtime_data.link.connected)
    return entry


ENERGY_ATTRS = {"unit_of_measurement": "kWh", "device_class": "energy"}


def tick(entry: MockConfigEntry, seconds: float) -> None:
    """Run the bridge's periodic tick as if `seconds` had passed.

    async_fire_time_changed would also fire every asyncio timer on the loop,
    including the OCPP library's reply timeouts, so it is not used here.
    """
    entry.runtime_data._on_tick(dt_util.utcnow() + timedelta(seconds=seconds))  # noqa: SLF001


def sampled(meter_values: dict) -> dict[str, str]:
    return {s["measurand"]: s["value"] for s in meter_values["meter_value"][0]["sampled_value"]}


async def test_full_session_reaches_backend(hass: HomeAssistant, enable_custom_integrations: None, csms: Csms) -> None:
    set_source(hass, connected=False)
    entry = await setup_bridge(hass, csms)
    bridge = entry.runtime_data

    set_source(hass, connected=True)
    await csms.wait_for(lambda: csms.of("StartTransaction"))
    start = csms.of("StartTransaction")[0]
    assert (start["connector_id"], start["id_tag"], start["meter_start"]) == (1, REMOTE_TAG, 1234567)

    set_source(hass, connected=True, charging=True, energy=1.25, power=3.2)
    set_source(hass, connected=True, charging=True, energy=None, power=None)  # a dropout
    set_source(hass, connected=True, charging=True, energy=2.5, power=3.2)
    tick(entry, 61)
    await csms.wait_for(lambda: csms.of("MeterValues"))
    meter = csms.of("MeterValues")[0]
    assert meter["transaction_id"] == 1
    assert sampled(meter) == {"Energy.Active.Import.Register": "1237067", "Power.Active.Import": "3200"}

    set_source(hass, connected=False)
    tick(entry, 30)
    await hass.async_block_till_done()
    assert not csms.of("StopTransaction")  # still inside the unplug debounce
    tick(entry, 125)
    await csms.wait_for(lambda: csms.of("StopTransaction"))
    stop = csms.of("StopTransaction")[0]
    assert (stop["transaction_id"], stop["meter_stop"], stop["reason"]) == (1, 1237067, "EVDisconnected")
    assert stop["id_tag"] == REMOTE_TAG
    assert bridge.register.value_wh == 1237067
    await csms.wait_for(lambda: bridge.last_session and bridge.last_session["transaction_id"] == 1)
    await hass.async_block_till_done()

    assert hass.states.get("sensor.ocpp_bridge_meter_register").state == "1237.067"
    assert hass.states.get("sensor.ocpp_bridge_last_session").state == "2.5"
    assert hass.states.get("sensor.ocpp_bridge_connector_status").state == "Available"
    assert hass.states.get("binary_sensor.ocpp_bridge_ocpp_connected").state == "on"
    statuses = [p["status"] for p in csms.of("StatusNotification")]
    assert statuses[0] == "Available" and "Charging" in statuses and statuses[-1] == "Available"

    set_source(hass, connected=True)
    await csms.wait_for(lambda: len(csms.of("StartTransaction")) == 2)
    assert csms.of("StartTransaction")[1]["meter_start"] == 1237067

    assert await hass.config_entries.async_unload(entry.entry_id)


def connector_story(csms: Csms) -> list[str]:
    """Statuses and StartTransaction in the order the backend received them."""
    return [
        p["status"] if action == "StatusNotification" else action
        for action, p in csms.messages
        if action in ("StatusNotification", "StartTransaction")
    ]


async def test_start_uses_backend_remote_start(hass: HomeAssistant, enable_custom_integrations: None, csms: Csms) -> None:
    # 2026-12-12: CircleLink answered our own start Invalid, then sent a remote start with its idTag.
    set_source(hass, connected=False)
    entry = await setup_bridge(hass, csms)
    set_source(hass, connected=True, charging=True, energy=0.0, power=3.0)  # both at once, as HA saw it
    await csms.wait_for(lambda: csms.of("StartTransaction"))
    assert csms.remote_start_results == ["Accepted"]
    assert csms.of("StartTransaction")[0]["id_tag"] == REMOTE_TAG
    await csms.wait_for(lambda: connector_story(csms)[-1] == "Charging")
    assert connector_story(csms) == ["Available", "Preparing", "StartTransaction", "Charging"]
    assert await hass.config_entries.async_unload(entry.entry_id)


async def test_start_falls_back_to_station_name(
    hass: HomeAssistant, enable_custom_integrations: None, csms: Csms
) -> None:
    csms.remote_start_tag = None  # the backend never starts the session itself
    set_source(hass, connected=False)
    entry = await setup_bridge(hass, csms)
    set_source(hass, connected=True)
    await csms.wait_for(lambda: "Preparing" in connector_story(csms))
    await asyncio.sleep(0.2)
    tick(entry, 10)
    await hass.async_block_till_done()
    assert not csms.of("StartTransaction")  # still waiting for a remote start
    tick(entry, 31)
    await csms.wait_for(lambda: csms.of("StartTransaction"))
    assert csms.of("StartTransaction")[0]["id_tag"] == STATION
    assert await hass.config_entries.async_unload(entry.entry_id)


async def test_waiting_start_survives_restart(
    hass: HomeAssistant, enable_custom_integrations: None, csms: Csms
) -> None:
    csms.remote_start_tag = None
    set_source(hass, connected=False)
    entry = await setup_bridge(hass, csms)
    set_source(hass, connected=True)
    await csms.wait_for(lambda: "Preparing" in connector_story(csms))
    assert await hass.config_entries.async_unload(entry.entry_id)
    assert await hass.config_entries.async_setup(entry.entry_id)
    await hass.async_block_till_done()
    await csms.wait_for(lambda: entry.runtime_data.link.connected)
    tick(entry, 31)
    await csms.wait_for(lambda: csms.of("StartTransaction"))
    await hass.async_block_till_done()
    assert [p["id_tag"] for p in csms.of("StartTransaction")] == [STATION]
    assert await hass.config_entries.async_unload(entry.entry_id)


SWITCH = "switch.ocpp_bridge_ocpp_connection"


async def set_switch(hass: HomeAssistant, on: bool) -> None:
    await hass.services.async_call("switch", "turn_on" if on else "turn_off", {"entity_id": SWITCH}, blocking=True)
    await hass.async_block_till_done()


async def test_switch_disconnects_and_reconnects(
    hass: HomeAssistant, enable_custom_integrations: None, csms: Csms
) -> None:
    set_source(hass, connected=False)
    entry = await setup_bridge(hass, csms)
    assert hass.states.get(SWITCH).state == "on"

    await set_switch(hass, False)
    assert hass.states.get(SWITCH).state == "off"
    assert not entry.runtime_data.link.connected
    await csms.wait_for(lambda: csms.cp is None)  # the backend saw the connection close
    tick(entry, 31 * 60)
    await hass.async_block_till_done()
    issue = ir.async_get(hass).async_get_issue(DOMAIN, f"{ISSUE_OFFLINE}_{entry.entry_id}")
    assert issue is None  # switched off on purpose: no "can't connect" repair

    await set_switch(hass, True)
    await csms.wait_for(lambda: entry.runtime_data.link.connected)
    assert csms.connections == 2
    assert await hass.config_entries.async_unload(entry.entry_id)


async def test_session_while_switched_off_is_not_reported(
    hass: HomeAssistant, enable_custom_integrations: None, csms: Csms
) -> None:
    set_source(hass, connected=False)
    entry = await setup_bridge(hass, csms)
    bridge = entry.runtime_data
    await set_switch(hass, False)

    set_source(hass, connected=True, charging=True, energy=0.0, power=3.0)
    set_source(hass, connected=True, charging=True, energy=1.5, power=3.0)
    tick(entry, 61)
    await hass.async_block_till_done()
    assert hass.states.get("sensor.ocpp_bridge_session_energy_reported").state == "0.0"
    set_source(hass, connected=False)
    tick(entry, 125)
    await hass.async_block_till_done()
    # The charger's own meter moved on, so the register follows it.
    assert bridge.register.value_wh == 1234567 + 1500

    await set_switch(hass, True)
    await csms.wait_for(lambda: bridge.link.connected)
    await asyncio.sleep(0.2)
    assert not any(csms.of(a) for a in ("StartTransaction", "MeterValues", "StopTransaction"))

    set_source(hass, connected=True)  # the next session is reported from there
    await csms.wait_for(lambda: csms.of("StartTransaction"))
    assert csms.of("StartTransaction")[0]["meter_start"] == 1236067
    assert await hass.config_entries.async_unload(entry.entry_id)


async def test_reported_session_is_closed_after_switching_back_on(
    hass: HomeAssistant, enable_custom_integrations: None, csms: Csms
) -> None:
    set_source(hass, connected=False)
    entry = await setup_bridge(hass, csms)
    bridge = entry.runtime_data
    set_source(hass, connected=True)
    await csms.wait_for(lambda: csms.of("StartTransaction"))
    await csms.wait_for(lambda: len(bridge.outbox) == 0)

    await set_switch(hass, False)
    set_source(hass, connected=True, charging=True, energy=2.0, power=3.0)
    tick(entry, 400)
    set_source(hass, connected=False)
    tick(entry, 125)
    await hass.async_block_till_done()
    assert not csms.of("StopTransaction")
    assert not csms.of("MeterValues")  # no samples pile up while off

    await set_switch(hass, True)
    await csms.wait_for(lambda: csms.of("StopTransaction"))
    stop = csms.of("StopTransaction")[0]
    assert (stop["transaction_id"], stop["meter_stop"]) == (1, 1236567)
    assert not csms.of("MeterValues")  # none were queued while off either
    assert await hass.config_entries.async_unload(entry.entry_id)


async def test_switching_off_drops_a_start_not_yet_sent(
    hass: HomeAssistant, enable_custom_integrations: None, csms: Csms
) -> None:
    csms.remote_start_tag = None
    set_source(hass, connected=False)
    entry = await setup_bridge(hass, csms)
    bridge = entry.runtime_data
    set_source(hass, connected=True)
    await csms.wait_for(lambda: "Preparing" in connector_story(csms))

    await set_switch(hass, False)
    await set_switch(hass, True)
    await csms.wait_for(lambda: bridge.link.connected)
    tick(entry, 31)
    set_source(hass, connected=True, charging=True, energy=0.5, power=3.0)
    set_source(hass, connected=False)
    tick(entry, 125)
    await hass.async_block_till_done()
    await asyncio.sleep(0.2)
    assert not csms.of("StartTransaction")
    assert not csms.of("StopTransaction")
    assert bridge.register.value_wh == 1234567 + 500
    assert await hass.config_entries.async_unload(entry.entry_id)


async def test_switch_off_survives_restart(hass: HomeAssistant, enable_custom_integrations: None, csms: Csms) -> None:
    set_source(hass, connected=False)
    entry = await setup_bridge(hass, csms)
    await set_switch(hass, False)
    assert await hass.config_entries.async_unload(entry.entry_id)

    assert await hass.config_entries.async_setup(entry.entry_id)
    await hass.async_block_till_done()
    await asyncio.sleep(0.2)
    assert hass.states.get(SWITCH).state == "off"
    assert csms.connections == 1
    assert await hass.config_entries.async_unload(entry.entry_id)


async def test_restart_mid_session_continues(hass: HomeAssistant, enable_custom_integrations: None, csms: Csms) -> None:
    set_source(hass, connected=False)
    entry = await setup_bridge(hass, csms)
    set_source(hass, connected=True, charging=True, energy=1.0, power=3.0)
    await csms.wait_for(lambda: csms.of("StartTransaction"))

    assert await hass.config_entries.async_unload(entry.entry_id)
    set_source(hass, connected=True, charging=True, energy=1.5, power=3.0)  # charging went on meanwhile
    assert await hass.config_entries.async_setup(entry.entry_id)
    await hass.async_block_till_done()
    assert entry.state is ConfigEntryState.LOADED
    bridge = entry.runtime_data
    await csms.wait_for(lambda: bridge.link.connected)
    assert bridge.tracker.active

    set_source(hass, connected=False)
    tick(entry, 125)
    await csms.wait_for(lambda: csms.of("StopTransaction"))
    assert len(csms.of("StartTransaction")) == 1
    assert csms.of("StopTransaction")[0]["meter_stop"] == 1234567 + 1500
    assert await hass.config_entries.async_unload(entry.entry_id)


async def test_diagnostics_redact_charger_id(hass: HomeAssistant, enable_custom_integrations: None, csms: Csms) -> None:
    set_source(hass, connected=False)
    entry = await setup_bridge(hass, csms)
    set_source(hass, connected=True)
    await csms.wait_for(lambda: csms.of("StartTransaction"))
    diagnostics = await async_get_config_entry_diagnostics(hass, entry)
    assert "CP-TEST" not in json.dumps(diagnostics)
    assert diagnostics["register_wh"] == 1234567
    assert await hass.config_entries.async_unload(entry.entry_id)


async def test_options_meter_rules(hass: HomeAssistant, enable_custom_integrations: None, csms: Csms) -> None:
    set_source(hass, connected=False)
    entry = await setup_bridge(hass, csms)
    bridge = entry.runtime_data

    async def set_meter(kwh: float) -> dict:
        result = await hass.config_entries.options.async_init(entry.entry_id)
        assert result["type"] is FlowResultType.MENU
        result = await hass.config_entries.options.async_configure(result["flow_id"], {"next_step_id": "meter"})
        return await hass.config_entries.options.async_configure(result["flow_id"], {"meter_kwh": kwh})

    result = await set_meter(500.0)
    assert result["errors"] == {"base": "meter_lower"}
    result = await set_meter(1239.3)
    assert result["type"] is FlowResultType.CREATE_ENTRY
    assert bridge.register.value_wh == 1239300

    set_source(hass, connected=True)
    await csms.wait_for(lambda: csms.of("StartTransaction"))
    result = await set_meter(1248.8)
    assert result["errors"] == {"base": "session_open"}
    assert csms.of("StartTransaction")[0]["meter_start"] == 1239300
    assert await hass.config_entries.async_unload(entry.entry_id)


async def test_options_discard_queue(hass: HomeAssistant, enable_custom_integrations: None, csms: Csms) -> None:
    set_source(hass, connected=False)
    entry = await setup_bridge(hass, csms)
    bridge = entry.runtime_data
    bridge.outbox.put("StopTransaction", {"meter_stop": 1, "timestamp": "2026-01-15T00:00:00Z"}, "orphan")
    result = await hass.config_entries.options.async_init(entry.entry_id)
    result = await hass.config_entries.options.async_configure(result["flow_id"], {"next_step_id": "discard_queue"})
    assert result["type"] is FlowResultType.FORM
    result = await hass.config_entries.options.async_configure(result["flow_id"], {})
    assert result["type"] is FlowResultType.CREATE_ENTRY
    assert len(bridge.outbox) == 0
    assert await hass.config_entries.async_unload(entry.entry_id)


async def test_glitch_after_dropout_not_double_counted(
    hass: HomeAssistant, enable_custom_integrations: None, csms: Csms
) -> None:
    # Stale energy values on other entities' events must not confirm a reset.
    set_source(hass, connected=False)
    entry = await setup_bridge(hass, csms)
    bridge = entry.runtime_data
    set_source(hass, connected=True, charging=True, energy=0.0, power=3.0)
    hass.states.async_set(ENERGY, "5.0", ENERGY_ATTRS)
    set_source(hass, connected=None, charging=None, energy=None, power=None)  # dropout
    hass.states.async_set(ENERGY, "4.0", ENERGY_ATTRS)  # a glitch value comes back first
    hass.states.async_set(CONNECTED, "on")
    hass.states.async_set(CHARGING, "on")
    hass.states.async_set(POWER, "3.0", {"unit_of_measurement": "kW"})
    hass.states.async_set(ENERGY, "5.01", ENERGY_ATTRS)
    assert bridge.tracker.resets == 0
    assert bridge.tracker.energy_kwh == pytest.approx(5.01)
    assert await hass.config_entries.async_unload(entry.entry_id)


async def test_session_start_and_end_are_saved_at_once(
    hass: HomeAssistant, enable_custom_integrations: None, csms: Csms, hass_storage: dict
) -> None:
    set_source(hass, connected=False)
    entry = await setup_bridge(hass, csms)
    key = f"{DOMAIN}.{entry.entry_id}"
    set_source(hass, connected=True, charging=True, energy=2.5, power=3.0)
    await hass.async_block_till_done()
    assert hass_storage[key]["data"]["tracker"]["active"] is True
    assert hass_storage[key]["data"]["session_ref"]
    set_source(hass, connected=False)
    tick(entry, 125)
    await hass.async_block_till_done()
    assert hass_storage[key]["data"]["register_wh"] == 1234567 + 2500
    assert hass_storage[key]["data"]["tracker"]["active"] is False
    assert await hass.config_entries.async_unload(entry.entry_id)


async def test_idle_ticks_do_not_postpone_saves(
    hass: HomeAssistant, enable_custom_integrations: None, csms: Csms
) -> None:
    set_source(hass, connected=False)
    entry = await setup_bridge(hass, csms)
    bridge = entry.runtime_data
    with patch.object(bridge._store, "async_delay_save") as delay_save:  # noqa: SLF001
        for seconds in (5, 10, 15):
            tick(entry, seconds)
    delay_save.assert_not_called()
    assert await hass.config_entries.async_unload(entry.entry_id)


async def test_options_work_while_not_loaded(
    hass: HomeAssistant, enable_custom_integrations: None, csms: Csms
) -> None:
    # The backup-recovery procedure disables the integration first.
    set_source(hass, connected=False)
    entry = await setup_bridge(hass, csms)
    entry.runtime_data.outbox.put("StopTransaction", {"meter_stop": 1, "timestamp": "2026-01-15T00:00:00Z"}, "old")
    assert await hass.config_entries.async_unload(entry.entry_id)
    assert entry.state is ConfigEntryState.NOT_LOADED

    result = await hass.config_entries.options.async_init(entry.entry_id)
    result = await hass.config_entries.options.async_configure(result["flow_id"], {"next_step_id": "meter"})
    result = await hass.config_entries.options.async_configure(result["flow_id"], {"meter_kwh": 500.0})
    assert result["errors"] == {"base": "meter_lower"}
    result = await hass.config_entries.options.async_configure(result["flow_id"], {"meter_kwh": 1239.3})
    assert result["type"] is FlowResultType.CREATE_ENTRY
    result = await hass.config_entries.options.async_init(entry.entry_id)
    result = await hass.config_entries.options.async_configure(result["flow_id"], {"next_step_id": "discard_queue"})
    result = await hass.config_entries.options.async_configure(result["flow_id"], {})
    assert result["type"] is FlowResultType.CREATE_ENTRY

    assert await hass.config_entries.async_setup(entry.entry_id)
    await hass.async_block_till_done()
    assert entry.runtime_data.register.value_wh == 1239300
    assert len(entry.runtime_data.outbox) == 0
    assert await hass.config_entries.async_unload(entry.entry_id)


async def test_charger_identity_from_a_source_with_a_device(
    hass: HomeAssistant, enable_custom_integrations: None, csms: Csms
) -> None:
    """The energy source may be a template sensor: it has no device to name the charger."""
    owner = MockConfigEntry(domain="other_charger")
    owner.add_to_hass(hass)
    device = dr.async_get(hass).async_get_or_create(
        config_entry_id=owner.entry_id,
        identifiers={("other_charger", "1")},
        manufacturer="Acme",
        model="Wallbox",
        sw_version="1.2.3",
    )
    er.async_get(hass).async_get_or_create(
        "binary_sensor",
        "other_charger",
        "connected",
        suggested_object_id=CONNECTED.split(".")[1],
        device_id=device.id,
    )
    set_source(hass, connected=False)
    entry = await setup_bridge(hass, csms)
    boot = csms.of("BootNotification")[0]
    assert (boot["charge_point_vendor"], boot["charge_point_model"]) == ("Acme", "Wallbox")
    assert boot["firmware_version"] == "1.2.3"
    assert await hass.config_entries.async_unload(entry.entry_id)
