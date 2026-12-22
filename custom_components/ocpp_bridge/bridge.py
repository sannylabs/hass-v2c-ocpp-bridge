"""Glue between Home Assistant state and the OCPP link."""

from __future__ import annotations

from collections.abc import Callable
from datetime import datetime, timedelta
import logging
from typing import Any
import uuid

from homeassistant.config_entries import ConfigEntry
from homeassistant.const import STATE_ON, STATE_UNAVAILABLE, STATE_UNKNOWN, UnitOfEnergy, UnitOfPower
from homeassistant.core import CALLBACK_TYPE, Event, EventStateChangedData, HomeAssistant, State, callback
from homeassistant.helpers import device_registry as dr, entity_registry as er, issue_registry as ir
from homeassistant.helpers.aiohttp_client import async_get_clientsession
from homeassistant.helpers.event import async_track_state_change_event, async_track_time_interval
from homeassistant.helpers.storage import Store
from homeassistant.util import dt as dt_util

from .const import (
    CONF_CHARGER_ID,
    CONF_CHARGING,
    CONF_CONNECTED,
    CONF_ENERGY,
    CONF_ID_TAG,
    CONF_METER_START,
    CONF_POWER,
    CONF_SERIAL,
    CONF_URL,
    DOMAIN,
    ISSUE_ID_TAG_REJECTED,
    ISSUE_OFFLINE,
    ISSUE_SET_ASIDE,
    ISSUE_UNDER_REPORTED,
    METER_VALUES_KEEP,
    OFFLINE_REPAIR_AFTER,
    REMOTE_START_WAIT,
    STORAGE_VERSION,
    TICK_INTERVAL,
)

SAVE_REFRESH = timedelta(minutes=5)
from .meter import MeterRegister, kwh_to_wh
from .ocpp_link import OcppLink
from .outbox import METER, START, STOP, Outbox, QueuedMessage
from .session import (
    CHARGING,
    PREPARING,
    SUSPENDED_EV,
    Event as SessionEvent,
    Reading,
    SessionEnded,
    SessionStarted,
    SessionTracker,
)

_LOGGER = logging.getLogger(__name__)


def _iso(ts: datetime) -> str:
    return dt_util.as_utc(ts).isoformat(timespec="seconds").replace("+00:00", "Z")


def _as_bool(state: State | None) -> bool | None:
    if state is None or state.state in (STATE_UNAVAILABLE, STATE_UNKNOWN):
        return None
    return state.state == STATE_ON


def _as_float(state: State | None, *, milli_unit: str) -> float | None:
    """The value in k-units (kWh, kW); converts from Wh or W."""
    if state is None or state.state in (STATE_UNAVAILABLE, STATE_UNKNOWN):
        return None
    try:
        value = float(state.state)
    except ValueError:
        return None
    if state.attributes.get("unit_of_measurement") == milli_unit:
        value /= 1000
    return value


class OcppBridge:
    """One virtual charge point, fed by the V2C entities of one charger."""

    def __init__(self, hass: HomeAssistant, entry: ConfigEntry) -> None:
        self.hass = hass
        self.entry = entry
        self._store = _store_for(hass, entry)
        self._entities = {
            "connected": entry.data[CONF_CONNECTED],
            "charging": entry.data[CONF_CHARGING],
            "energy": entry.data[CONF_ENERGY],
            "power": entry.data[CONF_POWER],
        }
        self._id_tag = entry.data[CONF_ID_TAG]
        self._listeners: list[CALLBACK_TYPE] = []
        self._unsubs: list[CALLBACK_TYPE] = []
        self.tracker = SessionTracker()
        self.register = MeterRegister(kwh_to_wh(entry.data[CONF_METER_START]))
        self.outbox = Outbox()
        self.link: OcppLink
        self.last_session: dict[str, Any] | None = None
        self._session_ref: str | None = None
        self._session_meter_start: int | None = None
        self._session_started_at: str | None = None
        self._tx_ids: dict[str, int] = {}
        # Off: no connection to the backend, and sessions that start meanwhile
        # are not reported (the charger's own OCPP may report them instead).
        self._enabled = True
        self._session_unreported = False
        # A session's StartTransaction waits for CircleLink's remote start.
        self._pending_start: dict[str, Any] | None = None
        self._pending_until: datetime | None = None
        self._session_id_tag: str | None = None
        self._last_status: str | None = None
        self._last_meter_at: datetime | None = None
        self._power_kw: float | None = None
        self._saved_tracker: dict[str, Any] | None = None
        self._saved_at: datetime | None = None

    # Lifecycle

    async def async_start(self) -> None:
        data = await self._store.async_load() or {}
        self.tracker = SessionTracker.restore(data.get("tracker"))
        if "register_wh" in data:
            self.register = MeterRegister(data["register_wh"])
        self.outbox = Outbox(data.get("outbox"))
        self.last_session = data.get("last_session")
        self._session_ref = data.get("session_ref")
        self._session_meter_start = data.get("session_meter_start")
        self._session_started_at = data.get("session_started_at")
        self._tx_ids = dict(data.get("tx_ids", {}))
        self._pending_start = data.get("pending_start")
        until = data.get("pending_until")
        self._pending_until = dt_util.parse_datetime(until) if until else None
        self._session_id_tag = data.get("session_id_tag")
        self._enabled = data.get("enabled", True)
        self._session_unreported = data.get("session_unreported", False)

        self.link = OcppLink(
            async_get_clientsession(self.hass),
            self.entry.data[CONF_URL],
            self.entry.data[CONF_CHARGER_ID],
            self._boot_payload(),
            self.outbox,
            get_status=self._ocpp_status,
            get_meter_sample=self._meter_sample,
            on_change=self._on_link_change,
            on_ack=self._on_ack,
            on_set_aside=self._on_set_aside,
            can_remote_start=lambda: self._pending_start is not None,
            on_remote_start=self._on_remote_start,
            config=data.get("link_config"),
        )
        if self._enabled:
            self.link.start()
        self._unsubs.append(
            async_track_state_change_event(self.hass, list(self._entities.values()), self._on_state_event)
        )
        self._unsubs.append(async_track_time_interval(self.hass, self._on_tick, TICK_INTERVAL))
        self._process(self.tracker.update(self._reading(dt_util.utcnow())))

    async def async_stop(self) -> None:
        for unsub in self._unsubs:
            unsub()
        self._unsubs.clear()
        await self.link.stop()
        await self._store.async_save(self._data())

    # State for entities

    @callback
    def async_add_listener(self, update: CALLBACK_TYPE) -> CALLBACK_TYPE:
        self._listeners.append(update)

        def remove() -> None:
            self._listeners.remove(update)

        return remove

    @property
    def register_kwh(self) -> float:
        """The register as CircleLink sees it right now, open session included."""
        return self.register.reading(self.tracker.energy_kwh) / 1000

    @property
    def enabled(self) -> bool:
        return self._enabled

    @property
    def session_unreported(self) -> bool:
        """A session is open that started while the switch was off."""
        return self._session_unreported

    async def async_set_enabled(self, enabled: bool) -> None:
        """The OCPP connection switch."""
        if enabled == self._enabled:
            return
        self._enabled = enabled
        if enabled:
            self.link.start()
        else:
            if self._pending_start is not None:
                # Nothing of this session has been sent: leave it unreported.
                self._pending_start = None
                self._pending_until = None
                self._session_ref = None
                self._session_meter_start = None
                self._session_started_at = None
                self._session_unreported = True
            await self.link.stop()
            ir.async_delete_issue(self.hass, DOMAIN, self._issue_id(ISSUE_OFFLINE))
            _LOGGER.info("OCPP connection switched off; sessions that start now are not reported")
        self._changed(urgent=True)

    # Actions from the options flow

    def async_set_register(self, kwh: float) -> None:
        self.register.set(kwh_to_wh(kwh), session_active=self.tracker.active)
        self._changed()

    def async_discard_queue(self) -> None:
        self.outbox.discard_all()
        self._tx_ids.clear()
        ir.async_delete_issue(self.hass, DOMAIN, self._issue_id(ISSUE_SET_ASIDE))
        self._changed()

    # Readings

    def _reading(self, ts: datetime, *, energy: bool = True) -> Reading:
        """A snapshot of the source entities. Energy only when it is a new
        observation: other entities' events repeat a stale value, which must
        not count as a confirming reading for a reset."""
        get = self.hass.states.get
        power = _as_float(get(self._entities["power"]), milli_unit=UnitOfPower.WATT)
        if power is not None:
            self._power_kw = power
        return Reading(
            ts=ts,
            connected=_as_bool(get(self._entities["connected"])),
            charging=_as_bool(get(self._entities["charging"])),
            energy_kwh=_as_float(get(self._entities["energy"]), milli_unit=UnitOfEnergy.WATT_HOUR) if energy else None,
            power_kw=power,
        )

    @callback
    def _on_state_event(self, event: Event[EventStateChangedData]) -> None:
        is_energy = event.data["entity_id"] == self._entities["energy"]
        self._process(self.tracker.update(self._reading(event.time_fired, energy=is_energy)))

    @callback
    def _on_tick(self, now: datetime) -> None:
        self._process(self.tracker.tick(now))
        if self._pending_start is not None and (self._pending_until is None or now >= self._pending_until):
            # No remote start came: start with the configured idTag.
            self._release_start(self._id_tag)
            self._changed(urgent=True)
        interval = self.link.config["MeterValueSampleInterval"]
        if (
            self._enabled
            and self.tracker.active
            and self._session_ref
            and self._pending_start is None
            and (self._last_meter_at is None or (now - self._last_meter_at).total_seconds() >= interval)
        ):
            sample = self._meter_sample(now)
            if sample is not None:
                self.outbox.thin_meter_values(METER_VALUES_KEEP)
                self.outbox.put(METER, sample[1], sample[0])
                self._last_meter_at = now
                self._changed()
        self._check_offline(now)

    # Session events

    @callback
    def _process(self, events: list[SessionEvent]) -> None:
        if not events:
            self._save_if_tracker_changed()
            return
        for event in events:
            if isinstance(event, SessionStarted):
                self._start_session(event)
            elif isinstance(event, SessionEnded):
                self._end_session(event)
        self._send_status_if_changed()
        self._changed(urgent=any(isinstance(e, (SessionStarted, SessionEnded)) for e in events))

    def _ocpp_status(self) -> str | None:
        """The connector status as a charger would report it: Preparing until
        the transaction has started, even if the car already charges."""
        status = self.tracker.status
        if self._pending_start is not None and status in (CHARGING, SUSPENDED_EV):
            return PREPARING
        return status

    @callback
    def _send_status_if_changed(self) -> None:
        status = self._ocpp_status()
        if status is None or status == self._last_status:
            return
        self._last_status = status
        self.entry.async_create_background_task(self.hass, self.link.send_status(status), "ocpp_bridge status")

    def _start_session(self, event: SessionStarted) -> None:
        self._session_unreported = not self._enabled
        if self._session_unreported:
            _LOGGER.info("A session started while the OCPP connection is off; it will not be reported")
            return
        self._session_ref = uuid.uuid4().hex
        self._session_meter_start = self.register.start_value()
        self._session_started_at = _iso(event.ts)
        self._last_meter_at = event.ts
        self._session_id_tag = None
        # Not sent yet: CircleLink answers our Preparing status with a remote
        # start, and only accepts a start that carries its own idTag.
        self._pending_start = {
            "connector_id": 1,
            "meter_start": self._session_meter_start,
            "timestamp": _iso(event.ts),
        }
        self._pending_until = dt_util.utcnow() + REMOTE_START_WAIT

    def _release_start(self, id_tag: str) -> None:
        """Queue the waiting StartTransaction with this idTag."""
        if self._pending_start is None or self._session_ref is None:
            return
        self._session_id_tag = id_tag
        self.outbox.put(START, {**self._pending_start, "id_tag": id_tag}, self._session_ref)
        self._pending_start = None
        self._pending_until = None

    @callback
    def _on_remote_start(self, id_tag: str) -> None:
        if self._pending_start is None:
            return
        self._release_start(id_tag)
        self._changed(urgent=True)

    def _end_session(self, event: SessionEnded) -> None:
        if self._session_unreported:
            # The charger's meter still moved on: keep the register in step with it.
            self._session_unreported = False
            meter_stop = self.register.commit(event.energy_kwh)
            _LOGGER.info("Unreported session ended: %.3f kWh, register now %d Wh", event.energy_kwh, meter_stop)
            return
        if self._session_ref is None:
            _LOGGER.warning("A session ended that was never reported as started; %.3f kWh not sent", event.energy_kwh)
            return
        if self._pending_start is not None:
            self._release_start(self._id_tag)  # the start must go before the stop
        meter_start = self._session_meter_start or self.register.start_value()
        # Advance the register now, not on the reply: the next session's
        # meterStart must not be lower than this meterStop, even if offline.
        meter_stop = self.register.commit(event.energy_kwh)
        stopped_at = event.unplugged_at or event.ts
        self.outbox.put(
            STOP,
            {
                "meter_stop": meter_stop,
                "timestamp": _iso(stopped_at),
                "reason": "EVDisconnected",
                "id_tag": self._session_id_tag or self._id_tag,
            },
            self._session_ref,
        )
        self.last_session = {
            "energy_kwh": event.energy_kwh,
            "start": self._session_started_at,
            "end": _iso(stopped_at),
            "meter_start": meter_start,
            "meter_stop": meter_stop,
            "session_ref": self._session_ref,
            "transaction_id": self._tx_ids.get(self._session_ref),
        }
        if event.resumed_gap:
            ir.async_create_issue(
                self.hass,
                DOMAIN,
                self._issue_id(ISSUE_UNDER_REPORTED),
                is_fixable=False,
                severity=ir.IssueSeverity.WARNING,
                translation_key=ISSUE_UNDER_REPORTED,
                translation_placeholders={"energy": f"{event.energy_kwh:.2f}", "end": self.last_session["end"]},
            )
        self._session_ref = None
        self._session_meter_start = None
        self._session_started_at = None
        self._session_id_tag = None
        self._last_meter_at = None

    # Link callbacks

    @callback
    def _on_link_change(self) -> None:
        if self.link.connected:
            ir.async_delete_issue(self.hass, DOMAIN, self._issue_id(ISSUE_OFFLINE))
        self._changed()

    @callback
    def _on_ack(self, message: QueuedMessage, result: Any) -> None:
        if message.action == START:
            transaction_id = getattr(result, "transaction_id", None)
            if transaction_id is not None:
                self._tx_ids[message.session_ref] = transaction_id
            status = (getattr(result, "id_tag_info", None) or {}).get("status", "Accepted")
            if status != "Accepted":
                ir.async_create_issue(
                    self.hass,
                    DOMAIN,
                    self._issue_id(ISSUE_ID_TAG_REJECTED),
                    is_fixable=False,
                    severity=ir.IssueSeverity.WARNING,
                    translation_key=ISSUE_ID_TAG_REJECTED,
                    translation_placeholders={"status": status},
                )
            self._send_status_if_changed()  # Charging goes after the start, as on a charger
        elif message.action == STOP:
            transaction_id = self._tx_ids.pop(message.session_ref, None)
            if self.last_session and self.last_session.get("session_ref") == message.session_ref:
                self.last_session["transaction_id"] = transaction_id
        self._changed()

    @callback
    def _on_set_aside(self, message: QueuedMessage) -> None:
        _LOGGER.warning("%s could not be delivered after several attempts and was set aside", message.action)
        ir.async_create_issue(
            self.hass,
            DOMAIN,
            self._issue_id(ISSUE_SET_ASIDE),
            is_fixable=False,
            severity=ir.IssueSeverity.WARNING,
            translation_key=ISSUE_SET_ASIDE,
            translation_placeholders={"count": str(len(self.outbox.set_aside))},
        )
        self._changed()

    def _check_offline(self, now: datetime) -> None:
        if not self._enabled:
            return
        since = self.link.offline_since
        if since is not None and now - since >= OFFLINE_REPAIR_AFTER:
            ir.async_create_issue(
                self.hass,
                DOMAIN,
                self._issue_id(ISSUE_OFFLINE),
                is_fixable=False,
                severity=ir.IssueSeverity.WARNING,
                translation_key=ISSUE_OFFLINE,
                translation_placeholders={"error": self.link.last_error or "unknown"},
            )

    # Helpers

    def _meter_sample(self, now: datetime | None = None) -> tuple[str, dict[str, Any]] | None:
        if not self.tracker.active or self._session_ref is None:
            return None
        sampled = [
            {
                "value": str(self.register.reading(self.tracker.energy_kwh)),
                "context": "Sample.Periodic",
                "measurand": "Energy.Active.Import.Register",
                "unit": "Wh",
            }
        ]
        if self._power_kw is not None:
            sampled.append(
                {
                    "value": str(round(self._power_kw * 1000)),
                    "context": "Sample.Periodic",
                    "measurand": "Power.Active.Import",
                    "unit": "W",
                }
            )
        payload = {
            "connector_id": 1,
            "meter_value": [{"timestamp": _iso(now or dt_util.utcnow()), "sampled_value": sampled}],
        }
        return self._session_ref, payload

    def _boot_payload(self) -> dict[str, Any]:
        boot: dict[str, Any] = {"charge_point_vendor": "V2C", "charge_point_model": "Trydan"}
        # A source may be a template or helper entity with no device, so take
        # the first one that has a device.
        entities, devices = er.async_get(self.hass), dr.async_get(self.hass)
        for key in ("energy", "connected", "charging", "power"):
            entity = entities.async_get(self._entities[key])
            if entity and entity.device_id and (device := devices.async_get(entity.device_id)):
                boot["charge_point_vendor"] = device.manufacturer or "V2C"
                boot["charge_point_model"] = device.model or "Trydan"
                if device.sw_version:
                    boot["firmware_version"] = device.sw_version
                break
        if serial := self.entry.data.get(CONF_SERIAL):
            boot["charge_point_serial_number"] = serial
        return boot

    def _issue_id(self, kind: str) -> str:
        return f"{kind}_{self.entry.entry_id}"

    def _data(self) -> dict[str, Any]:
        return {
            "tracker": self.tracker.to_dict(),
            "register_wh": self.register.value_wh,
            "outbox": self.outbox.to_dict(),
            "last_session": self.last_session,
            "session_ref": self._session_ref,
            "session_meter_start": self._session_meter_start,
            "session_started_at": self._session_started_at,
            "tx_ids": self._tx_ids,
            "pending_start": self._pending_start,
            "pending_until": _iso(self._pending_until) if self._pending_until else None,
            "session_id_tag": self._session_id_tag,
            "enabled": self._enabled,
            "session_unreported": self._session_unreported,
            "link_config": self.link.config,
        }

    @callback
    def _changed(self, *, urgent: bool = False) -> None:
        """Persist and wake the sender. Session start and end are written to
        disk before their messages can go out; everything else shortly after."""
        self._saved_tracker = self._tracker_fingerprint()
        self._saved_at = dt_util.utcnow()
        if urgent:
            self.entry.async_create_background_task(self.hass, self._async_save_then_send(), "ocpp_bridge save")
        else:
            self._store.async_delay_save(self._data, 1)
            self.link.kick()
        self._notify()

    async def _async_save_then_send(self) -> None:
        await self._store.async_save(self._data())
        self.link.kick()

    @callback
    def _save_if_tracker_changed(self) -> None:
        """Readings that change the session state are saved; plain repeats are
        not, apart from a refresh every few minutes. Calling async_delay_save on
        every tick would keep pushing a pending write back."""
        stale = self._saved_at is None or dt_util.utcnow() - self._saved_at >= SAVE_REFRESH
        if stale or self._tracker_fingerprint() != self._saved_tracker:
            self._changed()
        else:
            self._notify()

    def _tracker_fingerprint(self) -> dict[str, Any]:
        state = self.tracker.to_dict()
        state.pop("last_reading_at")
        return state

    @callback
    def _notify(self) -> None:
        for update in list(self._listeners):
            update()


def _store_for(hass: HomeAssistant, entry: ConfigEntry) -> Store[dict[str, Any]]:
    return Store(hass, STORAGE_VERSION, f"{DOMAIN}.{entry.entry_id}")


async def async_load_stored(hass: HomeAssistant, entry: ConfigEntry) -> dict[str, Any]:
    """The bridge's saved state, for the options flow while the entry is not loaded."""
    return await _store_for(hass, entry).async_load() or {}


async def async_save_stored(hass: HomeAssistant, entry: ConfigEntry, data: dict[str, Any]) -> None:
    await _store_for(hass, entry).async_save(data)
