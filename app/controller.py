from __future__ import annotations

import logging
import threading
import time
from dataclasses import asdict, dataclass
from typing import Any, Callable

import cipclient

_LOGGER = logging.getLogger(__name__)


@dataclass
class BridgeState:
    connected: bool = False
    selected_input: str | None = None

    volume_raw: int | None = None
    volume_text: str | None = None

    left_lights: bool | None = None
    golf_lights: bool | None = None
    right_lights: bool | None = None
    arbor_lights: bool | None = None
    arbor_brightness: int | None = None
    fountain: bool | None = None
    stereo_on: bool | None = None


class CrestronBridge:
    INPUT_JOINS = {
        "livingroom": 21,
        "chromecast_local": 24,
        "input_3": 23,
    }

    LIGHT_JOINS = {
        "left": 81,
        "golf": 82,
        "right": 83,
        "arbor": 85,
    }

    FOUNTAIN_JOIN = 89
    STEREO_ON_JOIN = 105
    STEREO_OFF_JOIN = 106
    VOLUME_DOWN_JOIN = 27
    VOLUME_UP_JOIN = 28

    VOLUME_ANALOG_JOIN = 1
    VOLUME_SERIAL_JOIN = 1
    ARBOR_ANALOG_JOIN = 11

    def __init__(
        self,
        host: str = "192.168.1.25",
        port: int = 41794,
        ip_id: int = 0x04,
    ) -> None:
        self.host = host
        self.port = port
        self.ip_id = ip_id

        self._client: cipclient.CIPSocketClient | None = None
        self._state = BridgeState()
        self._lock = threading.RLock()
        self._listeners: list[Callable[[dict[str, Any]], None]] = []

    def start(self) -> None:
        if self._client is not None:
            return

        client = cipclient.CIPSocketClient(self.host, self.ip_id)

        for join in self.INPUT_JOINS.values():
            client.subscribe("d", join, self._handle_join)

        for join in self.LIGHT_JOINS.values():
            client.subscribe("d", join, self._handle_join)

        client.subscribe("d", self.FOUNTAIN_JOIN, self._handle_join)
        client.subscribe("d", self.STEREO_ON_JOIN, self._handle_join)
        client.subscribe("d", self.STEREO_OFF_JOIN, self._handle_join)
        client.subscribe("a", self.VOLUME_ANALOG_JOIN, self._handle_join)
        client.subscribe("a", self.ARBOR_ANALOG_JOIN, self._handle_join)
        client.subscribe("s", self.VOLUME_SERIAL_JOIN, self._handle_join)

        self._client = client

        _LOGGER.info(
            "Connecting to %s:%s as IP ID %02X",
            self.host,
            self.port,
            self.ip_id,
        )

        client.start()

        # Allow the processor's initial state update to arrive.
        time.sleep(2)

        with self._lock:
            self._state.connected = True
            self._refresh_state_from_client()

        self._notify()

    def stop(self) -> None:
        client = self._client
        self._client = None

        if client is not None:
            client.stop()

        with self._lock:
            self._state.connected = False

        self._notify()

    def state(self) -> dict[str, Any]:
        with self._lock:
            return asdict(self._state)

    def add_listener(
        self,
        callback: Callable[[dict[str, Any]], None],
    ) -> None:
        self._listeners.append(callback)

    def volume_up(self) -> None:
        self._pulse(self.VOLUME_UP_JOIN)

    def volume_down(self) -> None:
        self._pulse(self.VOLUME_DOWN_JOIN)

    def mute(self) -> None:
        """Lower the volume to the system minimum of -35 dB."""
        for _ in range(50):
            with self._lock:
                volume_text = self._state.volume_text

            current_db = self._parse_volume_db(volume_text)
            if current_db is not None and current_db <= -35:
                return

            self._pulse(self.VOLUME_DOWN_JOIN)
            time.sleep(0.12)

        _LOGGER.warning(
            "Mute stopped after 50 pulses; current feedback is %r",
            self.state().get("volume_text"),
        )

    @staticmethod
    def _parse_volume_db(value: str | None) -> int | None:
        if not value:
            return None

        try:
            return int(value.lower().replace("db", "").strip())
        except ValueError:
            return None

    def select_input(self, input_name: str) -> None:
        join = self.INPUT_JOINS.get(input_name)
        if join is None:
            raise ValueError(f"Unknown or unavailable input: {input_name}")

        self._pulse(join)

        # Update the web interface immediately while waiting for feedback.
        with self._lock:
            self._state.selected_input = input_name

        self._notify()
        self._request_update()

    def set_light(self, light_name: str, desired_state: bool) -> None:
        join = self.LIGHT_JOINS.get(light_name)
        if join is None:
            raise ValueError(f"Unknown light: {light_name}")

        state_field = {
            "left": "left_lights",
            "golf": "golf_lights",
            "right": "right_lights",
            "arbor": "arbor_lights",
        }[light_name]

        with self._lock:
            current_state = getattr(self._state, state_field)

        if current_state is None or current_state != desired_state:
            self._pulse(join)

            # Keep the local state usable even when processor feedback is late.
            with self._lock:
                setattr(self._state, state_field, desired_state)

            self._notify()
            self._request_update()

    def set_stereo(self, desired_state: bool) -> None:
        join = (
            self.STEREO_ON_JOIN
            if desired_state
            else self.STEREO_OFF_JOIN
        )

        self._pulse(join)

        with self._lock:
            self._state.stereo_on = desired_state

        self._notify()
        self._request_update()

    def set_fountain(self, desired_state: bool) -> None:
        with self._lock:
            current_state = self._state.fountain

        if current_state is None or current_state != desired_state:
            self._pulse(self.FOUNTAIN_JOIN)

            with self._lock:
                self._state.fountain = desired_state

            self._notify()
            self._request_update()

    def _pulse(self, join: int) -> None:
        client = self._require_client()
        _LOGGER.info("Pulsing digital join %s", join)
        client.pulse(join)

    def _request_update(self) -> None:
        client = self._client
        if client is None:
            return

        try:
            client.update_request()
        except Exception:
            _LOGGER.exception("CIP update request failed")

    def _require_client(self) -> cipclient.CIPSocketClient:
        if self._client is None:
            raise RuntimeError("Crestron Bridge is not connected")

        return self._client

    def _handle_join(
        self,
        signal_type: str,
        join: int,
        value: Any,
    ) -> None:
        _LOGGER.info(
            "Received join feedback: %s %s = %r",
            signal_type,
            join,
            value,
        )

        with self._lock:
            if signal_type == "d":
                self._handle_digital(join, value)
            elif signal_type == "a":
                self._handle_analog(join, value)
            elif signal_type == "s":
                self._handle_serial(join, value)

        self._notify()

    def _handle_digital(self, join: int, value: Any) -> None:
        active = bool(value)

        for input_name, input_join in self.INPUT_JOINS.items():
            if join == input_join and active:
                self._state.selected_input = input_name
                return

        mapping = {
            81: "left_lights",
            82: "golf_lights",
            83: "right_lights",
            85: "arbor_lights",
            89: "fountain",
        }

        field = mapping.get(join)
        if field is not None:
            setattr(self._state, field, active)
            return

        if join == self.STEREO_ON_JOIN and active:
            self._state.stereo_on = True
            return

        if join == self.STEREO_OFF_JOIN and active:
            self._state.stereo_on = False

    def _handle_analog(self, join: int, value: Any) -> None:
        if join == self.VOLUME_ANALOG_JOIN:
            self._state.volume_raw = int(value)
        elif join == self.ARBOR_ANALOG_JOIN:
            self._state.arbor_brightness = int(value)

    def _handle_serial(self, join: int, value: Any) -> None:
        if join == self.VOLUME_SERIAL_JOIN:
            self._state.volume_text = str(value)

    def _refresh_state_from_client(self) -> None:
        client = self._require_client()

        for input_name, join in self.INPUT_JOINS.items():
            if client.get("d", join):
                self._state.selected_input = input_name

        self._state.left_lights = self._optional_bool(client.get("d", 81))
        self._state.golf_lights = self._optional_bool(client.get("d", 82))
        self._state.right_lights = self._optional_bool(client.get("d", 83))
        self._state.arbor_lights = self._optional_bool(client.get("d", 85))
        self._state.fountain = self._optional_bool(client.get("d", 89))

        stereo_on = client.get("d", self.STEREO_ON_JOIN)
        stereo_off = client.get("d", self.STEREO_OFF_JOIN)

        if stereo_on:
            self._state.stereo_on = True
        elif stereo_off:
            self._state.stereo_on = False

        self._state.volume_raw = client.get("a", 1)
        self._state.volume_text = client.get("s", 1)
        self._state.arbor_brightness = client.get("a", 11)

    @staticmethod
    def _optional_bool(value: Any) -> bool | None:
        if value is None:
            return None
        return bool(value)

    def _notify(self) -> None:
        snapshot = self.state()

        for listener in list(self._listeners):
            try:
                listener(snapshot)
            except Exception:
                _LOGGER.exception("Bridge state listener failed")
