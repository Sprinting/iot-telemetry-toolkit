from __future__ import annotations

from typing import Any

from pydantic import BaseModel, ConfigDict, Field

from simulator.signals.base import SignalRegistry
from telemetry_core.config.loader import ConfigCatalog
from telemetry_core.config.models import ChannelSpec, FleetSpec


class SimulatedChannel(BaseModel):
    model_config = ConfigDict(arbitrary_types_allowed=True)

    spec: ChannelSpec
    generator: Any


class SimulatedDevice(BaseModel):
    model_config = ConfigDict(arbitrary_types_allowed=True)

    device_id: str
    profile_id: str
    channels: list[SimulatedChannel]
    metadata: dict[str, Any] = Field(default_factory=dict)


def materialize_fleet(
    fleet: FleetSpec,
    catalog: ConfigCatalog,
    signal_registry: SignalRegistry,
) -> list[SimulatedDevice]:
    devices: list[SimulatedDevice] = []
    for member in fleet.members:
        profile = catalog.get_profile(member.profile_id)
        for device_id in member.resolve_device_ids():
            channels = [
                SimulatedChannel(
                    spec=channel_spec,
                    generator=signal_registry.build(channel_spec.signal),
                )
                for channel_spec in profile.channels
            ]
            devices.append(
                SimulatedDevice(
                    device_id=device_id,
                    profile_id=profile.profile_id,
                    channels=channels,
                    metadata=dict(member.metadata),
                )
            )
    return devices
