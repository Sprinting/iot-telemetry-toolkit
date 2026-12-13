from __future__ import annotations

from telemetry_core.config.models import DeviceProfile, UnitRegistryConfig


class UnitConversionError(ValueError):
    pass


class CompiledUnitConverter:
    def __init__(self, config: UnitRegistryConfig | None = None) -> None:
        self._canonical_units: frozenset[str] = frozenset(config.canonical_units) if config is not None else frozenset()
        self._table: dict[tuple[str, str], tuple[float, float]] = {}
        if config is not None:
            for rule in config.conversions:
                self._table[(rule.from_unit, rule.to_unit)] = (rule.scale, rule.offset)

    def validate_profiles(self, profiles: dict[str, DeviceProfile]) -> None:
        if not self._canonical_units:
            return
        for profile in profiles.values():
            for channel in profile.channels:
                if channel.unit is not None and channel.unit not in self._canonical_units:
                    raise UnitConversionError(
                        f"unknown canonical unit '{channel.unit}' on profile '{profile.profile_id}' channel '{channel.name}'"
                    )

    def convert(
        self,
        value: float,
        from_unit: str | None,
        to_unit: str | None,
    ) -> tuple[float, str | None, bool]:
        if to_unit is None:
            if from_unit is not None:
                raise UnitConversionError(f"unexpected unit '{from_unit}' for unitless channel")
            return value, None, False
        if from_unit is None or from_unit == to_unit:
            return value, to_unit, False
        rule = self._table.get((from_unit, to_unit))
        if rule is None:
            raise UnitConversionError(f"cannot convert unit '{from_unit}' to '{to_unit}'")
        scale, offset = rule
        return (value * scale) + offset, to_unit, True
