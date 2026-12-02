"""Liest Messwerte vom JK-BMS PB2A16S20P per Bluetooth aus.

Das Programm holt einen Zelldaten-Frame, rechnet ihn in Messwerte um
und zeigt sie an. Es nutzt die Bausteine aus jk_bms_bluetooth.py,
beide Dateien muessen im selben Ordner liegen.
"""

import argparse
import asyncio
import sys
from dataclasses import dataclass
from pathlib import Path

from bleak import BleakClient, BleakScanner
from bleak.exc import BleakError

from jk_bms_bluetooth import (
    CHARACTERISTIC_UUID,
    COMMAND_CELL_INFO,
    COMMAND_DEVICE_INFO,
    MAX_ATTEMPTS,
    FrameCollector,
    build_command,
    is_frame_valid,
)

FRAME_TYPE_CELL_INFO = 0x02
CELL_COUNT = 16
# Je Frame-Aufbau (Firmware): Position der Gesamtspannung und Position
# der Bitmaske, die angibt, welche Zellen angeschlossen sind.
LAYOUTS = {118: 54, 150: 70}
MAX_VOLTAGE_DIFFERENCE_V = 1.0  # Erlaubte Abweichung beim Plausibilitaetstest


@dataclass
class BmsData:
    """Die aus einem Zelldaten-Frame berechneten Messwerte."""

    cell_voltages: dict[int, float]  # Zellnummer -> Spannung, nur aktive
    total_voltage: float
    current: float
    power: float
    soc: int
    temperatures: list[float]
    balancing_current: float
    remaining_ah: float
    nominal_ah: float
    cycles: int
    base_position: int


def get_uint(frame: bytes, position: int, size: int) -> int:
    """Liest eine vorzeichenlose Zahl (Little Endian) aus dem Frame."""
    return int.from_bytes(frame[position:position + size], "little")


def get_int(frame: bytes, position: int, size: int) -> int:
    """Liest eine vorzeichenbehaftete Zahl (Little Endian) aus dem Frame."""
    chunk = frame[position:position + size]
    return int.from_bytes(chunk, "little", signed=True)


def detect_base_position(frame: bytes) -> int:
    """Findet die Position der Gesamtspannung per Plausibilitaetstest.

    Die Summe der Einzelzellen muss zur Gesamtspannung passen. Die
    Position, bei der das stimmt, ist die richtige.
    """
    cell_sum = sum(
        get_uint(frame, 6 + 2 * index, 2) for index in range(CELL_COUNT)
    ) / 1000
    for base in LAYOUTS:
        total = get_uint(frame, base, 4) / 1000
        if abs(total - cell_sum) < MAX_VOLTAGE_DIFFERENCE_V:
            return base
    raise ValueError(
        "Frame-Aufbau nicht erkannt: Zellsumme passt zu keiner "
        "Gesamtspannung. Bitte die Dump-Datei an Claude schicken."
    )


def decode_cell_frame(frame: bytes) -> BmsData:
    """Rechnet einen Zelldaten-Frame in Messwerte um."""
    base = detect_base_position(frame)
    enabled_mask = get_uint(frame, LAYOUTS[base], 4)
    # Bit n der Maske ist 1, wenn Zelle n+1 angeschlossen ist.
    cell_voltages = {
        number: get_uint(frame, 6 + 2 * (number - 1), 2) / 1000
        for number in range(1, CELL_COUNT + 1)
        if enabled_mask >> (number - 1) & 1
    }
    if not cell_voltages:
        raise ValueError("Das BMS meldet keine aktiven Zellen.")
    total_voltage = get_uint(frame, base, 4) / 1000
    current = get_int(frame, base + 8, 4) / 1000
    return BmsData(
        cell_voltages=cell_voltages,
        total_voltage=total_voltage,
        current=current,
        power=total_voltage * current,
        soc=frame[base + 23],
        temperatures=[
            get_int(frame, base + 12, 2) / 10,
            get_int(frame, base + 14, 2) / 10,
        ],
        balancing_current=get_int(frame, base + 20, 2) / 1000,
        remaining_ah=get_uint(frame, base + 24, 4) / 1000,
        nominal_ah=get_uint(frame, base + 28, 4) / 1000,
        cycles=get_uint(frame, base + 32, 4),
        base_position=base,
    )


def format_temperature(value: float) -> str:
    """Formatiert eine Temperatur oder meldet einen fehlenden Fuehler."""
    if -40 <= value <= 120:
        return f"{value:.1f} °C"
    return "nicht angeschlossen"


def print_report(data: BmsData) -> None:
    """Gibt alle Messwerte uebersichtlich aus."""
    voltages = list(data.cell_voltages.values())
    print(f"\nZellspannungen ({len(voltages)} von {CELL_COUNT} aktiv):")
    for number, voltage in data.cell_voltages.items():
        print(f"  Zelle {number:2d}: {voltage:.3f} V")
    delta_mv = (max(voltages) - min(voltages)) * 1000
    print(f"\nZelldifferenz:    {delta_mv:.0f} mV")
    print(f"Summe der Zellen: {sum(voltages):.2f} V")
    print(f"Gesamtspannung:   {data.total_voltage:.2f} V")
    print(f"Strom:            {data.current:.2f} A")
    print(f"Leistung:         {data.power:.0f} W")
    print(f"Ladestand (SOC):  {data.soc} %")
    print(
        f"Kapazitaet:       {data.remaining_ah:.1f} von "
        f"{data.nominal_ah:.1f} Ah"
    )
    print(f"Ladezyklen:       {data.cycles}")
    print(f"Balancer-Strom:   {data.balancing_current:.2f} A")
    for number, value in enumerate(data.temperatures, start=1):
        print(f"Temperatur {number}:    {format_temperature(value)}")


async def fetch_cell_frame(address: str, timeout_s: float = 10.0) -> bytes:
    """Verbindet sich mit dem BMS und holt einen gueltigen Zelldaten-Frame."""
    collector = FrameCollector()
    print(f"Suche Geraet {address} (bis zu 15 s) ...")
    device = await BleakScanner.find_device_by_address(address, timeout=15.0)
    if device is None:
        raise BleakError("Geraet sendet kein Signal (nicht gefunden).")
    async with BleakClient(device, timeout=15.0) as client:
        print("Verbunden.")
        await client.start_notify(
            CHARACTERISTIC_UUID, collector.handle_notification
        )
        for command in (COMMAND_DEVICE_INFO, COMMAND_CELL_INFO):
            await client.write_gatt_char(
                CHARACTERISTIC_UUID, build_command(command), response=False
            )
            await asyncio.sleep(0.5)
        loop = asyncio.get_running_loop()
        deadline = loop.time() + timeout_s
        while loop.time() < deadline:
            frame = await asyncio.wait_for(
                collector.frames.get(), timeout=deadline - loop.time()
            )
            if frame[4] == FRAME_TYPE_CELL_INFO and is_frame_valid(frame):
                await client.stop_notify(CHARACTERISTIC_UUID)
                return frame
    raise BleakError("Keine gueltigen Zelldaten empfangen.")


def parse_arguments() -> argparse.Namespace:
    """Liest die Kommandozeilenargumente."""
    parser = argparse.ArgumentParser(
        description="Messwerte vom JK-BMS PB2A16S20P auslesen."
    )
    parser.add_argument("address", help="Geraeteadresse des BMS")
    parser.add_argument(
        "--dump",
        metavar="DATEI",
        help="Rohdaten des Frames als Hex-Text in diese Datei speichern",
    )
    return parser.parse_args()


async def main() -> int:
    """Startpunkt: Frame holen, optional sichern, auswerten, anzeigen."""
    args = parse_arguments()
    frame = None
    for attempt in range(1, MAX_ATTEMPTS + 1):
        print(f"Versuch {attempt} von {MAX_ATTEMPTS} ...")
        try:
            frame = await fetch_cell_frame(args.address)
            break
        except (BleakError, OSError, asyncio.TimeoutError) as error:
            print(f"Fehlgeschlagen: {error}")
    if frame is None:
        print("BMS an und in Reichweite? Nichts anderes verbunden?")
        return 1

    if args.dump:
        Path(args.dump).write_text(frame.hex(" ") + "\n", encoding="utf-8")
        print(f"Rohdaten gespeichert in {args.dump}")
    try:
        data = decode_cell_frame(frame)
    except ValueError as error:
        print(error)
        return 1
    print_report(data)
    return 0


if __name__ == "__main__":
    sys.exit(asyncio.run(main()))