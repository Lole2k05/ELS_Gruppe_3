"""Verbindungstest zum JK-BMS PB2A16S20P per Bluetooth Low Energy.

Das Programm sucht JK-BMS-Geraete, verbindet sich, fragt Geraeteinfo und
Zelldaten ab und prueft, ob gueltige Antworten ankommen. Das Auswerten
der Werte folgt in einem spaeteren Schritt.
"""

import argparse
import asyncio
import sys

from bleak import BleakClient, BleakScanner
from bleak.exc import BleakError

MAX_ATTEMPTS = 3  # Verbindungsversuche, bevor das Programm aufgibt
SERVICE_UUID = "0000ffe0-0000-1000-8000-00805f9b34fb"
# Dieselbe Characteristic dient zum Senden (Write) und Empfangen (Notify).
CHARACTERISTIC_UUID = "0000ffe1-0000-1000-8000-00805f9b34fb"
FRAME_HEADER = bytes.fromhex("55aaeb90")  # Beginn jeder Antwort
FRAME_LENGTH = 300  # Laenge einer vollstaendigen Antwort in Bytes
COMMAND_CELL_INFO = 0x96
COMMAND_DEVICE_INFO = 0x97
FRAME_TYPES = {
    0x01: "Einstellungen",
    0x02: "Zelldaten",
    0x03: "Geraeteinfo",
}


def build_command(command: int) -> bytes:
    """Baut einen 20 Byte langen Befehl an das BMS.

    Aufbau: Kopf AA 55 90 EB, Befehlsbyte, 14 Nullbytes und am Ende
    eine Pruefsumme (Summe der ersten 19 Bytes, auf 8 Bit gekuerzt).
    """
    frame = bytearray(20)
    frame[0:4] = bytes.fromhex("aa5590eb")
    frame[4] = command
    frame[19] = sum(frame[:19]) & 0xFF
    return bytes(frame)


def is_frame_valid(frame: bytes) -> bool:
    """Prueft die Pruefsumme einer 300-Byte-Antwort."""
    return (sum(frame[:-1]) & 0xFF) == frame[-1]


class FrameCollector:
    """Setzt die in 20-Byte-Stuecken eintreffenden Antworten zusammen."""

    def __init__(self) -> None:
        self._buffer = bytearray()
        self.frames: asyncio.Queue[bytes] = asyncio.Queue()

    def handle_notification(self, _sender: object, data: bytearray) -> None:
        """Wird von bleak bei jedem empfangenen Datenpaket aufgerufen."""
        if data.startswith(FRAME_HEADER):
            self._buffer.clear()  # Neue Antwort beginnt
        self._buffer.extend(data)
        if len(self._buffer) >= FRAME_LENGTH:
            self.frames.put_nowait(bytes(self._buffer[:FRAME_LENGTH]))
            self._buffer.clear()


async def scan_devices(timeout: float, show_all: bool) -> None:
    """Sucht BLE-Geraete und zeigt standardmaessig nur JK-Geraete."""
    print(f"Suche Bluetooth-Geraete ({timeout:.0f} s) ...")
    results = await BleakScanner.discover(timeout=timeout, return_adv=True)
    found = False
    for device, adv in results.values():
        name = device.name or adv.local_name or "unbekannt"
        is_jk = "JK" in name.upper() or SERVICE_UUID in adv.service_uuids
        if show_all or is_jk:
            print(f"{device.address}: {name} (Signal {adv.rssi} dBm)")
            found = True
    print(f"{len(results)} Bluetooth-Geraete insgesamt gesehen.")
    if not found:
        print("Kein JK-BMS gefunden. Mit --all alle Geraete anzeigen.")


async def read_frames(address: str, wait_s: float) -> int:
    """Verbindet sich, sendet die Abfragen und wertet Antworten aus."""
    collector = FrameCollector()
    valid_count = 0
    print(f"Suche Geraet {address} (bis zu 15 s) ...")
    device = await BleakScanner.find_device_by_address(address, timeout=15.0)
    if device is None:
        raise BleakError("Geraet sendet kein Signal (nicht gefunden).")
    async with BleakClient(device, timeout=15.0) as client:
        print(f"Verbunden mit {address}")
        await client.start_notify(
            CHARACTERISTIC_UUID, collector.handle_notification
        )
        for command in (COMMAND_DEVICE_INFO, COMMAND_CELL_INFO):
            await client.write_gatt_char(
                CHARACTERISTIC_UUID, build_command(command), response=False
            )
            await asyncio.sleep(0.5)
        loop = asyncio.get_running_loop()
        deadline = loop.time() + wait_s
        while loop.time() < deadline:
            try:
                frame = await asyncio.wait_for(
                    collector.frames.get(), timeout=deadline - loop.time()
                )
            except asyncio.TimeoutError:
                break
            kind = FRAME_TYPES.get(frame[4], f"Typ 0x{frame[4]:02X}")
            if is_frame_valid(frame):
                valid_count += 1
                print(f"Gueltige Antwort: {kind} ({len(frame)} Bytes)")
            else:
                print(f"Antwort {kind} mit falscher Pruefsumme.")
        await client.stop_notify(CHARACTERISTIC_UUID)
    return valid_count


def parse_arguments() -> argparse.Namespace:
    """Liest die Kommandozeilenargumente."""
    parser = argparse.ArgumentParser(
        description="Bluetooth-Verbindungstest zum JK-BMS PB2A16S20P."
    )
    parser.add_argument(
        "address",
        nargs="?",
        help="Geraeteadresse (Windows/Linux: MAC, macOS: UUID)",
    )
    parser.add_argument(
        "--all", action="store_true", help="Beim Scan alle Geraete zeigen"
    )
    parser.add_argument(
        "--wait", type=float, default=5.0, help="Wartezeit auf Antworten"
    )
    return parser.parse_args()


async def main() -> int:
    """Startpunkt: ohne Adresse scannen, mit Adresse verbinden."""
    args = parse_arguments()
    if not args.address:
        await scan_devices(timeout=8.0, show_all=args.all)
        return 0
    valid_count = 0
    for attempt in range(1, MAX_ATTEMPTS + 1):
        print(f"Versuch {attempt} von {MAX_ATTEMPTS} ...")
        try:
            valid_count = await read_frames(args.address, args.wait)
            break
        except (BleakError, OSError, asyncio.TimeoutError) as error:
            print(f"Verbindung fehlgeschlagen: {error}")
    else:
        print("BMS an und in Reichweite? Nichts anderes verbunden?")
        return 1
    if valid_count == 0:
        print("Keine gueltige Antwort. Protokoll weicht evtl. ab.")
        return 1
    print("Verbindungstest erfolgreich.")
    return 0


if __name__ == "__main__":
    sys.exit(asyncio.run(main()))