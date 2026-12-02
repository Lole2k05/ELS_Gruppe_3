"""Grafische Oberflaeche (PyQt6) fuer das JK-BMS PB2A16S20P.

Haelt die Bluetooth-Verbindung dauerhaft offen und zeigt die Messwerte
live an. Die Dateien jk_bms_bluetooth.py und jk_bms_daten.py muessen im
selben Ordner liegen.
"""

import asyncio
import sys
import threading
import time
from datetime import datetime

from bleak import BleakClient, BleakScanner
from bleak.exc import BleakError
from PyQt6.QtCore import QSettings, Qt, QThread, pyqtSignal
from PyQt6.QtGui import QCloseEvent, QFont
from PyQt6.QtWidgets import (
    QApplication,
    QFrame,
    QGridLayout,
    QHBoxLayout,
    QLabel,
    QLineEdit,
    QMainWindow,
    QProgressBar,
    QPushButton,
    QVBoxLayout,
    QWidget,
)

from jk_bms_bluetooth import (
    CHARACTERISTIC_UUID,
    COMMAND_CELL_INFO,
    COMMAND_DEVICE_INFO,
    FrameCollector,
    build_command,
    is_frame_valid,
)
from jk_bms_daten import (
    CELL_COUNT,
    FRAME_TYPE_CELL_INFO,
    BmsData,
    decode_cell_frame,
    format_temperature,
)

DEFAULT_ADDRESS = "A4:C1:38:0A:3E:95"
UPDATE_INTERVAL_S = 0.5  # So oft wird die Anzeige hoechstens aktualisiert
RESEND_AFTER_S = 3.0  # Nach dieser Stille wird die Abfrage erneuert
SILENCE_LIMIT_S = 10.0  # Nach dieser Stille gilt die Verbindung als tot
RETRY_DELAY_S = 3.0  # Pause vor einem neuen Verbindungsversuch
PLACEHOLDER = "--"

# Zellspannungsbereich fuer die Balken (Eisen-Lithium, LiFePO4).
CELL_MIN_V = 2.8
CELL_MAX_V = 3.65
CELL_HIGHLIGHT_V = 0.005  # Ab dieser Spreizung werden Min/Max markiert

STATE_IDLE = "idle"
STATE_CONNECTING = "connecting"
STATE_CONNECTED = "connected"
STATE_ERROR = "error"

COLOR_GOOD = "#3fb950"
COLOR_WARN = "#d29922"
COLOR_BAD = "#f85149"
COLOR_ACCENT = "#58a6ff"
COLOR_MUTED = "#8b949e"

STATE_COLORS = {
    STATE_IDLE: COLOR_MUTED,
    STATE_CONNECTING: COLOR_WARN,
    STATE_CONNECTED: COLOR_GOOD,
    STATE_ERROR: COLOR_BAD,
}
CELL_ROLE_COLORS = {
    "max": COLOR_GOOD,
    "min": COLOR_WARN,
    "normal": COLOR_ACCENT,
}

STYLE_SHEET = """
QMainWindow, QWidget#root { background: #0d1117; }
QLabel { color: #e6edf3; font-size: 13px; }
QLabel#heading { font-size: 22px; font-weight: 600; }
QLabel#muted { color: #8b949e; font-size: 12px; }
QLabel#cardTitle { color: #8b949e; font-size: 12px; }
QLabel#cardValue { font-size: 24px; font-weight: 600; }
QFrame#card {
    background: #161b22;
    border: 1px solid #30363d;
    border-radius: 10px;
}
QLineEdit {
    background: #0d1117;
    color: #e6edf3;
    border: 1px solid #30363d;
    border-radius: 6px;
    padding: 6px 8px;
}
QLineEdit:disabled { color: #8b949e; }
QPushButton {
    background: #238636;
    color: white;
    border: none;
    border-radius: 6px;
    padding: 7px 18px;
    font-weight: 600;
}
QPushButton:hover { background: #2ea043; }
QPushButton:disabled { background: #30363d; color: #8b949e; }
QPushButton#disconnect { background: #da3633; }
QPushButton#disconnect:hover { background: #f85149; }
QProgressBar { background: #21262d; border: none; border-radius: 4px; }
QProgressBar::chunk { background: #58a6ff; border-radius: 4px; }
"""


async def send_command(client: BleakClient, command: int) -> None:
    """Schickt einen Befehl an das BMS."""
    await client.write_gatt_char(
        CHARACTERISTIC_UUID, build_command(command), response=False
    )


class BmsWorker(QThread):
    """Haelt die Bluetooth-Verbindung offen und liefert laufend Messwerte.

    Laeuft in einem eigenen Thread mit eigener asyncio-Schleife, damit
    das Fenster nie blockiert. Bei Verbindungsverlust wird automatisch
    neu verbunden.
    """

    data_received = pyqtSignal(object)  # Enthaelt ein BmsData-Objekt
    status_changed = pyqtSignal(str, str)  # Zustand, Anzeigetext

    def __init__(self, address: str) -> None:
        super().__init__()
        self._address = address
        self._stop_requested = threading.Event()

    def stop(self) -> None:
        """Bittet den Thread, die Verbindung zu beenden."""
        self._stop_requested.set()

    def run(self) -> None:
        """Startet die asyncio-Schleife im Hintergrund-Thread."""
        asyncio.run(self._run_forever())

    async def _run_forever(self) -> None:
        """Verbindet und verbindet bei Abbruch immer wieder neu."""
        while not self._stop_requested.is_set():
            self.status_changed.emit(STATE_CONNECTING, "Verbinde ...")
            try:
                await self._connect_and_stream()
            except (
                BleakError,
                OSError,
                asyncio.TimeoutError,
                ValueError,
            ) as error:
                if not self._stop_requested.is_set():
                    self.status_changed.emit(
                        STATE_ERROR,
                        f"Verbindung verloren ({error}). Neuer Versuch ...",
                    )
            await self._wait_before_retry()
        self.status_changed.emit(STATE_IDLE, "Getrennt")

    async def _wait_before_retry(self) -> None:
        """Wartet kurz, bricht aber sofort ab, wenn gestoppt wird."""
        waited = 0.0
        while waited < RETRY_DELAY_S and not self._stop_requested.is_set():
            await asyncio.sleep(0.1)
            waited += 0.1

    async def _connect_and_stream(self) -> None:
        """Baut die Verbindung auf und liest, bis sie endet."""
        collector = FrameCollector()
        lost = asyncio.Event()
        device = await BleakScanner.find_device_by_address(
            self._address, timeout=15.0
        )
        if device is None:
            raise BleakError("BMS nicht gefunden")
        async with BleakClient(
            device,
            timeout=15.0,
            disconnected_callback=lambda _client: lost.set(),
        ) as client:
            await client.start_notify(
                CHARACTERISTIC_UUID, collector.handle_notification
            )
            await send_command(client, COMMAND_DEVICE_INFO)
            await asyncio.sleep(0.3)
            await send_command(client, COMMAND_CELL_INFO)
            self.status_changed.emit(STATE_CONNECTED, "Verbunden")
            await self._stream_frames(client, collector, lost)

    async def _stream_frames(
        self,
        client: BleakClient,
        collector: FrameCollector,
        lost: asyncio.Event,
    ) -> None:
        """Wertet eintreffende Zelldaten aus, bis gestoppt wird."""
        last_frame = time.monotonic()
        last_emit = 0.0
        while not self._stop_requested.is_set():
            if lost.is_set():
                raise BleakError("Verbindung getrennt")
            try:
                frame = await asyncio.wait_for(
                    collector.frames.get(), timeout=1.0
                )
            except asyncio.TimeoutError:
                silence = time.monotonic() - last_frame
                if silence > SILENCE_LIMIT_S:
                    raise BleakError("keine Daten mehr vom BMS")
                if silence > RESEND_AFTER_S:
                    await send_command(client, COMMAND_CELL_INFO)
                continue
            if frame[4] != FRAME_TYPE_CELL_INFO or not is_frame_valid(frame):
                continue
            last_frame = time.monotonic()
            if last_frame - last_emit >= UPDATE_INTERVAL_S:
                last_emit = last_frame
                self.data_received.emit(decode_cell_frame(frame))


class MetricCard(QFrame):
    """Eine Kachel mit Titel, grossem Wert und optionalem Balken."""

    def __init__(self, title: str, with_bar: bool = False) -> None:
        super().__init__()
        self.setObjectName("card")
        self._title = QLabel(title)
        self._title.setObjectName("cardTitle")
        self._value = QLabel(PLACEHOLDER)
        self._value.setObjectName("cardValue")
        self._bar: QProgressBar | None = None
        layout = QVBoxLayout(self)
        layout.setContentsMargins(16, 12, 16, 14)
        layout.setSpacing(4)
        layout.addWidget(self._title)
        layout.addWidget(self._value)
        if with_bar:
            self._bar = QProgressBar()
            self._bar.setRange(0, 100)
            self._bar.setTextVisible(False)
            self._bar.setFixedHeight(8)
            layout.addWidget(self._bar)

    def set_value(
        self,
        text: str,
        color: str | None = None,
        percent: int | None = None,
    ) -> None:
        """Setzt Text, Textfarbe und (falls vorhanden) den Balken."""
        self._value.setText(text)
        self._value.setStyleSheet(f"color: {color};" if color else "")
        if self._bar is not None and percent is not None:
            self._bar.setValue(percent)
            chunk_color = color or COLOR_ACCENT
            self._bar.setStyleSheet(
                "QProgressBar::chunk "
                f"{{ background: {chunk_color}; border-radius: 4px; }}"
            )

    def clear(self) -> None:
        """Setzt die Kachel auf den Ausgangszustand zurueck."""
        self.set_value(PLACEHOLDER)
        if self._bar is not None:
            self._bar.setValue(0)


class CellRow(QWidget):
    """Eine Zeile mit Zellnummer, Balken und Spannung."""

    def __init__(self, number: int) -> None:
        super().__init__()
        self._label = QLabel(f"Z{number}")
        self._label.setObjectName("muted")
        self._label.setFixedWidth(28)
        self._bar = QProgressBar()
        self._bar.setRange(round(CELL_MIN_V * 1000), round(CELL_MAX_V * 1000))
        self._bar.setTextVisible(False)
        self._bar.setFixedHeight(12)
        self._value = QLabel(PLACEHOLDER)
        self._value.setFixedWidth(64)
        self._value.setAlignment(Qt.AlignmentFlag.AlignRight)
        layout = QHBoxLayout(self)
        layout.setContentsMargins(0, 2, 0, 2)
        layout.setSpacing(10)
        layout.addWidget(self._label)
        layout.addWidget(self._bar, stretch=1)
        layout.addWidget(self._value)

    def set_voltage(self, voltage: float, role: str) -> None:
        """Zeigt die Spannung und faerbt den Balken je nach Rolle."""
        self._bar.setValue(round(voltage * 1000))
        self._value.setText(f"{voltage:.3f} V")
        color = CELL_ROLE_COLORS[role]
        self._bar.setStyleSheet(
            "QProgressBar::chunk "
            f"{{ background: {color}; border-radius: 4px; }}"
        )


def soc_color(soc: int) -> str:
    """Gruen ab 50 %, gelb ab 20 %, darunter rot."""
    if soc >= 50:
        return COLOR_GOOD
    if soc >= 20:
        return COLOR_WARN
    return COLOR_BAD


def delta_color(delta_mv: float) -> str:
    """Bewertet die Zelldifferenz: klein ist gut."""
    if delta_mv < 30:
        return COLOR_GOOD
    if delta_mv < 80:
        return COLOR_WARN
    return COLOR_BAD


def flow_color(value: float) -> str | None:
    """Gruen beim Laden (positiv), gelb beim Entladen (negativ)."""
    if value > 0.005:
        return COLOR_GOOD
    if value < -0.005:
        return COLOR_WARN
    return None


class MainWindow(QMainWindow):
    """Hauptfenster mit Verbindungsleiste, Kacheln und Zellbalken."""

    def __init__(self) -> None:
        super().__init__()
        self.setWindowTitle("JK-BMS Monitor")
        self.setMinimumSize(920, 640)
        self._settings = QSettings("ELS", "JKBMSMonitor")
        self._worker: BmsWorker | None = None
        self._cards: dict[str, MetricCard] = {}
        self._cell_rows: dict[int, CellRow] = {}
        self._build_ui()

    def _build_ui(self) -> None:
        """Baut alle Bedienelemente auf."""
        root = QWidget()
        root.setObjectName("root")
        layout = QVBoxLayout(root)
        layout.setContentsMargins(24, 20, 24, 16)
        layout.setSpacing(14)
        layout.addLayout(self._build_header())
        layout.addLayout(self._build_cards())
        layout.addWidget(self._build_cell_panel(), stretch=1)
        self._updated_label = QLabel("Noch keine Daten")
        self._updated_label.setObjectName("muted")
        layout.addWidget(self._updated_label)
        self.setCentralWidget(root)

    def _build_header(self) -> QHBoxLayout:
        """Titel, Status, Adressfeld und Verbinden-Knopf."""
        header = QHBoxLayout()
        header.setSpacing(10)
        title = QLabel("JK-BMS Monitor")
        title.setObjectName("heading")
        self._status_dot = QLabel("●")
        self._status_text = QLabel("Getrennt")
        self._address_edit = QLineEdit(
            str(self._settings.value("address", DEFAULT_ADDRESS))
        )
        self._address_edit.setFixedWidth(190)
        self._address_edit.setPlaceholderText("Geraeteadresse")
        self._button = QPushButton("Verbinden")
        self._button.clicked.connect(self._toggle_connection)
        header.addWidget(title)
        header.addSpacing(16)
        header.addWidget(self._status_dot)
        header.addWidget(self._status_text)
        header.addStretch(1)
        header.addWidget(self._address_edit)
        header.addWidget(self._button)
        self._set_status(STATE_IDLE, "Getrennt")
        return header

    def _build_cards(self) -> QGridLayout:
        """Zwei Reihen mit je fuenf Messwert-Kacheln."""
        grid = QGridLayout()
        grid.setSpacing(12)
        definitions = [
            ("voltage", "Gesamtspannung", False),
            ("current", "Strom", False),
            ("power", "Leistung", False),
            ("soc", "Ladestand (SOC)", True),
            ("capacity", "Kapazitaet", False),
            ("delta", "Zelldifferenz", False),
            ("balance", "Balancer-Strom", False),
            ("cycles", "Ladezyklen", False),
            ("temp1", "Temperatur 1", False),
            ("temp2", "Temperatur 2", False),
        ]
        for index, (key, title, with_bar) in enumerate(definitions):
            card = MetricCard(title, with_bar)
            self._cards[key] = card
            grid.addWidget(card, index // 5, index % 5)
        for column in range(5):
            grid.setColumnStretch(column, 1)
        return grid

    def _build_cell_panel(self) -> QFrame:
        """Der Bereich mit den Zellspannungs-Balken."""
        panel = QFrame()
        panel.setObjectName("card")
        outer = QVBoxLayout(panel)
        outer.setContentsMargins(16, 12, 16, 14)
        self._cells_title = QLabel("Zellspannungen")
        self._cells_title.setObjectName("cardTitle")
        self._cells_layout = QGridLayout()
        self._cells_layout.setHorizontalSpacing(32)
        self._cells_layout.setColumnStretch(0, 1)
        self._cells_layout.setColumnStretch(1, 1)
        outer.addWidget(self._cells_title)
        outer.addLayout(self._cells_layout)
        outer.addStretch(1)
        return panel

    def _set_status(self, state: str, text: str) -> None:
        """Zeigt Verbindungszustand als farbigen Punkt mit Text."""
        color = STATE_COLORS[state]
        self._status_dot.setStyleSheet(f"color: {color}; font-size: 16px;")
        self._status_text.setText(text)

    def _toggle_connection(self) -> None:
        """Verbindet oder trennt, je nach aktuellem Zustand."""
        if self._worker is None:
            self._start_worker()
        else:
            self._button.setEnabled(False)
            self._button.setText("Trenne ...")
            self._worker.stop()

    def _start_worker(self) -> None:
        """Startet die dauerhafte Verbindung zur eingegebenen Adresse."""
        address = self._address_edit.text().strip()
        if not address:
            self._set_status(STATE_ERROR, "Bitte eine Adresse eingeben")
            return
        self._settings.setValue("address", address)
        self._worker = BmsWorker(address)
        self._worker.data_received.connect(self._on_data)
        self._worker.status_changed.connect(self._set_status)
        self._worker.finished.connect(self._on_worker_finished)
        self._worker.start()
        self._address_edit.setEnabled(False)
        self._button.setText("Trennen")
        self._button.setObjectName("disconnect")
        self._refresh_button_style()

    def _on_worker_finished(self) -> None:
        """Setzt die Oberflaeche zurueck, wenn der Thread beendet ist."""
        self._worker = None
        self._address_edit.setEnabled(True)
        self._button.setEnabled(True)
        self._button.setText("Verbinden")
        self._button.setObjectName("")
        self._refresh_button_style()
        self._clear_values()

    def _refresh_button_style(self) -> None:
        """Wendet das Stylesheet nach einer Namensaenderung neu an."""
        self._button.style().unpolish(self._button)
        self._button.style().polish(self._button)

    def _clear_values(self) -> None:
        """Leert alle Anzeigen, damit keine alten Werte stehen bleiben."""
        for card in self._cards.values():
            card.clear()
        self._rebuild_cell_rows([])
        self._cells_title.setText("Zellspannungen")
        self._updated_label.setText("Noch keine Daten")

    def _on_data(self, data: BmsData) -> None:
        """Zeigt neue Messwerte an."""
        voltages = list(data.cell_voltages.values())
        delta_mv = (max(voltages) - min(voltages)) * 1000
        flow = flow_color(data.current)
        cards = self._cards
        cards["voltage"].set_value(f"{data.total_voltage:.2f} V")
        cards["current"].set_value(f"{data.current:.2f} A", flow)
        cards["power"].set_value(f"{data.power:.0f} W", flow)
        cards["soc"].set_value(
            f"{data.soc} %", soc_color(data.soc), data.soc
        )
        cards["capacity"].set_value(
            f"{data.remaining_ah:.1f} / {data.nominal_ah:.1f} Ah"
        )
        cards["delta"].set_value(f"{delta_mv:.0f} mV", delta_color(delta_mv))
        cards["balance"].set_value(f"{data.balancing_current:.2f} A")
        cards["cycles"].set_value(str(data.cycles))
        cards["temp1"].set_value(format_temperature(data.temperatures[0]))
        cards["temp2"].set_value(format_temperature(data.temperatures[1]))
        self._update_cells(data.cell_voltages)
        self._updated_label.setText(
            f"Letzte Aktualisierung: {datetime.now():%H:%M:%S}"
        )

    def _update_cells(self, cell_voltages: dict[int, float]) -> None:
        """Aktualisiert die Zellbalken und markiert hoechste/niedrigste."""
        if list(cell_voltages) != list(self._cell_rows):
            self._rebuild_cell_rows(list(cell_voltages))
        self._cells_title.setText(
            f"Zellspannungen ({len(cell_voltages)} von {CELL_COUNT} aktiv)"
        )
        highest = max(cell_voltages, key=cell_voltages.get)
        lowest = min(cell_voltages, key=cell_voltages.get)
        spread = cell_voltages[highest] - cell_voltages[lowest]
        for number, voltage in cell_voltages.items():
            role = "normal"
            if spread >= CELL_HIGHLIGHT_V:
                if number == highest:
                    role = "max"
                elif number == lowest:
                    role = "min"
            self._cell_rows[number].set_voltage(voltage, role)

    def _rebuild_cell_rows(self, numbers: list[int]) -> None:
        """Erzeugt die Zellzeilen neu, z. B. wenn sich die Anzahl aendert."""
        for row in self._cell_rows.values():
            self._cells_layout.removeWidget(row)
            row.deleteLater()
        self._cell_rows = {}
        rows_per_column = max((len(numbers) + 1) // 2, 1)
        for index, number in enumerate(numbers):
            row = CellRow(number)
            column, position = divmod(index, rows_per_column)
            self._cells_layout.addWidget(row, position, column)
            self._cell_rows[number] = row

    def closeEvent(self, event: QCloseEvent) -> None:
        """Beendet beim Schliessen sauber die Bluetooth-Verbindung."""
        if self._worker is not None:
            self._worker.stop()
            self._worker.wait(8000)
        event.accept()


def main() -> int:
    """Startpunkt: Anwendung und Hauptfenster erzeugen."""
    app = QApplication(sys.argv)
    app.setStyle("Fusion")
    app.setFont(QFont("Segoe UI", 10))
    app.setStyleSheet(STYLE_SHEET)
    window = MainWindow()
    window.show()
    return app.exec()


if __name__ == "__main__":
    sys.exit(main())
