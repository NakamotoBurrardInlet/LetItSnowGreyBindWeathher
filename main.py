"""
================================================================================
MAIN TELEMETRY COMMUNICATOR & GLOBAL ICE-HORIZON ORCHESTRATOR (main.py)
Project: Polar-Aero Omega Telemetry & Skyfield Constellation Engine (v2.0)
Description:
    Vectorized Python communicator and continuous loop controller. Coordinates
    multichannel MNE-Python synthetic/local signal processing, SciPy spectral
    metrics, grey-sky/moisture ice-horizon modeling, Skyfield topocentric
    ephemeris calculations, local UDP telemetry publishing, and batched
    SQLite + JSONL + LOG persistence.

    Core Vectorized Algorithmic Transformations:
        -> E21.X3BC2X-%--> + 21 * BD^2
        -> 132.EmYY4Dd286+91-->
================================================================================
"""

from __future__ import annotations

import argparse
from dataclasses import asdict, dataclass
from datetime import datetime, timezone
import json
import logging
from pathlib import Path
import socket
import sqlite3
import time
from typing import Dict, List, Tuple

import mne
import numpy as np
from scipy import signal
from skyfield.api import EarthSatellite, Topos, load

# --- DEFAULT TELEMETRY & COMMUNICATOR CONFIG ---
DEFAULT_DB_PATH = "polar_arctic_omega_telemetry_v2.db"
DEFAULT_LOG_PATH = "polar_omega_communicator_v2.log"
DEFAULT_JSONL_PATH = "polar_omega_stream_v2.jsonl"
DEFAULT_UDP_BIND_HOST = "0.0.0.0"
DEFAULT_UDP_TARGET_HOST = "127.0.0.1"
DEFAULT_UDP_PORT = 50505

# Reference endpoint registry embedded in telemetry payloads
NETWORK_TARGET_REGISTRY: Tuple[str, ...] = (
    "8.8.8.8",
    "1.1.1.1",
    "2.2.2.2",
    "8.8.4.4",
    "0.0.0.0",
)

SFREQ = 500.0
N_CHANNELS = 21
CHUNK_DURATION = 1.5
BATCH_SIZE = 10
SPEED_OF_LIGHT_M_S = 299_792_458.0

# Expanded Global Ice-Cold Horizon Nodes (lat, lon)
GLOBAL_NODES: Dict[str, Tuple[float, float]] = {
    "ARCTIC_INUVIK_POLAR": (68.3607, -133.5238),
    "ARCTIC_SVALBARD_HORIZON": (78.2232, 15.6267),
    "ARCTIC_ALERT_NUNAVUT": (82.5018, -62.3481),
    "ARCTIC_TROMSO_FJORD": (69.6492, 18.9553),
    "PACIFIC_VANCOUVER_COAST": (49.2827, -123.1207),
    "ATLANTIC_REYKJAVIK_FJORD": (64.1466, -21.9426),
    "GREENLAND_THULE_ICE": (76.5312, -68.7032),
    "ANTARCTIC_MCMURDO_RIDGE": (-77.8419, 166.6863),
    "ANTARCTIC_VOSTOK_PLATEAU": (-78.4645, 106.8373),
    "SIBERIA_YAKUTSK_PERMAFROST": (62.0397, 129.7422),
}

ANTENNA_PULSE_STATES: Tuple[str, ...] = ("IN", "OUT", "OUT", "IN")

INSERT_SQL = """
    INSERT INTO polar_telemetry_stream (
        utc_timestamp, node_location, antenna_pulse_state, bound_endpoint,
        satellite_identifier, sub_satellite_latitude, sub_satellite_longitude,
        topocentric_elevation, topocentric_azimuth, orbital_range_km,
        arctic_wind_chill_c, sky_grey_opacity_pct, atmospheric_moisture_rh,
        barometric_pressure_hpa, carrier_freq_mhz, wavelength_m,
        transistor_duty_ratio, spectral_peak_hz, e21_spatial_energy,
        x3_spectral_moment, bc2x_coupling_coeff, bd_dynamics_peak,
        omega_acid_complexity, algo_132_em_yy_4dd
    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
"""


@dataclass(frozen=True)
class TelemetryPacket:
    utc_timestamp: str
    node_location: str
    antenna_pulse_state: str
    bound_endpoint: str
    satellite_identifier: str
    sub_satellite_latitude: float
    sub_satellite_longitude: float
    topocentric_elevation: float
    topocentric_azimuth: float
    orbital_range_km: float
    arctic_wind_chill_c: float
    sky_grey_opacity_pct: float
    atmospheric_moisture_rh: float
    barometric_pressure_hpa: float
    carrier_freq_mhz: float
    wavelength_m: float
    transistor_duty_ratio: float
    spectral_peak_hz: float
    e21_spatial_energy: float
    x3_spectral_moment: float
    bc2x_coupling_coeff: float
    bd_dynamics_peak: float
    omega_acid_complexity: float
    algo_132_em_yy_4dd: float


class TelemetryCommunicator:
    """Handles local UDP broadcast datagrams, structured JSONL, and logger output."""

    def __init__(
        self,
        bind_host: str,
        target_host: str,
        udp_port: int,
        log_path: str,
        jsonl_path: str,
    ) -> None:
        self.udp_target = (target_host, udp_port)
        self.sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self.sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        try:
            self.sock.bind((bind_host, 0))
        except OSError:
            self.sock.bind(("127.0.0.1", 0))

        self.jsonl_file = Path(jsonl_path).open("a", encoding="utf-8")

        self.logger = logging.getLogger("OmegaCommunicatorV2")
        self.logger.setLevel(logging.INFO)
        self.logger.handlers.clear()

        formatter = logging.Formatter("%(asctime)s | %(levelname)s | %(message)s")
        file_handler = logging.FileHandler(log_path, encoding="utf-8")
        file_handler.setFormatter(formatter)
        self.logger.addHandler(file_handler)

    def publish(self, packet: TelemetryPacket) -> None:
        payload = json.dumps(asdict(packet), separators=(",", ":")).encode("utf-8")
        self.sock.sendto(payload, self.udp_target)
        self.jsonl_file.write(payload.decode("utf-8") + "\n")
        self.jsonl_file.flush()
        self.logger.info(
            "node=%s ep=%s state=%s wc=%.1fC rh=%.1f%% lambda=%.4fm omega=%.4e em132=%.4e",
            packet.node_location,
            packet.bound_endpoint,
            packet.antenna_pulse_state,
            packet.arctic_wind_chill_c,
            packet.atmospheric_moisture_rh,
            packet.wavelength_m,
            packet.omega_acid_complexity,
            packet.algo_132_em_yy_4dd,
        )

    def close(self) -> None:
        self.jsonl_file.close()
        self.sock.close()


def initialize_database(db_path: str) -> sqlite3.Connection:
    conn = sqlite3.connect(db_path)
    conn.execute("PRAGMA journal_mode=WAL;")
    conn.execute("PRAGMA synchronous=NORMAL;")
    cursor = conn.cursor()
    cursor.execute(
        """
        CREATE TABLE IF NOT EXISTS polar_telemetry_stream (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            utc_timestamp TEXT NOT NULL,
            node_location TEXT NOT NULL,
            antenna_pulse_state TEXT NOT NULL,
            bound_endpoint TEXT NOT NULL,
            satellite_identifier TEXT NOT NULL,
            sub_satellite_latitude REAL,
            sub_satellite_longitude REAL,
            topocentric_elevation REAL,
            topocentric_azimuth REAL,
            orbital_range_km REAL,
            arctic_wind_chill_c REAL,
            sky_grey_opacity_pct REAL,
            atmospheric_moisture_rh REAL,
            barometric_pressure_hpa REAL,
            carrier_freq_mhz REAL,
            wavelength_m REAL,
            transistor_duty_ratio REAL,
            spectral_peak_hz REAL,
            e21_spatial_energy REAL,
            x3_spectral_moment REAL,
            bc2x_coupling_coeff REAL,
            bd_dynamics_peak REAL,
            omega_acid_complexity REAL,
            algo_132_em_yy_4dd REAL
        )
        """
    )
    cursor.execute(
        "CREATE INDEX IF NOT EXISTS idx_polar_ts_node ON polar_telemetry_stream(utc_timestamp, node_location);"
    )
    conn.commit()
    return conn


def load_constellation(ts) -> List[EarthSatellite]:
    tle_registry = [
        (
            "MAHONEY_NODE_ALPHA (ISS)",
            "1 25544U 98067A   26085.51234567  .00016717  00000-0  10270-3 0  9993",
            "2 25544  51.6416  30.2981 0005423 147.2351 213.0882 15.49415352445121",
        ),
        (
            "MAHONEY_NODE_BETA (NOAA-19)",
            "1 33591U 09005A   26085.50000000  .00000056  00000-0  34125-4 0  9992",
            "2 33591  99.1456 120.4567 0014234  45.1234 315.1234 14.12345678912345",
        ),
        (
            "MAHONEY_NODE_GAMMA (METOP-B)",
            "1 38771U 12049A   26085.40000000  .00000045  00000-0  28143-4 0  9990",
            "2 38771  98.7123  45.1234 0001234 120.1234 240.1234 14.21345678912345",
        ),
    ]
    return [EarthSatellite(l1, l2, name, ts) for name, l1, l2 in tle_registry]


def compute_ephemeris_weather_rf(
    ts,
    sat: EarthSatellite,
    observer: Topos,
    now_epoch: float,
    lat: float,
    cycle: int,
) -> Tuple[str, float, float, float, float, float, float, float, float, float, float, float, float, datetime]:
    dt_utc = datetime.fromtimestamp(now_epoch, tz=timezone.utc)
    t = ts.from_datetime(dt_utc)

    topocentric = (sat - observer).at(t)
    alt, az, distance = topocentric.altaz()
    subpoint = sat.at(t).subpoint()

    alt_deg = float(alt.degrees)
    az_deg = float(az.degrees)
    range_km = float(distance.km)

    # Ice-cold horizon & shifting grey-sky moisture atmospheric model
    phase = np.sin(cycle * 0.25)
    wind_chill_c = float((-32.0 - (abs(lat) * 0.45)) - (alt_deg * 0.06) + (phase * 4.5))
    sky_grey_opacity_pct = float(np.clip(78.0 + (abs(lat) * 0.2) + (phase * 9.5), 60.0, 99.5))
    atmospheric_moisture_rh = float(np.clip(82.0 + (np.cos(cycle * 0.18) * 12.0), 55.0, 99.0))
    barometric_pressure_hpa = float(1013.25 - (sky_grey_opacity_pct * 0.28) + (phase * 6.0))

    # Cold-horizon wavelength & RF carrier model
    carrier_freq_mhz = float(137.5 + max(0.0, alt_deg) * 0.15 + (atmospheric_moisture_rh * 0.008))
    wavelength_m = float(SPEED_OF_LIGHT_M_S / (carrier_freq_mhz * 1e6))
    transistor_duty_ratio = float(
        np.clip(0.5 + (alt_deg / 180.0) - (abs(wind_chill_c) * 0.002), 0.05, 0.95)
    )

    return (
        sat.name,
        float(subpoint.latitude.degrees),
        float(subpoint.longitude.degrees),
        alt_deg,
        az_deg,
        range_km,
        wind_chill_c,
        sky_grey_opacity_pct,
        atmospheric_moisture_rh,
        barometric_pressure_hpa,
        carrier_freq_mhz,
        wavelength_m,
        transistor_duty_ratio,
        dt_utc,
    )


def compute_vectorized_omega_and_132_algo(
    eeg_tensor: np.ndarray,
    sfreq: float,
    alt_deg: float,
    wind_chill_c: float,
    sky_opacity: float,
    moisture_rh: float,
    duty_ratio: float,
) -> Tuple[float, float, float, float, float, float, float]:
    """
    Fully vectorized NumPy computation of:
      1) -> E21.X3BC2X-%--> + 21 * BD^2
      2) -> 132.EmYY4Dd286+91-->
    """
    clean = np.nan_to_num(eeg_tensor, nan=0.0, posinf=0.0, neginf=0.0)

    # Vectorized Welch PSD across channel 0
    freqs, psd = signal.welch(clean[0], fs=sfreq, nperseg=min(256, clean.shape[1]))
    peak_hz = float(freqs[int(np.argmax(psd))])

    # Core E21.X3BC2X-%--> + 21 * BD^2
    e21 = float(np.mean(clean * clean))
    q75, q25 = np.percentile(clean, [75, 25])
    x3 = float(q75 - q25)
    mean_abs = float(np.mean(np.abs(clean)))
    bc2x = float(np.std(clean) / (mean_abs + 1e-12))
    bd = float(np.max(clean) - np.min(clean))
    bd_squared = bd * bd

    polar_weight = (
        1.0
        + (abs(wind_chill_c) * 0.001)
        + (0.002 * alt_deg)
        + (0.25 * duty_ratio)
        + (0.0015 * sky_opacity)
    )
    omega_complexity = float(((e21 * x3 * bc2x * polar_weight) + (21.0 * bd_squared)) * 1e12)

    # Vectorized Pressurized -> 132.EmYY4Dd286+91-->
    # Em: vectorized spatial-energy magnitude matrix
    em = np.sqrt(np.mean(np.square(clean), axis=1))
    # YY: vectorized moisture/grey-sky pressurized harmonic gradient
    yy = np.abs(np.gradient(clean, axis=1)).mean(axis=1) * (1.0 + moisture_rh * 0.01)
    # 4Dd: 4th-order differential dynamics dispersion across time
    d4 = np.mean(np.abs(np.diff(clean, n=4, axis=1)), axis=1)
    # Combine and pressurize via vectorized dot reduction + 286 + 91 bias transform
    raw_132 = np.mean(132.0 * (em * yy) * (4.0 * d4)) * 1e18
    algo_132_val = float(raw_132 + (286.0 * (polar_weight * 1e-2)) + 91.0)

    return peak_hz, e21, x3, bc2x, bd, omega_complexity, algo_132_val


def packet_to_row(p: TelemetryPacket) -> tuple:
    return (
        p.utc_timestamp,
        p.node_location,
        p.antenna_pulse_state,
        p.bound_endpoint,
        p.satellite_identifier,
        p.sub_satellite_latitude,
        p.sub_satellite_longitude,
        p.topocentric_elevation,
        p.topocentric_azimuth,
        p.orbital_range_km,
        p.arctic_wind_chill_c,
        p.sky_grey_opacity_pct,
        p.atmospheric_moisture_rh,
        p.barometric_pressure_hpa,
        p.carrier_freq_mhz,
        p.wavelength_m,
        p.transistor_duty_ratio,
        p.spectral_peak_hz,
        p.e21_spatial_energy,
        p.x3_spectral_moment,
        p.bc2x_coupling_coeff,
        p.bd_dynamics_peak,
        p.omega_acid_complexity,
        p.algo_132_em_yy_4dd,
    )


def run_main_loop(args: argparse.Namespace) -> None:
    conn = initialize_database(args.db)
    cursor = conn.cursor()
    communicator = TelemetryCommunicator(
        args.udp_bind, args.udp_target, args.udp_port, args.log, args.jsonl
    )

    ts = load.timescale()
    satellites = load_constellation(ts)
    observers = {
        name: Topos(latitude_degrees=lat, longitude_degrees=lon)
        for name, (lat, lon) in GLOBAL_NODES.items()
    }
    node_keys = list(GLOBAL_NODES.keys())

    info = mne.create_info(
        ch_names=[f"ANTENNA_CH_{i + 1:02d}" for i in range(N_CHANNELS)],
        sfreq=SFREQ,
        ch_types=["eeg"] * N_CHANNELS,
    )
    n_times = int(SFREQ * CHUNK_DURATION)
    t_vec = np.linspace(0.0, CHUNK_DURATION, n_times, endpoint=False)
    harmonic_base = (np.sin(2.0 * np.pi * 12.0 * t_vec) * 1.5e-6) + (
        np.cos(2.0 * np.pi * 28.0 * t_vec) * 0.6e-6
    )

    rng = np.random.default_rng()
    pending_rows: List[tuple] = []
    cycle = 0

    print("=" * 82)
    print(" MAIN.PY v2.0 | GLOBAL ICE-HORIZON & VECTORIZED 132.EmYY4Dd286+91 ENGINE ONLINE")
    print("=" * 82)
    print(f"[*] UDP Bind: {args.udp_bind} -> Local Target: {args.udp_target}:{args.udp_port}")
    print(f"[*] Endpoint Registry: {', '.join(NETWORK_TARGET_REGISTRY)}")
    print(f"[*] DB: {args.db} | JSONL: {args.jsonl} | Nodes: {len(GLOBAL_NODES)}")
    print("[*] Streaming loop... Press Ctrl+C to stop.\n")

    try:
        while args.max_cycles == 0 or cycle < args.max_cycles:
            cycle += 1
            mono_start = time.monotonic()
            wall_now = time.time()

            node_name = node_keys[cycle % len(node_keys)]
            lat, _ = GLOBAL_NODES[node_name]
            sat = satellites[int(wall_now * 2) % len(satellites)]
            pulse_state = ANTENNA_PULSE_STATES[(cycle - 1) % len(ANTENNA_PULSE_STATES)]
            bound_endpoint = NETWORK_TARGET_REGISTRY[(cycle - 1) % len(NETWORK_TARGET_REGISTRY)]

            (
                sat_name,
                sub_lat,
                sub_lon,
                alt_deg,
                az_deg,
                range_km,
                wind_chill_c,
                sky_opacity,
                moisture_rh,
                pressure_hpa,
                freq_mhz,
                wavelength_m,
                duty_ratio,
                dt_utc,
            ) = compute_ephemeris_weather_rf(ts, sat, observers[node_name], wall_now, lat, cycle)

            polar_gain = 1.6 if ("ARCTIC" in node_name or "ANTARCTIC" in node_name) else 1.15
            transistor_gate = signal.square(2.0 * np.pi * 10.0 * t_vec, duty=duty_ratio) * 0.25e-6
            raw_matrix = (
                rng.standard_normal((N_CHANNELS, n_times)) * (0.8e-6 * polar_gain)
                + harmonic_base
                + transistor_gate
            )

            raw_stream = mne.io.RawArray(raw_matrix, info, verbose=False)
            raw_stream.filter(l_freq=0.5, h_freq=48.0, fir_design="firwin", verbose=False)
            filtered = raw_stream.get_data()

            peak_hz, e21, x3, bc2x, bd, omega_val, algo_132 = compute_vectorized_omega_and_132_algo(
                filtered, SFREQ, alt_deg, wind_chill_c, sky_opacity, moisture_rh, duty_ratio
            )

            packet = TelemetryPacket(
                utc_timestamp=dt_utc.isoformat(),
                node_location=node_name,
                antenna_pulse_state=pulse_state,
                bound_endpoint=bound_endpoint,
                satellite_identifier=sat_name,
                sub_satellite_latitude=sub_lat,
                sub_satellite_longitude=sub_lon,
                topocentric_elevation=alt_deg,
                topocentric_azimuth=az_deg,
                orbital_range_km=range_km,
                arctic_wind_chill_c=wind_chill_c,
                sky_grey_opacity_pct=sky_opacity,
                atmospheric_moisture_rh=moisture_rh,
                barometric_pressure_hpa=pressure_hpa,
                carrier_freq_mhz=freq_mhz,
                wavelength_m=wavelength_m,
                transistor_duty_ratio=duty_ratio,
                spectral_peak_hz=peak_hz,
                e21_spatial_energy=e21,
                x3_spectral_moment=x3,
                bc2x_coupling_coeff=bc2x,
                bd_dynamics_peak=bd,
                omega_acid_complexity=omega_val,
                algo_132_em_yy_4dd=algo_132,
            )

            pending_rows.append(packet_to_row(packet))
            if len(pending_rows) >= BATCH_SIZE:
                cursor.executemany(INSERT_SQL, pending_rows)
                conn.commit()
                pending_rows.clear()

            communicator.publish(packet)

            print(
                f"[Cycle {cycle:04d} | {dt_utc.strftime('%H:%M:%S UTC')}] "
                f"{node_name} [{pulse_state}] -> EP:{bound_endpoint}"
            )
            print(
                f"   Skyfield : {sat_name.split()[0]} | Alt {alt_deg:+6.2f}° | Az {az_deg:5.2f}° | "
                f"Rng {range_km:7.1f} km"
            )
            print(
                f"   IceSky   : WC {wind_chill_c:+.1f}°C | GreySky {sky_opacity:4.1f}% | "
                f"RH {moisture_rh:4.1f}% | {pressure_hpa:6.1f} hPa"
            )
            print(
                f"   RF/Trans : {freq_mhz:6.2f} MHz | λ {wavelength_m:6.3f} m | "
                f"Duty {duty_ratio:.2f} | Peak {peak_hz:5.2f} Hz"
            )
            print(
                f"   Vectors  : Omega={omega_val:10.4f} | 132.EmYY4Dd286+91={algo_132:10.4f}"
            )
            print("-" * 82)

            elapsed = time.monotonic() - mono_start
            if elapsed < CHUNK_DURATION:
                time.sleep(CHUNK_DURATION - elapsed)

    except KeyboardInterrupt:
        print("\n[!] Loop stopped by user.")
    finally:
        if pending_rows:
            cursor.executemany(INSERT_SQL, pending_rows)
            conn.commit()
            pending_rows.clear()
        conn.close()
        communicator.close()
        print("[+] Database, JSONL stream, log file, and UDP socket closed cleanly.")


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Global Ice-Horizon Telemetry Communicator (v2.0)"
    )
    parser.add_argument("--db", default=DEFAULT_DB_PATH, help="SQLite database file path")
    parser.add_argument("--log", default=DEFAULT_LOG_PATH, help="Log file path")
    parser.add_argument("--jsonl", default=DEFAULT_JSONL_PATH, help="JSONL telemetry output path")
    parser.add_argument("--udp-bind", default=DEFAULT_UDP_BIND_HOST, help="Local UDP bind interface")
    parser.add_argument("--udp-target", default=DEFAULT_UDP_TARGET_HOST, help="Local UDP target host")
    parser.add_argument("--udp-port", type=int, default=DEFAULT_UDP_PORT, help="Local UDP target port")
    parser.add_argument("--max-cycles", type=int, default=0, help="Stop after N cycles (0 = run continuously)")
    return parser.parse_args()


if __name__ == "__main__":
    run_main_loop(parse_args())
