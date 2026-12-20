# Polar-Aero Omega Telemetry & Skyfield Constellation Engine (v2.0)

[![Python](https://img.shields.io/badge/Python-3.9%2B-blue.svg)](https://www.python.org/) [![License](https://img.shields.io/badge/License-MIT-green.svg)](#)

## 🇬🇧 English

### Overview & Brief History

The **Polar-Aero Omega Telemetry & Skyfield Constellation Engine** began as a lightweight Python script designed to orchestrate synthetic multichannel signal processing alongside real-time orbital ephemeris tracking. In **v2.0**, the engine expanded into a global ice-horizon telemetry simulator spanning 10 high-latitude Arctic, Antarctic, and Sub-Arctic stations. It introduces a shifting grey-sky, moisture, and barometric atmospheric model, alongside fully vectorized NumPy implementations of the `-> E21.X3BC2X-%--> + 21 * BD^2` and `-> 132.EmYY4Dd286+91-->` algorithms.

### Thank You, Python 🐍

A heartfelt thank you to the **Python** programming language, its creators, and the open-source scientific community. This engine is made possible thanks to:

* **NumPy** & **SciPy** for vectorized math and spectral analysis
* **MNE-Python** for multichannel signal filtering
* **Skyfield** for high-precision topocentric satellite ephemeris calculations

### Installation

Make sure you have Python 3.9+ installed, then install the required dependencies:

```bash
pip install numpy scipy mne skyfield
```

### Running `main.py`

To run the telemetry communicator continuously (press `Ctrl+C` to stop):

```bash
python main.py
```

To run for a fixed number of cycles (e.g., 20 cycles):

```bash
python main.py --max-cycles 20
```

#### Optional CLI Arguments

| Argument | Default | Description |
| :--- | :--- | :--- |
| `--db` | `polar_arctic_omega_telemetry_v2.db` | SQLite database file path |
| `--log` | `polar_omega_communicator_v2.log` | Log file path |
| `--jsonl` | `polar_omega_stream_v2.jsonl` | JSONL telemetry output path |
| `--udp-bind` | `0.0.0.0` | Local UDP bind interface |
| `--udp-target` | `127.0.0.1` | Local UDP target host |
| `--udp-port` | `50505` | Local UDP target port |
| `--max-cycles` | `0` | Stop after *N* cycles (`0` = continuous) |

---

## 🇫🇷 Français

### Aperçu et brève histoire

Le moteur **Polar-Aero Omega Telemetry & Skyfield Constellation Engine** a débuté comme un script Python léger conçu pour orchestrer le traitement synthétique de signaux multicanaux et le suivi d'éphémérides orbitales en temps réel. Avec la **v2.0**, le moteur s'est étendu en un simulateur mondial d'horizon glaciaire couvrant 10 stations arctiques, antarctiques et subarctiques. Il intègre un modèle atmosphérique de ciel gris, d'humidité et de pression barométrique, ainsi que les implémentations vectorisées NumPy des algorithmes `-> E21.X3BC2X-%--> + 21 * BD^2` et `-> 132.EmYY4Dd286+91-->`.

### Merci à Python 🐍

Un grand merci au langage de programmation **Python**, à ses créateurs et à la communauté scientifique open source. Ce projet est rendu possible grâce à :

* **NumPy** & **SciPy** pour le calcul vectorisé et l'analyse spectrale
* **MNE-Python** pour le filtrage de signaux multicanaux
* **Skyfield** pour le calcul topocentrique des éphémérides satellitaires

### Installation

Assurez-vous d'avoir Python 3.9+ installé, puis installez les dépendances requises :

```bash
pip install numpy scipy mne skyfield
```

### Exécution de `main.py`

Pour lancer le communicateur de télémétrie en continu (appuyez sur `Ctrl+C` pour arrêter) :

```bash
python main.py
```

Pour exécuter un nombre défini de cycles (ex. 20 cycles) :

```bash
python main.py --max-cycles 20
```
