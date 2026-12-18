# Demonstration screenshots

These cropped captures are from a local platform demonstration on 18 December 2026.
Browser tabs, address bars and unrelated navigation have been removed; dashboard values are
unchanged. Original captures are retained locally; these versions are prepared for the repository.

| Asset | Source capture time | Content |
|---|---|---|
| `live-airspace.png` | 17:48:06 | Live airspace dashboard during historical replay with injected scenarios |
| `trends.png` | 17:47:24 | Historical batch KPIs; tiles describe the latest day, rankings the selected range |
| `flink-realtime.png` | 17:48:31 | Realtime job's operator graph, parallelism 2 |
| `flink-checkpoints.png` | 18:09:24 | 56 completed checkpoints, zero failed; no restores shown |

Data: adsb.lol (ODbL 1.0). The captures predate the movement-point identity correction; they
illustrate the working interfaces, not proof of corrected historical movement totals or of
successful recovery. See the runbook for the schema transition and recorded recovery procedures.
