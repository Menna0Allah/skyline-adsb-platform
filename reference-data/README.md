# Reference data

Static lookup data for enrichment in Flink job 1 (ARCHITECTURE §3.3 step 5). The files are **downloaded,
never committed**: run `make reference-data` (≈ 16 MB, idempotent, `FORCE=1` to refresh).

| File | Source | Used for | License |
|---|---|---|---|
| `natural-earth/ne_50m_admin_0_countries.geojson` | [Natural Earth](https://www.naturalearthdata.com/) v5.1.2, admin-0 countries 1:50m | country of a position (point-in-polygon); no country = over water | Public domain |
| `ourairports/airports.csv` | [OurAirports](https://ourairports.com/data/) | nearest large/medium airport within 15 km | Public domain |
| `openflights/airlines.dat` | [OpenFlights](https://openflights.org/data.php) | airline name from the 3-letter ICAO prefix of the callsign | ODbL 1.0 |

Why 1:50m and not 1:10m: 1:50m is 3 MB instead of 13 MB, and its coastline error (a few km) does not matter
for country counts or the "over water" alert rule. The Java loaders live in
`streaming/common/src/main/java/skyline/adsb/common/enrich/`.
