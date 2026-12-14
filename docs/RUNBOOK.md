# Runbook

How to start, stop, check and recover the platform. Commands are run from **WSL Ubuntu** in
`/mnt/d/Dev/adsb-platform` unless marked *PowerShell*.

---

## 1. Host profile

Recorded in Phase 0 (task 0.1) on 2026-12-14. Heap and container memory limits in `.env` are
sized from this table.

| Item | Value |
|---|---|
| OS | Windows 11 Pro (build 26300) + WSL2 (WSL 3.0.5, kernel 6.18) |
| Linux distro | Ubuntu 26.04.1 LTS |
| Container runtime | Docker Desktop, Engine 29.9.3, Compose v5.7.1, WSL2 backend |
| CPU | Intel Core i7-1255U: 10 cores / 12 threads (2 performance + 8 efficiency cores) |
| RAM (host) | 23.7 GB |
| RAM available to WSL/Docker | 11 GB (default). **Target: 16 GB** via `.wslconfig` (see §2) |
| Disk | C: 21 GB free, D: 181 GB free. **Docker disk image must live on D:** (see §2) |
| Toolchain (in Ubuntu) | GNU Make 4.4.1, OpenJDK 17.0.21, Maven 3.9.12, Python 3.14.4, Git 2.53 |
| WSL networking | `mirrored` mode (the default NAT mode had no outbound connectivity on this host) |
| adsb.lol API key | **None.** Limit 500 requests/day per IP. Development uses `SOURCE_MODE=replay` |

### Consequences for sizing
- The whole stack must fit in **16 GB** (CLAUDE.md §6). Per-service limits are set in `.env` in Phase 1.
- With no API key, the poller's default interval is **≥ 180 s** (500 req/day ≈ one call every 173 s
  for 24 h). Live mode is only used for short smoke tests. Replay is the default.
- The i7-1255U is a mobile CPU with 2 performance cores, so builds and Spark jobs are slower than on a desktop.
  Keep Flink/Spark parallelism low (2) in dev.

---

## 2. One-time host setup (Windows)

1. **WSL memory** (*PowerShell*):
   ```powershell
   Set-Content -Path "$env:USERPROFILE\.wslconfig" -Value "[wsl2]`nnetworkingMode=mirrored`nmemory=16GB`nprocessors=8" -Encoding ascii
   wsl --shutdown
   ```
   Check in Ubuntu: `free -h` shows about 15–16 GiB total.
2. **Docker disk on D:**: Docker Desktop → Settings → Resources → Advanced → Disk image location → `D:\Docker` → Apply.
3. **Docker ↔ Ubuntu**: Docker Desktop → Settings → Resources → WSL integration → Ubuntu **on**.
   Check: `docker version` works inside Ubuntu.
4. **Git**: use **Windows Git only** for this repo. Run `make` and `.sh` scripts from Ubuntu.
   `.gitattributes` forces LF line endings, so scripts work in Linux.

---

## 3. Start / stop

To be written in Phase 1 (`make up PROFILE=core`, `make status`, `make down`).

## 4. Health checks

To be written in Phase 1.

## 5. Failure drills

To be written in Phase 8 (see `docs/ARCHITECTURE.md` §5).
