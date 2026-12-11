# Sengled Lights — Local Control Web App

Brings five Sengled Wi-Fi bulbs back after Sengled's cloud shutdown, controlled from a phone-friendly web app. No Sengled account or cloud.

## Bulbs

| Name | Model | IP | MAC | Status |
|------|-------|----|-----|--------|
| Top Bunk | W12-N15 | 192.168.1.4 | B0:CE:18:B6:23:15 | paired, UDP OK |
| Lower Bunk | W12-N15 | 192.168.1.156 | B0:CE:18:B6:1E:1B | paired, UDP OK |
| Desk Lamp | W31-N15 | 192.168.1.102 | E8:DB:84:FB:9F:3E | paired, UDP OK |
| Hallway 1 | W31-N15 | 192.168.1.17 | E8:DB:84:FA:89:56 | paired |
| Kitchen | W31-N15 | 192.168.1.103 | E8:DB:84:FA:90:AE | paired |

Home PC (server host): 192.168.1.58 — reserve this IP in the router too.

Pairing tip: start the wizard while on home Wi-Fi (it must show Local IP 192.168.1.58), then join the bulb's network.

## Plan

**Phase 1 — Local (current)**
1. Pair each bulb to home 2.4 GHz Wi-Fi with SengledTools (`tools/`), test UDP on/off, brightness, color.
2. Reserve each bulb's IP in the router.
3. `server/` — small Python server on the home PC: sends UDP commands (port 9080) to bulbs, serves the web app.
4. `web/` — phone web app: on/off, brightness, color, groups. Add to iPhone home screen.
5. Auto-start the server when the PC boots; Tailscale for away-from-home access.

**Phase 2 — Cloud (later)**
Test pointing one W31 at a broker on Google Cloud so no home PC is needed.

## Notes
- W31-N15 can be flashed (e.g. WLED); W12-N15 cannot — UDP control should work on both.
- SengledTools: https://github.com/HamzaETTH/SengledTools
Note: SengledTools misreports W12-N15 MACs as BC-17-B8-78-89-6D; real MACs are from the router.

## Firmware differences (from tools/probe.py)
- **W12-N15** (bunks, fw V1.0.0.6): `search_devices` works → reports on/off, RGB/white channels, brightness, mqtt_state.
- **W31-N15** (desk, hallway, kitchen, fw V1.0.0.7): `search_devices` = "function not find". Only `get_device_brightness` reads back, and it stays unchanged when switched off. The server remembers last commanded on/off + color for these (server/state.json).

## Running on the Android phone (current setup)
Server runs on a Stratus C8 (Android 13) in Termux at **http://192.168.1.200:8080**, auto-starting on boot via Termux:Boot (~2 min after power-on).
- Update after pushing changes from the PC: `bash SengledLights/tools/android/update.sh`
- Restart / stop: `tools/android/start.sh` / `tools/android/stop.sh`
- Termux + Termux:Boot battery set to Unrestricted; Wi-Fi uses device MAC so the IP reservation holds.
- If Termux says "None of the mirrors are accessible", run `termux-change-repo` and pick a single mirror.
