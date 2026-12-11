# Sengled Lights — Local Control Web App

Brings four Sengled Wi-Fi bulbs back after Sengled's cloud shutdown, controlled from a phone-friendly web app. No Sengled account or cloud.

## Bulbs

| Name | Model | IP | Status |
|------|-------|----|--------|
| TBD | W12-N15 (MAC B0:CE:18:B6:1E:1B) | | not paired |
| TBD | W12-N15 | | not paired |
| TBD | W31-N15 (MAC E8:DB:84:FA:89:56) | | not paired |
| TBD | W31-N15 | | not paired |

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
