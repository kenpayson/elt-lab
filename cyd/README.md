# Pulse on the CYD

A Tableau Pulse metric shown on an ESP32 Cheap Yellow Display.

```
Tableau Cloud (Pulse API)  -->  pulse_relay.py on your PC  -->  CYD over Wi-Fi
   PAT sign-in, BAN insight       compact JSON at :8765          value, change, sparkline
```

Why use a relay instead of calling Tableau from the ESP32?
- The PAT stays on your PC, not on a device on your desk.
- The relay handles sign-in and token refresh.
- Pulse responses are large nested JSON, and the relay cuts them down to a few hundred bytes.

## 1. Try it with mock data first
```
pip install requests
python pulse_relay.py --mock
```
Open http://localhost:8765/metrics in a browser. You should see three fake metrics.

## 2. Flash the CYD
1. In Arduino IDE, install the ESP32 board package and choose **ESP32 Dev Module**.
2. Install these libraries: **TFT_eSPI**, **ArduinoJson** (v7), and **XPT2046_Touchscreen** (Paul Stoffregen).
3. Replace TFT_eSPI's `User_Setup.h` with the CYD one from
   github.com/witnessmenow/ESP32-Cheap-Yellow-Display (DisplayConfig folder).
   It must keep `#define LOAD_GFXFF`, because the big value uses FreeSansBold fonts.
4. In `pulse_cyd.ino`, set `WIFI_SSID`, `WIFI_PASS`, and `RELAY_URL` (your PC's LAN IP; run `ipconfig` to find it).
5. Upload. To change metrics, tap the right half of the screen for the next one or the left half for the previous one. Metrics also advance on their own every 20 s.

**Networking:** run the relay with Windows Python, not inside WSL. Under WSL2's default NAT, the CYD can't reach it.
(WSL can work if you set `networkingMode=mirrored` in `.wslconfig`.) Allow port 8765 through Windows Firewall
for private networks.

## 3. Point it at real Pulse metrics
1. Get a site that has Pulse: a Tableau Developer Program sandbox or a Tableau Cloud trial.
   Use your own site. Client sites are off-limits, and many of them disable PATs anyway.
2. Create a Pulse metric. Then go to **My Account Settings > Personal Access Tokens** and create a PAT just for the relay.
   Each PAT supports only one session, so if Tableau MCP or a script uses the same PAT, they'll keep signing each other out.
3. Create a `.env` file next to `pulse_relay.py`:
   ```
   TABLEAU_SERVER=https://10ax.online.tableau.com
   TABLEAU_SITE=yoursitecontenturl
   TABLEAU_PAT_NAME=cyd-relay
   TABLEAU_PAT_SECRET=xxxxxxxx
   PULSE_METRIC_IDS=
   ```
4. Run `python pulse_relay.py --list` to print definitions and metric IDs. You can also open a metric in Pulse
   and copy the ID from its URL. Paste the IDs, comma-separated, into `PULSE_METRIC_IDS`.
5. Run `python pulse_relay.py --dump` once. If the value or change shows up blank on the screen, open
   `dumps/<metric_id>.json` and adjust the field paths in `parse_ban()`. The relay already falls back to parsing
   the Pulse sentence ("increase of +2 (+33.3%)..."), but the `facts` paths are best guesses.
   Tableau MCP's Pulse insight-bundle tool builds the same request, so you can compare against it.

## Notes
- The change colour comes from the definition's sentiment setting: green when the change is good, red when it's bad.
  For "down is good" metrics, a drop shows green.
- The BAN bundle returns only the current value and its change, not a time series. The relay records each value
  in `pulse_history.json`, so the sparkline starts flat and fills in as the data source refreshes.
- Pulse needs REST API 3.21 or later and works on Tableau Cloud only.
