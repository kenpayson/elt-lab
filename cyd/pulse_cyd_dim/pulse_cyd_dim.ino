/*
  pulse_cyd_dim.ino - Tableau Pulse metric display for the ESP32 Cheap Yellow Display
  (ESP32-2432S028R, 320x240 ILI9341, XPT2046 touch)

  Polls pulse_relay.py on your PC and shows one metric at a time:
    name | big current value | change vs prior period (green = good, red = bad)
    | sparkline | last-updated time
  Tap the right half of the screen for the next metric, the left half for the previous one.

  Auto-dim: the light sensor (LDR, GPIO 34) sets the backlight (GPIO 21, PWM).
  When the screen is dimmed, the first tap only wakes it to full brightness
  for 15 s; tap again to change metrics. Calibrate LDR_BRIGHT / LDR_DARK from
  the Serial Monitor (115200 baud), which prints the light reading every 2 s.
  Written for esp32 board package 2.0.x (ledcSetup / ledcAttachPin).

  Libraries (Arduino Library Manager):
    - TFT_eSPI            (use the CYD User_Setup.h from github.com/witnessmenow/ESP32-Cheap-Yellow-Display)
    - ArduinoJson   v7.x  (Benoit Blanchon)
    - XPT2046_Touchscreen (Paul Stoffregen)
  Board: "ESP32 Dev Module"
*/
#include <WiFi.h>
#include <HTTPClient.h>
#include <ArduinoJson.h>
#include <SPI.h>
#include <TFT_eSPI.h>
#include <XPT2046_Touchscreen.h>

// ------------------------------------------------------------ settings ---
// Wi-Fi and relay URL live in Documents\Arduino\libraries\secrets\secrets.h
#include <secrets.h>
const char* WIFI_SSID   = WIFI_SSID_SECRET;
const char* WIFI_PASS   = WIFI_PASS_SECRET;
const char* RELAY_URL   = RELAY_URL_SECRET;
const uint32_t REFRESH_MS = 5UL * 60UL * 1000UL;   // ask the relay every 5 min
const uint32_t ROTATE_MS  = 20UL * 1000UL;         // auto-advance; 0 = off

// ------------------------------------------------------ auto-dim (LDR) ---
#define LDR_PIN 34                 // CYD light sensor (analog input)
#define BL_PIN  21                 // CYD backlight
#define BL_CH   0                  // PWM channel for the backlight
const int LDR_BRIGHT = 0;          // reading with room lights on   (calibrate)
const int LDR_DARK   = 300;        // reading in a dark room        (calibrate)
const int BL_MAX = 255;            // full brightness
const int BL_MIN = 8;             // never fully off, so it's readable at night
const uint32_t WAKE_MS = 15000;    // tap when dim -> full brightness this long

float ldrAvg = -1;                 // smoothed light reading
int blLevel = -1;                  // current backlight level
uint32_t lastDim = 0, lastLdrLog = 0, wakeStart = 0;
bool waking = false;

// ------------------------------------------------- CYD touch pins (VSPI) ---
#define XPT2046_IRQ  36
#define XPT2046_MOSI 32
#define XPT2046_MISO 39
#define XPT2046_CLK  25
#define XPT2046_CS   33

// ------------------------------------------------------------- colours ---
#define C_BG      TFT_BLACK
#define C_HEADER  0x18E3      // dark slate
#define C_TEXT    TFT_WHITE
#define C_DIM     0x8410      // grey
#define C_GOOD    0x2E8B      // green
#define C_BAD     0xF206      // red
#define C_LINE    0x5D9F      // light blue

SPIClass touchSPI(VSPI);
XPT2046_Touchscreen ts(XPT2046_CS, XPT2046_IRQ);
TFT_eSPI tft;

const int MAX_METRICS = 8;
const int MAX_HIST = 30;

struct Metric {
  String name, value, changeAbs, changePct, period;
  int dir;            // -1, 0, 1
  int good;           // 1 good, 0 bad, -1 neutral/unknown
  float hist[MAX_HIST];
  int n;
};

Metric metrics[MAX_METRICS];
int metricCount = 0;
int current = 0;
String updated, lastError;
uint32_t lastFetch = 0, lastRotate = 0, lastTouch = 0;

// ------------------------------------------------------------- helpers ---
String fitText(String s, int maxW, int font) {
  if (tft.textWidth(s, font) <= maxW) return s;
  while (s.length() > 1 && tft.textWidth(s + "...", font) > maxW) s.remove(s.length() - 1);
  return s + "...";
}

void centerMessage(const String& line1, const String& line2 = "") {
  tft.fillScreen(C_BG);
  tft.setTextDatum(MC_DATUM);
  tft.setTextColor(C_TEXT, C_BG);
  tft.drawString(line1, 160, line2.length() ? 108 : 120, 4);
  if (line2.length()) {
    tft.setTextColor(C_DIM, C_BG);
    tft.drawString(fitText(line2, 300, 2), 160, 140, 2);
  }
}

// ------------------------------------------------------------ backlight ---
void setBacklight(int level) {
  level = constrain(level, 0, 255);
  if (level != blLevel) { ledcWrite(BL_CH, level); blLevel = level; }
}

void updateBacklight(uint32_t now) {
  if (now - lastDim < 250) return;                 // 4 updates a second
  lastDim = now;
  int raw = analogRead(LDR_PIN);
  ldrAvg = ldrAvg < 0 ? raw : ldrAvg * 0.85f + raw * 0.15f;   // smooth out flicker

  if (waking && now - wakeStart > WAKE_MS) waking = false;
  int target;
  if (waking) {
    target = BL_MAX;
  } else {
    // map() also works if LDR_DARK is lower than LDR_BRIGHT on your board
    long t = map((long)ldrAvg, LDR_BRIGHT, LDR_DARK, BL_MAX, BL_MIN);
    target = constrain((int)t, BL_MIN, BL_MAX);
  }
  // ease toward the target instead of jumping
  int next = blLevel < 0 ? target : blLevel + (target - blLevel) / 4;
  if (next == blLevel && next != target) next += (target > blLevel) ? 1 : -1;
  setBacklight(next);

  if (now - lastLdrLog > 2000) {
    lastLdrLog = now;
    Serial.printf("LDR raw=%d smoothed=%.0f backlight=%d\n", raw, ldrAvg, blLevel);
  }
}

bool isDimmed() { return !waking && blLevel >= 0 && blLevel < BL_MAX * 0.6; }

// --------------------------------------------------------------- WiFi ---
void connectWiFi() {
  if (WiFi.status() == WL_CONNECTED) return;
  centerMessage("Connecting...", WIFI_SSID);
  WiFi.mode(WIFI_STA);
  WiFi.begin(WIFI_SSID, WIFI_PASS);
  uint32_t start = millis();
  while (WiFi.status() != WL_CONNECTED && millis() - start < 20000) delay(250);
  if (WiFi.status() != WL_CONNECTED) centerMessage("WiFi failed", "Check SSID/password");
  Serial.printf("WiFi status: %d\n", WiFi.status());
}

// --------------------------------------------------------------- fetch ---
bool fetchMetrics() {
  connectWiFi();
  if (WiFi.status() != WL_CONNECTED) { lastError = "WiFi down"; return false; }

  HTTPClient http;
  http.useHTTP10(true);          // plain stream, lets ArduinoJson parse directly
  http.setTimeout(10000);
  http.begin(RELAY_URL);
  int code = http.GET();
  if (code != 200) {
    lastError = "Relay: " + (code < 0 ? http.errorToString(code) : String("HTTP ") + code);
    http.end();
    return false;
  }

  JsonDocument doc;
  DeserializationError err = deserializeJson(doc, http.getStream());
  http.end();
  if (err) { lastError = String("JSON: ") + err.c_str(); return false; }

  int count = 0;
  for (JsonObject m : doc["metrics"].as<JsonArray>()) {
    if (count >= MAX_METRICS) break;
    Metric& x = metrics[count++];
    x.name      = (const char*)(m["name"] | "Metric");
    x.value     = (const char*)(m["value"] | "--");
    x.changeAbs = (const char*)(m["change_abs"] | "");
    x.changePct = (const char*)(m["change_pct"] | "");
    x.period    = (const char*)(m["period"] | "");
    x.dir       = m["direction"] | 0;
    x.good      = m["good"].isNull() ? -1 : (m["good"].as<bool>() ? 1 : 0);
    x.n = 0;
    JsonArray h = m["history"].as<JsonArray>();
    int skip = max(0, (int)h.size() - MAX_HIST);
    for (JsonVariant v : h) {
      if (skip-- > 0) continue;
      x.hist[x.n++] = v.as<float>();
    }
  }
  metricCount = count;
  updated   = (const char*)(doc["updated"] | "");
  lastError = (const char*)(doc["error"] | "");
  if (current >= metricCount) current = 0;
  return true;
}

// ---------------------------------------------------------------- draw ---
void drawSparkline(const Metric& m, int x0, int y0, int w, int h, uint16_t col) {
  if (m.n < 2) {
    tft.setTextDatum(MC_DATUM);
    tft.setTextColor(C_DIM, C_BG);
    tft.drawString("Trend fills in as Pulse refreshes", x0 + w / 2, y0 + h / 2, 2);
    return;
  }
  float lo = m.hist[0], hi = m.hist[0];
  for (int i = 1; i < m.n; i++) { lo = min(lo, m.hist[i]); hi = max(hi, m.hist[i]); }
  float span = (hi - lo) < 1e-9 ? 1 : (hi - lo);
  int px = 0, py = 0;
  for (int i = 0; i < m.n; i++) {
    int x = x0 + (long)i * (w - 1) / (m.n - 1);
    int y = y0 + h - 1 - (int)((m.hist[i] - lo) / span * (h - 1));
    if (i) { tft.drawLine(px, py, x, y, col); tft.drawLine(px, py + 1, x, y + 1, col); }
    px = x; py = y;
  }
  tft.fillCircle(px, py, 3, col);   // latest point
}

void drawMetric() {
  if (metricCount == 0) {
    centerMessage("No data", lastError.length() ? lastError : "Waiting for relay");
    return;
  }
  const Metric& m = metrics[current];
  tft.fillScreen(C_BG);

  // header bar
  tft.fillRect(0, 0, 320, 28, C_HEADER);
  tft.setTextColor(C_TEXT, C_HEADER);
  tft.setTextDatum(ML_DATUM);
  tft.drawString(fitText(m.name, 255, 2), 8, 14, 2);
  if (metricCount > 1) {
    tft.setTextDatum(MR_DATUM);
    tft.setTextColor(C_DIM, C_HEADER);
    tft.drawString(String(current + 1) + "/" + metricCount, 312, 14, 2);
  }

  // big value (free font so $, letters and commas all render)
  tft.setTextColor(C_TEXT, C_BG);
  tft.setTextDatum(MC_DATUM);
  tft.setFreeFont(&FreeSansBold24pt7b);
  if (tft.textWidth(m.value) > 300) tft.setFreeFont(&FreeSansBold18pt7b);
  tft.drawString(m.value, 160, 70);
  tft.setTextFont(2);   // back to built-in fonts

  // change line with arrow
  uint16_t col = m.good == 1 ? C_GOOD : (m.good == 0 ? C_BAD : C_DIM);
  String change = m.changeAbs;
  if (m.changePct.length()) change += "  (" + m.changePct + ")";
  if (change.length() == 0) change = "no change data";
  tft.setTextColor(col, C_BG);
  int tw = tft.textWidth(change, 4);
  int cx = 160 - (tw + 22) / 2;
  if (m.dir > 0)      tft.fillTriangle(cx, 128, cx + 14, 128, cx + 7, 114, col);
  else if (m.dir < 0) tft.fillTriangle(cx, 114, cx + 14, 114, cx + 7, 128, col);
  tft.setTextDatum(ML_DATUM);
  tft.drawString(change, cx + 22, 121, 4);

  if (m.period.length()) {
    tft.setTextDatum(MC_DATUM);
    tft.setTextColor(C_DIM, C_BG);
    tft.drawString(fitText(m.period, 300, 2), 160, 145, 2);
  }

  drawSparkline(m, 20, 160, 280, 50, C_LINE);

  // footer
  tft.setTextColor(lastError.length() ? C_BAD : C_DIM, C_BG);
  tft.setTextDatum(BC_DATUM);
  String foot = lastError.length() ? lastError : ("Pulse - updated " + updated);
  tft.drawString(fitText(foot, 310, 1), 160, 238, 1);
}

// --------------------------------------------------------- setup/loop ---
void setup() {
  Serial.begin(115200);
  touchSPI.begin(XPT2046_CLK, XPT2046_MISO, XPT2046_MOSI, XPT2046_CS);
  ts.begin(touchSPI);
  ts.setRotation(1);

  tft.init();
  tft.setRotation(1);          // landscape, USB on the right
  tft.invertDisplay(true);     // this CYD panel inverts colours

  ledcSetup(BL_CH, 5000, 8);   // 5 kHz, 8-bit backlight PWM
  ledcAttachPin(BL_PIN, BL_CH);
  setBacklight(BL_MAX);
  pinMode(LDR_PIN, INPUT);
  analogSetPinAttenuation(LDR_PIN, ADC_0db);   // most sensitive range for the weak LDR
  centerMessage("Pulse Display", "Starting...");

  connectWiFi();
  fetchMetrics();
  drawMetric();
  lastFetch = lastRotate = millis();
}

void loop() {
  uint32_t now = millis();

  if (now - lastFetch > REFRESH_MS) {
    fetchMetrics();
    drawMetric();
    lastFetch = now;
  }

  updateBacklight(now);

  if (ts.tirqTouched() && ts.touched() && now - lastTouch > 350 && isDimmed()) {
    waking = true; wakeStart = now;              // first tap in the dark: just wake up
    lastTouch = lastRotate = now;
  }
  else if (ts.tirqTouched() && ts.touched() && now - lastTouch > 350 && metricCount > 1) {
    if (waking) wakeStart = now;                 // keep it bright while you're tapping
    TS_Point p = ts.getPoint();
    int x = map(p.x, 200, 3700, 0, 320);       // rough calibration is fine for halves
    current = (x < 160) ? (current + metricCount - 1) % metricCount
                        : (current + 1) % metricCount;
    drawMetric();
    lastTouch = lastRotate = now;
  }

  if (ROTATE_MS && metricCount > 1 && now - lastRotate > ROTATE_MS) {
    current = (current + 1) % metricCount;
    drawMetric();
    lastRotate = now;
  }

  delay(20);
}
