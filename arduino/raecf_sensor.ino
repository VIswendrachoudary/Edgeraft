/*
 * RAECF Arduino Uno data source.
 * This sketch generates synthetic values; it does not read physical sensors.
 * Output: newline-delimited JSON at 115200 baud.
 * Send 'a' in the Serial Monitor to toggle an immediate anomaly test reading.
 */
#include <Arduino.h>

const unsigned long SAMPLE_INTERVAL_MS = 1000;
unsigned long previousSample = 0;
unsigned long sequenceNumber = 0;
bool forceAnomaly = false;

void setup() {
  Serial.begin(115200);
  randomSeed(analogRead(A0)); // entropy seed only; A0 is not interpreted as a sensor
  Serial.println(F("{\"type\":\"status\",\"message\":\"RAECF synthetic stream ready\"}"));
}

void loop() {
  while (Serial.available() > 0) {
    const char command = static_cast<char>(Serial.read());
    if (command == 'a' || command == 'A') forceAnomaly = true;
  }

  const unsigned long now = millis();
  if (now - previousSample < SAMPLE_INTERVAL_MS) return;
  previousSample = now;
  sequenceNumber++;

  const bool anomaly = forceAnomaly || (sequenceNumber % 20 == 0);
  forceAnomaly = false;
  const float temperature = anomaly ? 92.0 + random(0, 80) / 10.0 : 29.0 + random(0, 90) / 10.0;
  const float vibration = anomaly ? 2.4 + random(0, 20) / 10.0 : 0.10 + random(0, 90) / 100.0;
  const float current = anomaly ? 10.5 + random(0, 30) / 10.0 : 0.5 + random(0, 30) / 10.0;

  Serial.print(F("{\"sequence\":")); Serial.print(sequenceNumber);
  Serial.print(F(",\"uptime_ms\":")); Serial.print(now);
  Serial.print(F(",\"temperature_c\":")); Serial.print(temperature, 2);
  Serial.print(F(",\"vibration_g\":")); Serial.print(vibration, 2);
  Serial.print(F(",\"current_a\":")); Serial.print(current, 2);
  Serial.println(F(",\"source\":\"simulated\"}"));
}
