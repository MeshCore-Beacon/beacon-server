// Copyright 2026 Beacon Contributors
// SPDX-License-Identifier: AGPL-3.0-or-later

package polling

import (
	"encoding/hex"
	"encoding/json"
	"strings"
	"testing"
)

func sensorsOf(t *testing.T, h string) string {
	t.Helper()
	b, err := hex.DecodeString(strings.ReplaceAll(h, " ", ""))
	if err != nil {
		t.Fatal(err)
	}
	out, err := json.Marshal(DecodeSensors(b))
	if err != nil {
		t.Fatal(err)
	}
	return string(out)
}

const (
	lppSelf = "0174018a 016700a5"                                       // 3.94 V, 16.5 C
	lppGPS  = "0188 06f7c8 f4b2e0 002710"                               // a position on channel 1
	lppBSEC = "026700d6 02685b 02732794 02790064 026400000032 0202012c" // 21.4 C, 45.5 %, 1013.2 hPa, altitude, IAQ 50, accuracy 3
	lppBME  = "026700d6 02685b 02732794 02790064 02640000c350"          // the same with a 50 kOhm gas resistance
	lppINA  = "03740366 0375007a 03800001"                              // 8.70 V, 0.122 A, 1 W
)

func TestDecodeSensors(t *testing.T) {
	cases := []struct{ name, hex, want string }{
		{"nothing but the device itself", lppSelf, "null"},
		{"air quality sensor and a power monitor", lppSelf + lppGPS + lppBSEC + lppINA,
			`[{"channel":2,"temperatureC":21.4,"humidityPct":45.5,"pressureHpa":1013.2,"iaq":50,"iaqAccuracy":3},` +
				`{"channel":3,"voltageV":8.7,"currentA":0.122,"powerW":1.061}]`},
		{"gas resistance without the accuracy value", lppBME,
			`[{"channel":2,"temperatureC":21.4,"humidityPct":45.5,"pressureHpa":1013.2,"gasOhms":50000}]`},
		{"a generic value with no humidity and pressure beside it is not a gas reading", "026700d6 02640000c350", `[{"channel":2,"temperatureC":21.4}]`},
		{"an accuracy out of range names nothing", "02685b 02732794 026400000032 020201f4", `[{"channel":2,"humidityPct":45.5,"pressureHpa":1013.2}]`},
		{"the wire's whole watts when a side is missing", "03740366 03800002", `[{"channel":3,"voltageV":8.7,"powerW":2}]`},
		{"power alone means nothing", "03800002", "null"},
		{"built-in sensors on channel 1, without its voltage and temperature", lppSelf + "01685b 01732794 0165012c",
			`[{"channel":1,"humidityPct":45.5,"pressureHpa":1013.2,"luminosityLux":300}]`},
		{"two temperatures on two channels", "026700d6 036700c8", `[{"channel":2,"temperatureC":21.4},{"channel":3,"temperatureC":20}]`},
		{"an infrared thermometer's object and ambient channels", "026705dc 036700fa", `[{"channel":2,"temperatureC":150},{"channel":3,"temperatureC":25}]`},
		{"an object colder than the board survives", "0267fd44", `[{"channel":2,"temperatureC":-70}]`},
		{"a reverse current is negative, and so is its power", "03740320 0375ff06 03800002", `[{"channel":3,"voltageV":8,"currentA":-0.25,"powerW":-2}]`},
		{"a negative voltage", "0374ff9c 03750064", `[{"channel":3,"voltageV":-1,"currentA":0.1,"powerW":-0.1}]`},
		{"zero current", "03740320 03750000", `[{"channel":3,"voltageV":8,"currentA":0,"powerW":0}]`},
		{"the signed limits", "03747fff 03758000", `[{"channel":3,"voltageV":327.67,"currentA":-32.768,"powerW":-10737.091}]`},
		{"an air quality reading cut off before its accuracy is not called a resistance", "02685b 02732794 026400000032 0202", `[{"channel":2,"humidityPct":45.5,"pressureHpa":1013.2}]`},
		{"distance and moisture", "0282000004d2 037837", `[{"channel":2,"distanceM":1.234},{"channel":3,"percent":55}]`},
		{"the soil sensor's calibration channel is dropped", "03760000012c 036700c8 03800190", "null"},
		{"out of range values are left out", "0268c9 02730001 026700d6", `[{"channel":2,"temperatureC":21.4}]`},
		{"first of a type wins", "02685b 026864", `[{"channel":2,"humidityPct":45.5}]`},
		{"stops at an unknown type and keeps the rest", "02685b 02fa00 02732794", `[{"channel":2,"humidityPct":45.5}]`},
		{"stops at a truncated record", "02685b 027327", `[{"channel":2,"humidityPct":45.5}]`},
		{"empty", "", "null"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := sensorsOf(t, tc.hex); got != tc.want {
				t.Errorf("got  %s\nwant %s", got, tc.want)
			}
		})
	}
}

// Nothing a position could be read from is ever in the decoded sensors.
func TestDecodeSensorsKeepsNoPosition(t *testing.T) {
	got := sensorsOf(t, lppSelf+lppGPS+"0288 06f7c8 f4b2e0 002710"+lppBSEC)
	for _, word := range []string{"lat", "lon", "lng", "alt", "gps", "45.6", "-74"} {
		if strings.Contains(strings.ToLower(got), word) {
			t.Fatalf("%q in %s", word, got)
		}
	}
	if !strings.Contains(got, `"humidityPct":45.5`) {
		t.Fatalf("the sensor after the positions was lost: %s", got)
	}
}

func TestDecodeSensorsCapsChannels(t *testing.T) {
	var h strings.Builder
	for ch := 2; ch < 2+MaxSensorChannels+5; ch++ {
		h.WriteString(hex.EncodeToString([]byte{byte(ch), 0x68, 0x5b}))
	}
	b, _ := hex.DecodeString(h.String())
	if got := len(DecodeSensors(b)); got != MaxSensorChannels {
		t.Fatalf("%d channels", got)
	}
}
