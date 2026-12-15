// Copyright 2026 Beacon Contributors
// SPDX-License-Identifier: AGPL-3.0-or-later

package api

import (
	"reflect"
	"testing"
	"time"
)

func TestBrokerStripsSignal(t *testing.T) {
	now := time.Date(2026, 12, 6, 12, 0, 0, 0, time.UTC)
	ago := func(d time.Duration) time.Time { return now.Add(-d) }
	tests := []struct {
		name           string
		rx, signal     time.Time
		delivers, want bool
	}{
		{"never delivered a received packet", time.Time{}, time.Time{}, false, false},
		{"received packets, never signal", ago(time.Minute), time.Time{}, true, true},
		{"received packets, signal long ago", ago(time.Minute), ago(25 * time.Hour), true, true},
		{"signal inside the window", ago(time.Minute), ago(23 * time.Hour), true, false},
		{"signal on the newest packet", ago(time.Minute), ago(time.Minute), true, false},
		{"quiet for a day", ago(25 * time.Hour), time.Time{}, false, false},
		{"quiet for a day, had signal", ago(25 * time.Hour), ago(26 * time.Hour), false, false},
	}
	for _, tc := range tests {
		b := BrokerSignal{Name: "broker-a", LastReceivedAt: tc.rx, LastSignalAt: tc.signal}
		if got := b.Delivers(now); got != tc.delivers {
			t.Errorf("%s: delivers = %v", tc.name, got)
		}
		if got := b.StripsSignal(now); got != tc.want {
			t.Errorf("%s: stripsSignal = %v", tc.name, got)
		}
	}
}

func TestSignalMissing(t *testing.T) {
	now := time.Date(2026, 12, 6, 12, 0, 0, 0, time.UTC)
	recent := now.Add(-time.Minute)
	good := func(n string) BrokerSignal {
		return BrokerSignal{Name: n, LastReceivedAt: recent, LastSignalAt: recent}
	}
	strips := func(n string) BrokerSignal { return BrokerSignal{Name: n, LastReceivedAt: recent} }
	quiet := func(n string) BrokerSignal { return BrokerSignal{Name: n, LastReceivedAt: now.Add(-48 * time.Hour)} }
	tests := []struct {
		name      string
		brokers   []BrokerSignal
		missing   bool
		stripping []string
	}{
		{"no brokers", nil, false, []string{}},
		{"one good broker", []BrokerSignal{good("broker-a")}, false, []string{}},
		{"one stripping broker", []BrokerSignal{strips("broker-a")}, true, []string{"broker-a"}},
		{"one of each flags only the stripping one", []BrokerSignal{strips("broker-b"), good("broker-a")}, false, []string{"broker-b"}},
		{"all stripping, sorted", []BrokerSignal{strips("broker-b"), strips("broker-a")}, true, []string{"broker-a", "broker-b"}},
		{"a quiet broker is neither", []BrokerSignal{quiet("broker-a")}, false, []string{}},
		{"a quiet broker does not hide the stripping one", []BrokerSignal{quiet("broker-a"), strips("broker-b")}, true, []string{"broker-b"}},
	}
	for _, tc := range tests {
		missing, stripping := SignalMissing(tc.brokers, now)
		if missing != tc.missing || !reflect.DeepEqual(stripping, tc.stripping) {
			t.Errorf("%s: %v %v, want %v %v", tc.name, missing, stripping, tc.missing, tc.stripping)
		}
	}
}
