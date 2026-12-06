package main

import (
	"testing"
	"time"
)

func TestNormalizeEndpoint(t *testing.T) {
	tests := []struct {
		name     string
		value    string
		port     int
		expected string
	}{
		{name: "host uses default port", value: "monitor-1", port: 3333, expected: "monitor-1:3333"},
		{name: "host keeps explicit port", value: "monitor-1:4444", port: 3333, expected: "monitor-1:4444"},
		{name: "url keeps host and port", value: "http://monitor-1:5555", port: 3333, expected: "monitor-1:5555"},
		{name: "ipv6 host", value: "[::1]", port: 3333, expected: "[::1]:3333"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			if got := normalizeEndpoint(test.value, test.port); got != test.expected {
				t.Fatalf("normalizeEndpoint(%q, %d) = %q, want %q", test.value, test.port, got, test.expected)
			}
		})
	}
}

func TestNormalizeEndpointsDeduplicatesAndSplits(t *testing.T) {
	got := normalizeEndpoints([]string{"monitor-1, monitor-2:3334", "monitor-1"}, 3333)
	want := []string{"monitor-1:3333", "monitor-2:3334"}
	if len(got) != len(want) {
		t.Fatalf("normalizeEndpoints returned %v, want %v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("normalizeEndpoints returned %v, want %v", got, want)
		}
	}
}

func TestNewMonitorClientUsesOverridesWithoutConfig(t *testing.T) {
	client, err := newMonitorClient("/path/that/does/not/exist", []string{"monitor-1:3333"}, time.Second)
	if err != nil {
		t.Fatalf("newMonitorClient returned error: %v", err)
	}
	if len(client.endpoints) != 1 || client.endpoints[0] != "monitor-1:3333" {
		t.Fatalf("newMonitorClient endpoints = %v", client.endpoints)
	}
}
