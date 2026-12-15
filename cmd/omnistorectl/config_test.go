package main

import "testing"

func TestConfigSourcePrecedence(t *testing.T) {
	yaml := []byte("monitor:\n  log_level: warn\nosd:\n  slow_io_warn_us: 100\n  msg_tcp_max_in_flight: 96\n")
	env := `{"osd":{"slow_io_warn_us":200,"msg_tcp_max_in_flight":128}}`
	changes, err := resolveConfigChanges(yaml, env, []string{"osd/slow_io_warn_us=300"})
	if err != nil {
		t.Fatal(err)
	}
	got := make(map[string]string)
	for _, change := range changes {
		got[change.Scope+"/"+change.Key] = change.GetValue()
	}
	if len(got) != 3 || got["monitor/log_level"] != "warn" ||
		got["osd/slow_io_warn_us"] != "300" || got["osd/msg_tcp_max_in_flight"] != "128" {
		t.Fatalf("unexpected merged changes: %v", got)
	}
}

func TestConfigSourcesRejectAmbiguousInput(t *testing.T) {
	for _, input := range []string{
		"osd:\n  slow_io_warn_us: 100\n  slow_io_warn_us: 200\n",
		"osd:\n  slow_io_warn_us: null\n",
		"{}",
	} {
		if _, err := resolveConfigChanges([]byte(input), "", nil); err == nil {
			t.Errorf("accepted %q", input)
		}
	}
}
