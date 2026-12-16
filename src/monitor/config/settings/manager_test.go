package settings

import "testing"

func TestEffectiveInheritance(t *testing.T) {
	snapshot := Snapshot{Revision: 42, Values: map[string]string{
		"global/slow_io_warn_us": "100", "osd/slow_io_warn_us": "200", "osd.1/slow_io_warn_us": "300",
	}}
	for _, tt := range []struct{ key, want string }{
		{"osd.1", "300"}, {"osd.2", "200"},
	} {
		got, err := snapshot.Effective(tt.key)
		if err != nil || got.Revision != 42 || got.Values["slow_io_warn_us"] != tt.want {
			t.Fatalf("%s: %+v, %v", tt.key, got, err)
		}
	}
	delete(snapshot.Values, "osd.1/slow_io_warn_us")
	got, err := snapshot.Effective("osd.1")
	if err != nil || got.Values["slow_io_warn_us"] != "200" {
		t.Fatalf("after unset: %+v, %v", got, err)
	}
}

func TestRejectInvalidChange(t *testing.T) {
	debug := "debug"
	for _, change := range []Change{
		{"global", "log_level", &debug},
		{"osd.1/../global", "log_level", &debug},
		{"osd.1", "unknown", nil},
	} {
		if err := validate(change); err == nil {
			t.Fatalf("accepted %+v", change)
		}
	}
}
