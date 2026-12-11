package omnistore

import (
	"errors"
	"testing"
)

func TestDataTransportPolicy(t *testing.T) {
	for _, policy := range []string{"", "tcp", "auto", "rdma", "unknown"} {
		t.Run(policy, func(t *testing.T) {
			client, err := New(Config{Monitors: []string{"127.0.0.1"}, DataTransport: policy})
			if policy == "unknown" {
				if client != nil || !errors.Is(err, ErrInvalidArgument) {
					t.Fatalf("New(%q) = %v, %v; want an invalid-argument error", policy, client, err)
				}
				return
			}
			if policy == "rdma" && client == nil && errors.Is(err, ErrUnavailable) {
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if err := client.Close(); err != nil {
				t.Fatal(err)
			}
		})
	}
}
