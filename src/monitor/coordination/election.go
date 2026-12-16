// SPDX-License-Identifier: MulanPSL-2.0
package coordination

import (
	"context"
	"monitor/metadata"
	"monitor/observability"
	"time"
)

type LeaderElection struct {
	client    *metadata.EtcdClient
	key       string
	candidate string
	lead      func(string, context.Context, *metadata.EtcdClient)
	follow    func(string, context.Context)
}

func NewLeaderElection(client *metadata.EtcdClient, key, candidate string,
	leader func(string, context.Context, *metadata.EtcdClient),
	follower func(string, context.Context)) *LeaderElection {
	return &LeaderElection{client: client, key: key, candidate: candidate, lead: leader, follow: follower}
}

// Run serializes leadership terms. The persisted election key retains its
// deployment name and value, while its creation revision fences writes.
func (e *LeaderElection) Run(ctx context.Context) error {
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	var lastLeader string
	for ctx.Err() == nil {
		attempt, cancel := context.WithTimeout(ctx, 2*time.Second)
		lease, err := e.client.Grant(attempt, 10)
		var revision int64
		if err == nil {
			revision, err = e.client.AcquireLeaseKey(attempt, e.key, e.candidate, lease)
			if err == nil && revision == 0 && e.follow != nil {
				leader, readErr := e.client.Get(attempt, e.key)
				if readErr == nil && leader != lastLeader {
					lastLeader = leader
					e.follow(leader, ctx)
				}
			}
		}
		cancel()
		if err != nil && ctx.Err() == nil {
			observability.Warn(ctx, "Monitor election attempt: ", err)
		}
		if revision != 0 {
			lastLeader = ""
			e.runTerm(ctx, lease, revision)
		} else if lease > 0 {
			e.revoke(lease)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
		}
	}
	return ctx.Err()
}

func (e *LeaderElection) runTerm(ctx context.Context, lease metadata.LeaseID, revision int64) {
	term, cancel := context.WithCancel(ctx)
	client := e.client.WithFence(e.key, revision)
	client.BindTerm(term, cancel)
	done := make(chan struct{})
	go func() {
		defer close(done)
		e.lead(e.candidate, term, client)
	}()
	defer func() {
		cancel()
		e.revoke(lease)
		<-done
	}()
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-term.Done():
			return
		case <-done:
			return
		case <-ticker.C:
			renewal, stop := context.WithTimeout(term, 2*time.Second)
			err := e.client.KeepAliveOnce(renewal, lease)
			var current bool
			if err == nil {
				current, err = e.client.HasCreationRevision(renewal, e.key, revision)
			}
			stop()
			if err != nil || !current {
				observability.Warn(ctx, "Monitor leadership could not be renewed: ", err)
				return
			}
		}
	}
}

func (e *LeaderElection) revoke(lease metadata.LeaseID) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	_ = e.client.Revoke(ctx, lease)
}
