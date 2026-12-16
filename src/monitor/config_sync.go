package monitor

import (
	"context"
	"fmt"
	"monitor/config/settings"
	"monitor/metadata"
	"monitor/observability"
	msg "monitor/transport/protocol/generated"
	"time"
)

// StartConfigSync applies the first snapshot before serving. Every Monitor,
// including followers, then refreshes from the same authoritative store.
func StartConfigSync(ctx context.Context, client *metadata.EtcdClient, id string) error {
	managed := settings.New(client)
	instance := "monitor." + id
	var applied string
	appliedRevision := int64(-1)
	refresh := func() error {
		readCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
		defer cancel()
		snapshot, err := managed.Dump(readCtx)
		if err != nil {
			return err
		}
		effective, err := snapshot.Effective(instance)
		if err == nil {
			level, ok := effective.Values["log_level"]
			if !ok {
				err = fmt.Errorf("Monitor snapshot has no log_level")
			} else if level != applied {
				err = observability.SetLogLevel(level)
				if err == nil {
					applied = level
				}
			}
		}
		report := msg.ConfigInstanceStatus{Instance: instance, ReceivedRevision: snapshot.Revision,
			Effective: map[string]string{"log_level": applied}}
		if err == nil {
			appliedRevision = snapshot.Revision
		} else {
			report.Error = err.Error()
		}
		report.AppliedRevision = appliedRevision
		reportErr := managed.Report(readCtx, report)
		if err != nil {
			return err
		}
		return reportErr
	}
	if err := refresh(); err != nil {
		return err
	}
	go func() {
		ticker := time.NewTicker(2 * time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				if err := refresh(); err != nil && ctx.Err() == nil {
					observability.Warn(ctx, "refresh Monitor configuration: ", err)
				}
			}
		}
	}()
	return nil
}
