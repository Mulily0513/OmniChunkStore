package settings

import (
	"context"
	_ "embed"
	"encoding/json"
	"fmt"
	"monitor/metadata"
	msg "monitor/transport/protocol/generated"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/gogo/protobuf/proto"
)

const prefix = "/config/settings/"

// A mutation marker makes revisions independent of unrelated etcd writes.
// Its ModRevision also advances when the final override is deleted.
const revisionKey = prefix + "_revision"

//go:embed schema.json
var schemaJSON []byte

type daemonRule struct {
	Default string
	Allowed []string
	Min     uint64
	Max     uint64
}

type setting struct {
	Name        string
	Type        string
	Description string
	Mutability  string
	Daemons     map[string]daemonRule
}

var schema = func() []setting {
	var definitions []setting
	if err := json.Unmarshal(schemaJSON, &definitions); err != nil {
		panic(err)
	}
	return definitions
}()

var scopePattern = regexp.MustCompile(`^(global|monitor(\.[A-Za-z0-9_-]+)?|osd(\.[0-9]+)?)$`)

type Change struct {
	Scope string
	Key   string
	// nil removes the override and restores inheritance.
	Value *string
}

type Snapshot struct {
	Revision int64
	Values   map[string]string
}

func allowed(values []string, value string) bool {
	for _, option := range values {
		if option == value {
			return true
		}
	}
	return false
}

func validValue(kind string, rule daemonRule, value string) bool {
	switch kind {
	case "string":
		return allowed(rule.Allowed, value)
	case "uint64":
		parsed, err := strconv.ParseUint(value, 10, 64)
		return err == nil && strconv.FormatUint(parsed, 10) == value && parsed >= rule.Min && parsed <= rule.Max
	default:
		return false
	}
}

func validate(change Change) error {
	if !scopePattern.MatchString(change.Scope) {
		return fmt.Errorf("invalid configuration scope %q", change.Scope)
	}
	daemon, _, _ := strings.Cut(change.Scope, ".")
	for _, field := range schema {
		if field.Name != change.Key {
			continue
		}
		if field.Mutability == "bootstrap" {
			return fmt.Errorf("configuration key %q is bootstrap-only", change.Key)
		}
		matched := false
		for _, kind := range []string{"monitor", "osd"} {
			if daemon != "global" && daemon != kind {
				continue
			}
			rule, ok := field.Daemons[kind]
			if !ok {
				continue
			}
			matched = true
			if change.Value != nil && !validValue(field.Type, rule, *change.Value) {
				return fmt.Errorf("invalid %s value or scope for %q", kind, field.Name)
			}
		}
		if !matched {
			return fmt.Errorf("invalid scope for %q", field.Name)
		}
		return nil
	}
	return fmt.Errorf("unknown configuration key %q", change.Key)
}

// Manager uses the metadata connection scoped to its caller's lifecycle.
type Manager struct {
	client *metadata.EtcdClient
}

func New(client *metadata.EtcdClient) *Manager {
	return &Manager{client: client}
}

// Apply validates the entire batch before issuing one etcd transaction.
func (m *Manager) Apply(ctx context.Context, changes []Change) (int64, error) {
	if len(changes) == 0 {
		return 0, fmt.Errorf("empty configuration batch")
	}
	txn := m.client.NewTxn()
	seen := make(map[string]bool, len(changes))
	for _, change := range changes {
		if err := validate(change); err != nil {
			return 0, err
		}
		path := prefix + change.Scope + "/" + change.Key
		if seen[path] {
			return 0, fmt.Errorf("duplicate update for %s/%s", change.Scope, change.Key)
		}
		seen[path] = true
		if change.Value == nil {
			txn.Delete(path)
		} else {
			txn.Put(path, *change.Value)
		}
	}
	return txn.Put(revisionKey, "").CommitRevision(ctx)
}

func (m *Manager) Dump(ctx context.Context) (Snapshot, error) {
	snapshot, _, err := m.DumpWithRevision(ctx)
	return snapshot, err
}

func (m *Manager) DumpWithRevision(ctx context.Context) (Snapshot, int64, error) {
	entries, revision, err := m.client.GetPrefixSnapshot(ctx, prefix)
	if err != nil {
		return Snapshot{}, 0, err
	}
	values := make(map[string]string, len(entries))
	var rev int64
	for _, entry := range entries {
		if entry.Key == revisionKey {
			rev = entry.ModRevision
			continue
		}
		if entry.ModRevision > rev {
			rev = entry.ModRevision
		}
		values[strings.TrimPrefix(entry.Key, prefix)] = entry.Value
	}
	return Snapshot{Revision: rev, Values: values}, revision, nil
}

func (snapshot Snapshot) Effective(instance string) (Snapshot, error) {
	daemon, _, _ := strings.Cut(instance, ".")
	if !validInstance(instance) {
		return Snapshot{}, fmt.Errorf("invalid daemon instance %q", instance)
	}
	effective := Snapshot{Revision: snapshot.Revision, Values: make(map[string]string)}
	for _, field := range schema {
		rule, ok := field.Daemons[daemon]
		if !ok || field.Mutability == "bootstrap" {
			continue
		}
		value := rule.Default
		for _, scope := range []string{"global", daemon, instance} {
			if override, ok := snapshot.Values[scope+"/"+field.Name]; ok {
				if err := validate(Change{Scope: scope, Key: field.Name, Value: &override}); err != nil {
					return Snapshot{}, err
				}
				value = override
			}
		}
		effective.Values[field.Name] = value
	}
	return effective, nil
}

const statusPrefix = "/config/status/"

func validInstance(instance string) bool {
	_, id, _ := strings.Cut(instance, ".")
	return id != "" && scopePattern.MatchString(instance)
}

func (m *Manager) Report(ctx context.Context, report msg.ConfigInstanceStatus) error {
	if !validInstance(report.Instance) || report.ReceivedRevision < 0 ||
		report.AppliedRevision < -1 || report.AppliedRevision > report.ReceivedRevision {
		return fmt.Errorf("invalid instance configuration status")
	}
	key := statusPrefix + report.Instance
	value, err := m.client.Get(ctx, key)
	if err != nil && err != metadata.ErrorKeyNotFound {
		return err
	}
	if err == nil {
		var previous msg.ConfigInstanceStatus
		if err := json.Unmarshal([]byte(value), &previous); err != nil {
			return err
		}
		previous.ReportedUnix = report.ReportedUnix
		if proto.Equal(&previous, &report) {
			return nil
		}
	}
	report.ReportedUnix = time.Now().Unix()
	data, err := json.Marshal(&report)
	if err != nil {
		return err
	}
	return m.client.Put(ctx, key, string(data))
}

func (m *Manager) Status(ctx context.Context, instance string) ([]*msg.ConfigInstanceStatus, error) {
	var entries []metadata.KeyValue
	var err error
	if instance == "" {
		entries, err = m.client.GetWithPrefix(ctx, statusPrefix)
	} else if !validInstance(instance) {
		return nil, fmt.Errorf("invalid daemon instance %q", instance)
	} else {
		var value string
		value, err = m.client.Get(ctx, statusPrefix+instance)
		if err == nil {
			entries = append(entries, metadata.KeyValue{Value: value})
		}
	}
	if err != nil {
		return nil, err
	}
	result := make([]*msg.ConfigInstanceStatus, 0, len(entries))
	for _, entry := range entries {
		var report msg.ConfigInstanceStatus
		if err := json.Unmarshal([]byte(entry.Value), &report); err != nil {
			return nil, fmt.Errorf("decode instance configuration status: %w", err)
		}
		result = append(result, &report)
	}
	return result, nil
}
