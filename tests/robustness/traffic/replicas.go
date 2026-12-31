package main

import (
	"fmt"
	"io"
	"strings"

	omnistore "omnistorage/sdk/go"
	"omnistorage/tests/robustness/history"
	"omnistorage/tests/robustness/immutable/model"
	mutablemodel "omnistorage/tests/robustness/mutable/model"
)

type replicaExpectation struct {
	Dataset      string
	Ref          omnistore.NativeChunkRef
	Size         uint32
	SHA256       string
	Deleted      bool
	MayBeDeleted bool
}

func immutableReplicaManifest(pool uint64, datasets [][2]string) ([]replicaExpectation, error) {
	return immutableReplicaManifestOps(pool, datasets, nil)
}

func immutableReplicaManifestOps(pool uint64, datasets [][2]string, extra map[string][]history.Operation) ([]replicaExpectation, error) {
	var result []replicaExpectation
	process := func(name string, ops []history.Operation) error {
		for _, op := range ops {
			if op.PoolID != pool {
				return fmt.Errorf("%s operation %s belongs to wrong pool %d", name, op.ID, op.PoolID)
			}
		}
		objects, err := model.BuildExpected(ops)
		if err != nil {
			return fmt.Errorf("%s replica manifest: %w", name, err)
		}
		for _, object := range model.SortedExpected(objects) {
			ref, err := nativeRef(history.Operation{PoolID: pool, ObjectID: object.ObjectID})
			if err != nil {
				return err
			}
			result = append(result, replicaExpectation{Dataset: name, Ref: ref, Size: object.Size, SHA256: object.SHA256,
				Deleted: object.Deleted, MayBeDeleted: object.MayBeDeleted})
		}
		return nil
	}
	for _, dataset := range datasets {
		ops, err := history.ReadHistory(dataset[1])
		if err != nil {
			return nil, err
		}
		if err := process(dataset[0], ops); err != nil {
			return nil, err
		}
	}
	for _, name := range []string{"delete-target", "delete"} {
		if ops, ok := extra[name]; ok {
			if err := process(name, ops); err != nil {
				return nil, err
			}
		}
	}
	return result, nil
}

func writeMutableReplicaManifest(output io.Writer, pool uint64, baseline, active, recovery string) error {
	seen := make(map[string]bool)
	var manifest strings.Builder
	for _, dataset := range [][2]string{{"baseline", baseline}, {"active", active}, {"recovery", recovery}} {
		ops, err := history.ReadHistory(dataset[1])
		if err != nil {
			return fmt.Errorf("%s replica manifest: %w", dataset[0], err)
		}
		for _, op := range ops {
			if op.PoolID != pool || !strings.HasPrefix(op.ObjectID, "robustness/"+dataset[0]+"-") || strings.ContainsAny(op.ObjectID, " \t\r\n") {
				return fmt.Errorf("%s has invalid replica object identity %q in pool %d", dataset[0], op.ObjectID, op.PoolID)
			}
		}
		objects, err := mutablemodel.BuildExpected(ops)
		if err != nil {
			return fmt.Errorf("%s replica manifest: %w", dataset[0], err)
		}
		confirmed := 0
		for _, object := range mutablemodel.SortedExpected(objects) {
			if seen[object.ObjectID] {
				return fmt.Errorf("overlapping replica dataset object %q", object.ObjectID)
			}
			seen[object.ObjectID] = true
			if object.MayBeAbsent || len(object.Candidates) != 1 {
				if dataset[0] == "baseline" {
					return fmt.Errorf("no exact baseline expectation for %s", object.ObjectID)
				}
				continue
			}
			for digest, size := range object.Candidates {
				fmt.Fprintf(&manifest, "%s\t%d\t%s\n", object.ObjectID, size, digest)
			}
			confirmed++
		}
		if confirmed == 0 {
			return fmt.Errorf("%s has no exact Mutable replica expectations", dataset[0])
		}
	}
	_, err := io.WriteString(output, manifest.String())
	return err
}
