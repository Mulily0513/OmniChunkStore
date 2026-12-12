package omnistore

import (
	"fmt"
	"sort"

	datapb "omnistorage/sdk/go/internal/protocol/chunkserverpb"
)

func mergeListPages(pages []*datapb.ListReply, marker string, limit uint32) ([]*datapb.ListEntry, string, error) {
	entries := make([]*datapb.ListEntry, 0)
	seen := make(map[string]struct{})
	anyMore := false
	for _, page := range pages {
		anyMore = anyMore || page.GetHasMore()
		for _, entry := range page.GetEntries() {
			object := string(entry.GetObjectName())
			if _, ok := seen[object]; ok {
				continue
			}
			seen[object] = struct{}{}
			entries = append(entries, entry)
		}
	}
	sort.Slice(entries, func(left, right int) bool {
		return string(entries[left].GetObjectName()) < string(entries[right].GetObjectName())
	})
	if uint64(len(entries)) > uint64(limit) {
		entries = entries[:limit]
		anyMore = true
	}
	if !anyMore {
		return entries, "", nil
	}
	if len(entries) == 0 {
		return nil, "", fmt.Errorf("list returned more data without advancing the marker")
	}
	next := string(entries[len(entries)-1].GetObjectName())
	if next <= marker {
		return nil, "", fmt.Errorf("list marker did not advance: %q", next)
	}
	return entries, next, nil
}
