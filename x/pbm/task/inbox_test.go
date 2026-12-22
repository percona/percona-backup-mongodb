package task

import (
	"context"
	"encoding/json"
	"reflect"
	"testing"

	clientv3 "go.etcd.io/etcd/client/v3"
	"go.uber.org/zap"

	"github.com/percona/percona-backup-mongodb/x/pbm/errors"
)

func TestHandle(t *testing.T) {
	t.Run("dispatch cases", func(t *testing.T) {
		tests := []struct {
			name        string
			value       string
			wantBackup  []runCall
			wantRestore []runCall
		}{
			{
				name:  "backup item runs backup only",
				value: `{"type":"backup","task":"bcp1","group_size":3,"leader":true,"options":{"k":"v"}}`,
				wantBackup: []runCall{
					{name: "bcp1", groupSize: 3, isLeader: true, opts: `{"k":"v"}`},
				},
			},
			{
				name:  "restore item runs restore only",
				value: `{"type":"restore","task":"rst1","group_size":9,"leader":true,"options":{"k":"v"}}`,
				wantRestore: []runCall{
					{name: "rst1", groupSize: 9, isLeader: true, opts: `{"k":"v"}`},
				},
			},
			{
				name:  "non-leader item without options",
				value: `{"type":"restore","task":"rst1","group_size":9,"leader":false}`,
				wantRestore: []runCall{
					{name: "rst1", groupSize: 9},
				},
			},
			{
				name:  "unknown type runs nothing",
				value: `{"type":"unknown","task":"t1","group_size":1}`,
			},
			{
				name:  "malformed item runs nothing",
				value: `{"type":"backup"`,
			},
		}

		for _, tc := range tests {
			t.Run(tc.name, func(t *testing.T) {
				bcp, rst := &mockRunner{}, &mockRunner{}
				inbox := newTestInbox(bcp, rst)

				inbox.handle(t.Context(), []byte(tc.value), clientv3.NoLease)

				checkCalls(t, "backup", bcp.calls, tc.wantBackup)
				checkCalls(t, "restore", rst.calls, tc.wantRestore)
			})
		}
	})

	t.Run("next item runs after a failed one", func(t *testing.T) {
		for _, typ := range []TaskType{TaskBackup, TaskRestore} {
			t.Run(string(typ), func(t *testing.T) {
				failing := &mockRunner{err: errors.New("run failed")}
				inbox := newTestInbox(failing, failing)

				for _, name := range []string{"first", "second"} {
					item, err := json.Marshal(InboxItem{Type: typ, Task: name, GroupSize: 1})
					if err != nil {
						t.Fatalf("marshal item: %v", err)
					}
					inbox.handle(t.Context(), item, clientv3.NoLease)
				}

				checkCalls(t, string(typ), failing.calls, []runCall{
					{name: "first", groupSize: 1},
					{name: "second", groupSize: 1},
				})
			})
		}
	})
}

// runCall is the arguments of a single Run call.
type runCall struct {
	name      string
	groupSize int
	isLeader  bool
	opts      string
}

// mockRunner records Run calls. It implements both Backuper and Restorer.
type mockRunner struct {
	calls []runCall
	err   error
}

func (m *mockRunner) Run(
	_ context.Context,
	name string,
	groupSize int,
	isLeader bool,
	opts json.RawMessage,
) error {
	m.calls = append(m.calls, runCall{
		name:      name,
		groupSize: groupSize,
		isLeader:  isLeader,
		opts:      string(opts),
	})
	return m.err
}

// newTestInbox creates an inbox without etcd, so items must be handled with
// clientv3.NoLease.
func newTestInbox(backup Backuper, restore Restorer) *Inbox {
	return NewInbox(zap.NewNop(), nil, "rs0-0", backup, restore)
}

func checkCalls(t *testing.T, svc string, got, want []runCall) {
	t.Helper()

	if !reflect.DeepEqual(got, want) {
		t.Errorf("%s calls = %+v, want %+v", svc, got, want)
	}
}
