// PBM 2.x package
package restore

import (
	"context"
	"log"
	"os"
	"testing"
	"time"

	tcetcd "github.com/testcontainers/testcontainers-go/modules/etcd"
	clientv3 "go.etcd.io/etcd/client/v3"

	"github.com/percona/percona-backup-mongodb/x/pbm/defs"
	"github.com/percona/percona-backup-mongodb/x/pbm/errors"
)

const etcdImage = "gcr.io/etcd-development/etcd:v3.6.12"

var testEndpoints []string

func TestMain(m *testing.M) {
	ctx := context.Background()

	ctr, err := tcetcd.Run(ctx, etcdImage)
	if err != nil {
		log.Fatalf("start etcd container: %v", err)
	}

	testEndpoints, err = ctr.ClientEndpoints(ctx)
	if err != nil {
		_ = ctr.Terminate(ctx)
		log.Fatalf("get etcd client endpoints: %v", err)
	}

	code := m.Run()

	if err := ctr.Terminate(ctx); err != nil {
		log.Printf("terminate etcd container: %v", err)
	}

	os.Exit(code)
}

func TestInsert(t *testing.T) {
	ctx := context.Background()

	t.Run("creates new document", func(t *testing.T) {
		repo := newTestRepo(t)

		meta := testMeta("2026-04-14T14:07:00Z")
		meta.Backup = "2026-04-13T10:00:00Z"
		if err := repo.Insert(ctx, meta); err != nil {
			t.Fatalf("Insert: %v", err)
		}

		got, err := repo.Get(ctx, "2026-04-14T14:07:00Z")
		if err != nil {
			t.Fatalf("Get: %v", err)
		}
		if got.Name != "2026-04-14T14:07:00Z" {
			t.Errorf("Name = %q, want %q", got.Name, "2026-04-14T14:07:00Z")
		}
		if got.Type != defs.PhysicalBackup {
			t.Errorf("Type = %q, want %q", got.Type, defs.PhysicalBackup)
		}
		if got.Backup != "2026-04-13T10:00:00Z" {
			t.Errorf("Backup = %q, want %q", got.Backup, "2026-04-13T10:00:00Z")
		}
		if got.Status != StatusInProgress {
			t.Errorf("Status = %q, want %q", got.Status, StatusInProgress)
		}
	})

	t.Run("existing name returns ErrAlreadyExists", func(t *testing.T) {
		repo := newTestRepo(t)

		if err := repo.Insert(ctx, testMeta("dup")); err != nil {
			t.Fatalf("first Insert: %v", err)
		}

		err := repo.Insert(ctx, testMeta("dup"))
		if !errors.Is(err, ErrAlreadyExists) {
			t.Fatalf("second Insert: got %v, want ErrAlreadyExists", err)
		}
	})

	t.Run("empty name returns ErrNoName", func(t *testing.T) {
		repo := newTestRepo(t)

		if err := repo.Insert(ctx, testMeta("")); !errors.Is(err, ErrNoName) {
			t.Fatalf("Insert empty name: got %v, want ErrNoName", err)
		}
	})
}

func TestGet(t *testing.T) {
	ctx := context.Background()

	t.Run("missing returns ErrNotFound", func(t *testing.T) {
		repo := newTestRepo(t)

		if _, err := repo.Get(ctx, "ghost"); !errors.Is(err, ErrNotFound) {
			t.Fatalf("Get missing: got %v, want ErrNotFound", err)
		}
	})

	t.Run("empty name returns ErrNoName", func(t *testing.T) {
		repo := newTestRepo(t)

		if _, err := repo.Get(ctx, ""); !errors.Is(err, ErrNoName) {
			t.Fatalf("Get empty name: got %v, want ErrNoName", err)
		}
	})
}

func TestGetAll(t *testing.T) {
	ctx := context.Background()

	t.Run("empty store returns empty slice", func(t *testing.T) {
		repo := newTestRepo(t)

		all, err := repo.GetAll(ctx)
		if err != nil {
			t.Fatalf("GetAll: %v", err)
		}
		if all == nil {
			t.Fatalf("GetAll: got nil, want empty slice")
		}
		if len(all) != 0 {
			t.Fatalf("GetAll: got %d restores, want 0", len(all))
		}
	})

	t.Run("returns all ordered by name", func(t *testing.T) {
		repo := newTestRepo(t)

		// Insert out of order; names are timestamps and GetAll must return
		// them in ascending (chronological) order.
		for _, name := range []string{
			"2026-04-14T14:07:00Z",
			"2026-04-12T09:00:00Z",
			"2026-04-13T22:30:00Z",
		} {
			if err := repo.Insert(ctx, testMeta(name)); err != nil {
				t.Fatalf("Insert %q: %v", name, err)
			}
		}

		all, err := repo.GetAll(ctx)
		if err != nil {
			t.Fatalf("GetAll: %v", err)
		}

		got := make([]string, len(all))
		for i, meta := range all {
			got[i] = meta.Name
		}
		want := []string{
			"2026-04-12T09:00:00Z",
			"2026-04-13T22:30:00Z",
			"2026-04-14T14:07:00Z",
		}
		if len(got) != len(want) {
			t.Fatalf("GetAll: got %v, want %v", got, want)
		}
		for i := range want {
			if got[i] != want[i] {
				t.Fatalf("GetAll order: got %v, want %v", got, want)
			}
		}
	})

	t.Run("returns the stored fields", func(t *testing.T) {
		repo := newTestRepo(t)

		meta := testMeta("rst")
		meta.Backup = "bcp"
		if err := repo.Insert(ctx, meta); err != nil {
			t.Fatalf("Insert: %v", err)
		}
		if err := repo.UpdateRSMeta(ctx, "rst", &RestoreReplset{
			Name:   "rs0",
			Status: StatusDone,
		}); err != nil {
			t.Fatalf("UpdateRSMeta: %v", err)
		}

		all, err := repo.GetAll(ctx)
		if err != nil {
			t.Fatalf("GetAll: %v", err)
		}
		if len(all) != 1 {
			t.Fatalf("GetAll: got %d restores, want 1", len(all))
		}
		if all[0].Backup != "bcp" {
			t.Errorf("Backup = %q, want %q", all[0].Backup, "bcp")
		}
		if len(all[0].Replsets) != 1 || all[0].Replsets[0].Status != StatusDone {
			t.Errorf("Replsets = %+v, want a single done rs0", all[0].Replsets)
		}
	})
}

func TestModify(t *testing.T) {
	ctx := context.Background()

	t.Run("applies fn and stores the result", func(t *testing.T) {
		repo := newTestRepo(t)

		if err := repo.Insert(ctx, testMeta("rst")); err != nil {
			t.Fatalf("Insert: %v", err)
		}

		out, err := repo.modify(ctx, "rst", func(m *RestoreMeta) error {
			m.Status = StatusError
			m.Error = "boom"
			return nil
		})
		if err != nil {
			t.Fatalf("modify: %v", err)
		}
		if out.Error != "boom" {
			t.Errorf("returned Error = %q, want %q", out.Error, "boom")
		}

		got, err := repo.Get(ctx, "rst")
		if err != nil {
			t.Fatalf("Get: %v", err)
		}
		if got.Status != StatusError {
			t.Errorf("Status = %q, want %q", got.Status, StatusError)
		}
		if got.Error != "boom" {
			t.Errorf("Error = %q, want %q", got.Error, "boom")
		}
	})

	t.Run("retries after a concurrent write", func(t *testing.T) {
		cli := newEtcdClient(t)
		repo := New(cli)

		if err := repo.Insert(ctx, testMeta("rst")); err != nil {
			t.Fatalf("Insert: %v", err)
		}

		// The first attempt races with a writer that bumps the revision
		// between the read and the write, so modify must re-read and
		// re-apply instead of clobbering it.
		calls := 0
		out, err := repo.modify(ctx, "rst", func(m *RestoreMeta) error {
			calls++
			if calls == 1 {
				concurrentWrite(t, cli, "rst", func(m *RestoreMeta) {
					m.PITR = 42
				})
			}
			m.Error = "boom"
			return nil
		})
		if err != nil {
			t.Fatalf("modify: %v", err)
		}
		if calls != 2 {
			t.Errorf("fn called %d times, want 2", calls)
		}
		if out.PITR != 42 {
			t.Errorf("PITR = %d, want 42: the retry must build on the concurrent write", out.PITR)
		}

		got, err := repo.Get(ctx, "rst")
		if err != nil {
			t.Fatalf("Get: %v", err)
		}
		if got.PITR != 42 || got.Error != "boom" {
			t.Errorf("stored meta = (%d, %q), want (42, %q)", got.PITR, got.Error, "boom")
		}
	})

	t.Run("gives up after maxModifyAttempts", func(t *testing.T) {
		cli := newEtcdClient(t)
		repo := New(cli)

		if err := repo.Insert(ctx, testMeta("rst")); err != nil {
			t.Fatalf("Insert: %v", err)
		}

		calls := 0
		_, err := repo.modify(ctx, "rst", func(m *RestoreMeta) error {
			calls++
			concurrentWrite(t, cli, "rst", func(m *RestoreMeta) {
				m.PITR++
			})
			m.Error = "boom"
			return nil
		})
		if !errors.Is(err, ErrConflict) {
			t.Fatalf("modify: got %v, want ErrConflict", err)
		}
		if calls != maxModifyAttempts {
			t.Errorf("fn called %d times, want %d", calls, maxModifyAttempts)
		}

		got, err := repo.Get(ctx, "rst")
		if err != nil {
			t.Fatalf("Get: %v", err)
		}
		if got.Error != "" {
			t.Errorf("Error = %q, want empty: a modify that gave up must not write", got.Error)
		}
	})

	t.Run("fn error aborts and is returned", func(t *testing.T) {
		repo := newTestRepo(t)

		if err := repo.Insert(ctx, testMeta("rst")); err != nil {
			t.Fatalf("Insert: %v", err)
		}

		errBoom := errors.New("boom")
		_, err := repo.modify(ctx, "rst", func(m *RestoreMeta) error {
			m.Error = "written?"
			return errBoom
		})
		if !errors.Is(err, errBoom) {
			t.Fatalf("modify: got %v, want errBoom", err)
		}

		got, err := repo.Get(ctx, "rst")
		if err != nil {
			t.Fatalf("Get: %v", err)
		}
		if got.Error != "" {
			t.Errorf("Error = %q, want empty: an aborted modify must not write", got.Error)
		}
	})

	t.Run("document deleted returns ErrNotFound", func(t *testing.T) {
		cli := newEtcdClient(t)
		repo := New(cli)

		if err := repo.Insert(ctx, testMeta("rst")); err != nil {
			t.Fatalf("Insert: %v", err)
		}

		_, err := repo.modify(ctx, "rst", func(m *RestoreMeta) error {
			if _, err := cli.Delete(ctx, key("rst")); err != nil {
				t.Fatalf("concurrent delete: %v", err)
			}
			m.Error = "boom"
			return nil
		})
		if !errors.Is(err, ErrNotFound) {
			t.Fatalf("modify: got %v, want ErrNotFound", err)
		}
	})

	t.Run("missing returns ErrNotFound", func(t *testing.T) {
		repo := newTestRepo(t)

		_, err := repo.modify(ctx, "ghost", func(m *RestoreMeta) error { return nil })
		if !errors.Is(err, ErrNotFound) {
			t.Fatalf("modify missing: got %v, want ErrNotFound", err)
		}
	})

	t.Run("empty name returns ErrNoName", func(t *testing.T) {
		repo := newTestRepo(t)

		_, err := repo.modify(ctx, "", func(m *RestoreMeta) error { return nil })
		if !errors.Is(err, ErrNoName) {
			t.Fatalf("modify empty name: got %v, want ErrNoName", err)
		}
	})
}

func TestUpdateRSMeta(t *testing.T) {
	ctx := context.Background()

	t.Run("adds a section that is not there yet", func(t *testing.T) {
		repo := newTestRepo(t)

		if err := repo.Insert(ctx, testMeta("rst")); err != nil {
			t.Fatalf("Insert: %v", err)
		}

		rs := &RestoreReplset{
			Name:   "rs0",
			Nodes:  []RestoreNode{{Name: "rs0-1", Status: StatusInProgress}},
			Status: StatusInProgress,
		}
		if err := repo.UpdateRSMeta(ctx, "rst", rs); err != nil {
			t.Fatalf("UpdateRSMeta: %v", err)
		}

		got, err := repo.Get(ctx, "rst")
		if err != nil {
			t.Fatalf("Get: %v", err)
		}
		if len(got.Replsets) != 1 {
			t.Fatalf("got %d replsets, want 1", len(got.Replsets))
		}
		if got.Replsets[0].Name != "rs0" {
			t.Errorf("Name = %q, want %q", got.Replsets[0].Name, "rs0")
		}
		if len(got.Replsets[0].Nodes) != 1 || got.Replsets[0].Nodes[0].Name != "rs0-1" {
			t.Errorf("Nodes = %+v, want a single rs0-1 node", got.Replsets[0].Nodes)
		}
		if got.Replsets[0].Status != StatusInProgress {
			t.Errorf("Status = %q, want %q", got.Replsets[0].Status, StatusInProgress)
		}
	})

	t.Run("replaces the section of the same name", func(t *testing.T) {
		repo := newTestRepo(t)

		if err := repo.Insert(ctx, testMeta("rst")); err != nil {
			t.Fatalf("Insert: %v", err)
		}
		if err := repo.UpdateRSMeta(ctx, "rst", &RestoreReplset{
			Name:   "rs0",
			Status: StatusInProgress,
		}); err != nil {
			t.Fatalf("first UpdateRSMeta: %v", err)
		}

		if err := repo.UpdateRSMeta(ctx, "rst", &RestoreReplset{
			Name:            "rs0",
			CommittedTxnSet: true,
			Status:          StatusDone,
		}); err != nil {
			t.Fatalf("second UpdateRSMeta: %v", err)
		}

		got, err := repo.Get(ctx, "rst")
		if err != nil {
			t.Fatalf("Get: %v", err)
		}
		if len(got.Replsets) != 1 {
			t.Fatalf("got %d replsets, want 1", len(got.Replsets))
		}
		if got.Replsets[0].Status != StatusDone {
			t.Errorf("Status = %q, want %q", got.Replsets[0].Status, StatusDone)
		}
		if !got.Replsets[0].CommittedTxnSet {
			t.Errorf("CommittedTxnSet = false, want true")
		}
	})

	t.Run("leaves other sections and top-level fields alone", func(t *testing.T) {
		repo := newTestRepo(t)

		meta := testMeta("rst")
		meta.Backup = "bcp"
		meta.StartTime = 100
		if err := repo.Insert(ctx, meta); err != nil {
			t.Fatalf("Insert: %v", err)
		}
		for _, name := range []string{"rs0", "rs1"} {
			if err := repo.UpdateRSMeta(ctx, "rst", &RestoreReplset{
				Name:   name,
				Status: StatusInProgress,
			}); err != nil {
				t.Fatalf("UpdateRSMeta %s: %v", name, err)
			}
		}

		if err := repo.UpdateRSMeta(ctx, "rst", &RestoreReplset{
			Name:   "rs1",
			Status: StatusDone,
		}); err != nil {
			t.Fatalf("UpdateRSMeta rs1: %v", err)
		}

		got, err := repo.Get(ctx, "rst")
		if err != nil {
			t.Fatalf("Get: %v", err)
		}
		if len(got.Replsets) != 2 {
			t.Fatalf("got %d replsets, want 2", len(got.Replsets))
		}
		if got.Replsets[0].Name != "rs0" || got.Replsets[0].Status != StatusInProgress {
			t.Errorf("rs0 = (%q, %q), want (%q, %q)",
				got.Replsets[0].Name, got.Replsets[0].Status, "rs0", StatusInProgress)
		}
		if got.Replsets[1].Name != "rs1" || got.Replsets[1].Status != StatusDone {
			t.Errorf("rs1 = (%q, %q), want (%q, %q)",
				got.Replsets[1].Name, got.Replsets[1].Status, "rs1", StatusDone)
		}
		if got.Backup != "bcp" {
			t.Errorf("Backup = %q, want %q", got.Backup, "bcp")
		}
		if got.StartTime != 100 {
			t.Errorf("StartTime = %d, want 100", got.StartTime)
		}
		if got.Status != StatusInProgress {
			t.Errorf("top-level Status = %q, want %q", got.Status, StatusInProgress)
		}
	})

	t.Run("survives a concurrent write to another section", func(t *testing.T) {
		cli := newEtcdClient(t)
		repo := New(cli)

		if err := repo.Insert(ctx, testMeta("rst")); err != nil {
			t.Fatalf("Insert: %v", err)
		}

		// rs1 lands between rs0's read and write, so rs0 retries and both
		// sections end up stored.
		concurrent := false
		_, err := repo.modify(ctx, "rst", func(m *RestoreMeta) error {
			if !concurrent {
				concurrent = true
				if err := repo.UpdateRSMeta(ctx, "rst", &RestoreReplset{Name: "rs1"}); err != nil {
					t.Fatalf("concurrent UpdateRSMeta: %v", err)
				}
			}
			m.Replsets = append(m.Replsets, RestoreReplset{Name: "rs0"})
			return nil
		})
		if err != nil {
			t.Fatalf("modify: %v", err)
		}

		got, err := repo.Get(ctx, "rst")
		if err != nil {
			t.Fatalf("Get: %v", err)
		}
		if len(got.Replsets) != 2 {
			t.Fatalf("got %d replsets, want 2: a concurrent section was lost", len(got.Replsets))
		}
	})

	t.Run("missing restore returns ErrNotFound", func(t *testing.T) {
		repo := newTestRepo(t)

		err := repo.UpdateRSMeta(ctx, "ghost", &RestoreReplset{Name: "rs0"})
		if !errors.Is(err, ErrNotFound) {
			t.Fatalf("UpdateRSMeta: got %v, want ErrNotFound", err)
		}
	})

	t.Run("empty restore name returns ErrNoName", func(t *testing.T) {
		repo := newTestRepo(t)

		err := repo.UpdateRSMeta(ctx, "", &RestoreReplset{Name: "rs0"})
		if !errors.Is(err, ErrNoName) {
			t.Fatalf("UpdateRSMeta: got %v, want ErrNoName", err)
		}
	})

	t.Run("nil replset returns ErrNoRSName", func(t *testing.T) {
		repo := newTestRepo(t)

		if err := repo.Insert(ctx, testMeta("rst")); err != nil {
			t.Fatalf("Insert: %v", err)
		}

		err := repo.UpdateRSMeta(ctx, "rst", nil)
		if !errors.Is(err, ErrNoRSName) {
			t.Fatalf("UpdateRSMeta: got %v, want ErrNoRSName", err)
		}
	})

	t.Run("empty replset name returns ErrNoRSName", func(t *testing.T) {
		repo := newTestRepo(t)

		if err := repo.Insert(ctx, testMeta("rst")); err != nil {
			t.Fatalf("Insert: %v", err)
		}

		err := repo.UpdateRSMeta(ctx, "rst", &RestoreReplset{})
		if !errors.Is(err, ErrNoRSName) {
			t.Fatalf("UpdateRSMeta: got %v, want ErrNoRSName", err)
		}

		got, err := repo.Get(ctx, "rst")
		if err != nil {
			t.Fatalf("Get: %v", err)
		}
		if len(got.Replsets) != 0 {
			t.Errorf("got %d replsets, want 0", len(got.Replsets))
		}
	})
}

func TestSetFinishedStatus(t *testing.T) {
	ctx := context.Background()

	t.Run("records the finish time and marks the restore done", func(t *testing.T) {
		repo := newTestRepo(t)

		if err := repo.Insert(ctx, testMeta("rst")); err != nil {
			t.Fatalf("Insert: %v", err)
		}

		if err := repo.SetFinishedStatus(ctx, "rst", 1234, nil); err != nil {
			t.Fatalf("SetFinishedStatus: %v", err)
		}

		got, err := repo.Get(ctx, "rst")
		if err != nil {
			t.Fatalf("Get: %v", err)
		}
		if got.FinishTime != 1234 {
			t.Errorf("FinishTime = %d, want 1234", got.FinishTime)
		}
		if got.Status != StatusDone {
			t.Errorf("Status = %q, want %q", got.Status, StatusDone)
		}
	})

	t.Run("leaves the replset sections alone", func(t *testing.T) {
		repo := newTestRepo(t)

		if err := repo.Insert(ctx, testMeta("rst")); err != nil {
			t.Fatalf("Insert: %v", err)
		}
		if err := repo.UpdateRSMeta(ctx, "rst", &RestoreReplset{
			Name:   "rs0",
			Status: StatusInProgress,
		}); err != nil {
			t.Fatalf("UpdateRSMeta: %v", err)
		}

		if err := repo.SetFinishedStatus(ctx, "rst", 1234, nil); err != nil {
			t.Fatalf("SetFinishedStatus: %v", err)
		}

		got, err := repo.Get(ctx, "rst")
		if err != nil {
			t.Fatalf("Get: %v", err)
		}
		if len(got.Replsets) != 1 {
			t.Fatalf("got %d replsets, want 1", len(got.Replsets))
		}
		if got.Replsets[0].Status != StatusInProgress {
			t.Errorf("rs0 Status = %q, want %q", got.Replsets[0].Status, StatusInProgress)
		}
	})

	t.Run("reports an unknown restore", func(t *testing.T) {
		repo := newTestRepo(t)

		err := repo.SetFinishedStatus(ctx, "ghost", 1234, nil)
		if !errors.Is(err, ErrNotFound) {
			t.Errorf("err = %v, want %v", err, ErrNotFound)
		}
	})

	t.Run("only incomplete replsets are marked", func(t *testing.T) {
		repo := newTestRepo(t)
		if err := repo.Insert(t.Context(), testMeta("rst")); err != nil {
			t.Fatalf("Insert: %v", err)
		}
		// rs0 is restored, a node of rs1 died, a node of rs2 failed and saved its error
		for _, rs := range []*RestoreReplset{
			{
				Name:   "rs0",
				Status: StatusDone,
				Nodes:  []RestoreNode{{Name: "rs0-1", Status: StatusDone}, {Name: "rs0-2", Status: StatusDone}},
			},
			{
				Name:   "rs1",
				Status: StatusDone,
				Nodes:  []RestoreNode{{Name: "rs1-1", Status: StatusDone}, {Name: "rs1-2", Status: StatusInProgress}},
			},
			{
				Name:   "rs2",
				Status: StatusError,
				Error:  "boom",
				Nodes:  []RestoreNode{{Name: "rs2-1", Status: StatusDone}, {Name: "rs2-2", Status: StatusError}},
			},
		} {
			if err := repo.UpdateRSMeta(t.Context(), "rst", rs); err != nil {
				t.Fatalf("UpdateRSMeta %s: %v", rs.Name, err)
			}
		}

		if err := repo.SetFinishedStatus(t.Context(), "rst", 1234, errors.New("2 of 6 agents failed")); err != nil {
			t.Fatalf("SetFinishedStatus: %v", err)
		}

		got, err := repo.Get(t.Context(), "rst")
		if err != nil {
			t.Fatalf("Get: %v", err)
		}
		if got.Status != StatusError || got.Error != "2 of 6 agents failed" {
			t.Errorf("restore status, error = (%q, %q), want (%q, %q)",
				got.Status, got.Error, StatusError, "2 of 6 agents failed")
		}
		if got.FinishTime != 1234 {
			t.Errorf("FinishTime = %d, want 1234", got.FinishTime)
		}
		want := []struct {
			status Status
			err    string
		}{
			{StatusDone, ""},
			{StatusError, "2 of 6 agents failed"},
			{StatusError, "boom"},
		}
		if len(got.Replsets) != len(want) {
			t.Fatalf("got %d replsets, want %d", len(got.Replsets), len(want))
		}
		for i, rs := range got.Replsets {
			if rs.Status != want[i].status || rs.Error != want[i].err {
				t.Errorf("%s status, error = (%q, %q), want (%q, %q)",
					rs.Name, rs.Status, rs.Error, want[i].status, want[i].err)
			}
			if rs.Nodes[0].Status != StatusDone {
				t.Errorf("%s status = %q, want %q", rs.Nodes[0].Name, rs.Nodes[0].Status, StatusDone)
			}
		}
	})
}

func TestSetError(t *testing.T) {
	ctx := context.Background()

	t.Run("records the error, the finish time and the status", func(t *testing.T) {
		repo := newTestRepo(t)

		if err := repo.Insert(ctx, testMeta("rst")); err != nil {
			t.Fatalf("Insert: %v", err)
		}

		before := time.Now().UTC().Unix()
		if err := repo.SetError(ctx, "rst", errors.New("boom")); err != nil {
			t.Fatalf("SetError: %v", err)
		}
		after := time.Now().UTC().Unix()

		got, err := repo.Get(ctx, "rst")
		if err != nil {
			t.Fatalf("Get: %v", err)
		}
		if got.Error != "boom" {
			t.Errorf("Error = %q, want %q", got.Error, "boom")
		}
		if got.Status != StatusError {
			t.Errorf("Status = %q, want %q", got.Status, StatusError)
		}
		if got.FinishTime < before || got.FinishTime > after {
			t.Errorf("FinishTime = %d, want within [%d, %d]", got.FinishTime, before, after)
		}
	})

	t.Run("tolerates a nil cause", func(t *testing.T) {
		repo := newTestRepo(t)

		if err := repo.Insert(ctx, testMeta("rst")); err != nil {
			t.Fatalf("Insert: %v", err)
		}

		if err := repo.SetError(ctx, "rst", nil); err != nil {
			t.Fatalf("SetError: %v", err)
		}

		got, err := repo.Get(ctx, "rst")
		if err != nil {
			t.Fatalf("Get: %v", err)
		}
		if got.Error != "" {
			t.Errorf("Error = %q, want empty", got.Error)
		}
		if got.Status != StatusError {
			t.Errorf("Status = %q, want %q", got.Status, StatusError)
		}
	})

	t.Run("leaves the replset sections alone", func(t *testing.T) {
		repo := newTestRepo(t)

		if err := repo.Insert(ctx, testMeta("rst")); err != nil {
			t.Fatalf("Insert: %v", err)
		}
		if err := repo.UpdateRSMeta(ctx, "rst", &RestoreReplset{
			Name:   "rs0",
			Status: StatusInProgress,
		}); err != nil {
			t.Fatalf("UpdateRSMeta: %v", err)
		}

		if err := repo.SetError(ctx, "rst", errors.New("boom")); err != nil {
			t.Fatalf("SetError: %v", err)
		}

		got, err := repo.Get(ctx, "rst")
		if err != nil {
			t.Fatalf("Get: %v", err)
		}
		if len(got.Replsets) != 1 {
			t.Fatalf("got %d replsets, want 1", len(got.Replsets))
		}
		// only the top-level status carries the failure
		if got.Replsets[0].Status != StatusInProgress {
			t.Errorf("rs0 Status = %q, want %q", got.Replsets[0].Status, StatusInProgress)
		}
		if got.Replsets[0].Error != "" {
			t.Errorf("rs0 Error = %q, want empty", got.Replsets[0].Error)
		}
	})

	t.Run("reports an unknown restore", func(t *testing.T) {
		repo := newTestRepo(t)

		err := repo.SetError(ctx, "ghost", errors.New("boom"))
		if !errors.Is(err, ErrNotFound) {
			t.Errorf("err = %v, want %v", err, ErrNotFound)
		}
	})
}

func TestSetRSError(t *testing.T) {
	ctx := context.Background()

	t.Run("records the error and the status on the section", func(t *testing.T) {
		repo := newTestRepo(t)

		if err := repo.Insert(ctx, testMeta("rst")); err != nil {
			t.Fatalf("Insert: %v", err)
		}
		if err := repo.UpdateRSMeta(ctx, "rst", &RestoreReplset{
			Name:   "rs0",
			Status: StatusInProgress,
		}); err != nil {
			t.Fatalf("UpdateRSMeta: %v", err)
		}

		if err := repo.SetRSError(ctx, "rst", "rs0", errors.New("boom")); err != nil {
			t.Fatalf("SetRSError: %v", err)
		}

		got, err := repo.Get(ctx, "rst")
		if err != nil {
			t.Fatalf("Get: %v", err)
		}
		if len(got.Replsets) != 1 {
			t.Fatalf("got %d replsets, want 1", len(got.Replsets))
		}
		if got.Replsets[0].Error != "boom" {
			t.Errorf("rs0 Error = %q, want %q", got.Replsets[0].Error, "boom")
		}
		if got.Replsets[0].Status != StatusError {
			t.Errorf("rs0 Status = %q, want %q", got.Replsets[0].Status, StatusError)
		}
	})

	t.Run("tolerates a nil cause", func(t *testing.T) {
		repo := newTestRepo(t)

		if err := repo.Insert(ctx, testMeta("rst")); err != nil {
			t.Fatalf("Insert: %v", err)
		}
		if err := repo.UpdateRSMeta(ctx, "rst", &RestoreReplset{
			Name:   "rs0",
			Status: StatusInProgress,
		}); err != nil {
			t.Fatalf("UpdateRSMeta: %v", err)
		}

		if err := repo.SetRSError(ctx, "rst", "rs0", nil); err != nil {
			t.Fatalf("SetRSError: %v", err)
		}

		got, err := repo.Get(ctx, "rst")
		if err != nil {
			t.Fatalf("Get: %v", err)
		}
		if got.Replsets[0].Error != "" {
			t.Errorf("rs0 Error = %q, want empty", got.Replsets[0].Error)
		}
		if got.Replsets[0].Status != StatusError {
			t.Errorf("rs0 Status = %q, want %q", got.Replsets[0].Status, StatusError)
		}
	})

	t.Run("leaves the other sections and the top level alone", func(t *testing.T) {
		repo := newTestRepo(t)

		if err := repo.Insert(ctx, testMeta("rst")); err != nil {
			t.Fatalf("Insert: %v", err)
		}
		for _, name := range []string{"rs0", "rs1"} {
			if err := repo.UpdateRSMeta(ctx, "rst", &RestoreReplset{
				Name:   name,
				Status: StatusInProgress,
			}); err != nil {
				t.Fatalf("UpdateRSMeta %s: %v", name, err)
			}
		}

		if err := repo.SetRSError(ctx, "rst", "rs1", errors.New("boom")); err != nil {
			t.Fatalf("SetRSError: %v", err)
		}

		got, err := repo.Get(ctx, "rst")
		if err != nil {
			t.Fatalf("Get: %v", err)
		}
		if len(got.Replsets) != 2 {
			t.Fatalf("got %d replsets, want 2", len(got.Replsets))
		}
		if got.Replsets[0].Status != StatusInProgress || got.Replsets[0].Error != "" {
			t.Errorf("rs0 = (%q, %q), want (%q, empty)",
				got.Replsets[0].Status, got.Replsets[0].Error, StatusInProgress)
		}
		if got.Replsets[1].Status != StatusError {
			t.Errorf("rs1 Status = %q, want %q", got.Replsets[1].Status, StatusError)
		}
		if got.Status != StatusInProgress || got.Error != "" {
			t.Errorf("top level = (%q, %q), want (%q, empty)",
				got.Status, got.Error, StatusInProgress)
		}
	})

	t.Run("reports an unknown replset", func(t *testing.T) {
		repo := newTestRepo(t)

		if err := repo.Insert(ctx, testMeta("rst")); err != nil {
			t.Fatalf("Insert: %v", err)
		}

		err := repo.SetRSError(ctx, "rst", "rs9", errors.New("boom"))
		if !errors.Is(err, ErrRSNotFound) {
			t.Errorf("err = %v, want %v", err, ErrRSNotFound)
		}
	})

	t.Run("empty replset name returns ErrNoRSName", func(t *testing.T) {
		repo := newTestRepo(t)

		err := repo.SetRSError(ctx, "rst", "", errors.New("boom"))
		if !errors.Is(err, ErrNoRSName) {
			t.Errorf("err = %v, want %v", err, ErrNoRSName)
		}
	})

	t.Run("reports an unknown restore", func(t *testing.T) {
		repo := newTestRepo(t)

		err := repo.SetRSError(ctx, "ghost", "rs0", errors.New("boom"))
		if !errors.Is(err, ErrNotFound) {
			t.Errorf("err = %v, want %v", err, ErrNotFound)
		}
	})
}

func TestSetRSDone(t *testing.T) {
	ctx := context.Background()

	t.Run("keeps the error status", func(t *testing.T) {
		repo := newTestRepo(t)
		insertWithNodes(t, repo, "rst", "rs0", "rs0-1")
		if err := repo.SetRSError(ctx, "rst", "rs0", errors.New("boom")); err != nil {
			t.Fatalf("SetRSError: %v", err)
		}

		if err := repo.SetRSDone(ctx, "rst", "rs0"); err != nil {
			t.Fatalf("SetRSDone: %v", err)
		}

		got, err := repo.Get(ctx, "rst")
		if err != nil {
			t.Fatalf("Get: %v", err)
		}
		if got.Replsets[0].Status != StatusError || got.Replsets[0].Error != "boom" {
			t.Errorf("status, error = (%q, %q), want (%q, %q)",
				got.Replsets[0].Status, got.Replsets[0].Error, StatusError, "boom")
		}
	})

	t.Run("moves the section to done", func(t *testing.T) {
		repo := newTestRepo(t)

		if err := repo.Insert(ctx, testMeta("rst")); err != nil {
			t.Fatalf("Insert: %v", err)
		}
		if err := repo.UpdateRSMeta(ctx, "rst", &RestoreReplset{
			Name:   "rs0",
			Status: StatusInProgress,
		}); err != nil {
			t.Fatalf("UpdateRSMeta: %v", err)
		}

		if err := repo.SetRSDone(ctx, "rst", "rs0"); err != nil {
			t.Fatalf("SetRSDone: %v", err)
		}

		got, err := repo.Get(ctx, "rst")
		if err != nil {
			t.Fatalf("Get: %v", err)
		}
		if len(got.Replsets) != 1 {
			t.Fatalf("got %d replsets, want 1", len(got.Replsets))
		}
		if got.Replsets[0].Status != StatusDone {
			t.Errorf("rs0 Status = %q, want %q", got.Replsets[0].Status, StatusDone)
		}
	})

	t.Run("leaves the other sections and the top level alone", func(t *testing.T) {
		repo := newTestRepo(t)

		if err := repo.Insert(ctx, testMeta("rst")); err != nil {
			t.Fatalf("Insert: %v", err)
		}
		for _, name := range []string{"rs0", "rs1"} {
			if err := repo.UpdateRSMeta(ctx, "rst", &RestoreReplset{
				Name:   name,
				Status: StatusInProgress,
			}); err != nil {
				t.Fatalf("UpdateRSMeta %s: %v", name, err)
			}
		}

		if err := repo.SetRSDone(ctx, "rst", "rs1"); err != nil {
			t.Fatalf("SetRSDone: %v", err)
		}

		got, err := repo.Get(ctx, "rst")
		if err != nil {
			t.Fatalf("Get: %v", err)
		}
		if len(got.Replsets) != 2 {
			t.Fatalf("got %d replsets, want 2", len(got.Replsets))
		}
		if got.Replsets[0].Status != StatusInProgress {
			t.Errorf("rs0 Status = %q, want %q", got.Replsets[0].Status, StatusInProgress)
		}
		if got.Replsets[1].Status != StatusDone {
			t.Errorf("rs1 Status = %q, want %q", got.Replsets[1].Status, StatusDone)
		}
		if got.Status != StatusInProgress {
			t.Errorf("top-level Status = %q, want %q", got.Status, StatusInProgress)
		}
	})

	t.Run("reports an unknown replset", func(t *testing.T) {
		repo := newTestRepo(t)

		if err := repo.Insert(ctx, testMeta("rst")); err != nil {
			t.Fatalf("Insert: %v", err)
		}

		err := repo.SetRSDone(ctx, "rst", "rs9")
		if !errors.Is(err, ErrRSNotFound) {
			t.Errorf("err = %v, want %v", err, ErrRSNotFound)
		}
	})

	t.Run("empty replset name returns ErrNoRSName", func(t *testing.T) {
		repo := newTestRepo(t)

		err := repo.SetRSDone(ctx, "rst", "")
		if !errors.Is(err, ErrNoRSName) {
			t.Errorf("err = %v, want %v", err, ErrNoRSName)
		}
	})

	t.Run("reports an unknown restore", func(t *testing.T) {
		repo := newTestRepo(t)

		err := repo.SetRSDone(ctx, "ghost", "rs0")
		if !errors.Is(err, ErrNotFound) {
			t.Errorf("err = %v, want %v", err, ErrNotFound)
		}
	})
}

func TestUpdateNodeMeta(t *testing.T) {
	ctx := context.Background()

	t.Run("adds a node that is not there yet", func(t *testing.T) {
		repo := newTestRepo(t)
		insertWithRS(t, repo, "rst", "rs0")

		node := &RestoreNode{Name: "rs0-1", Status: StatusInProgress}
		if err := repo.UpdateNodeMeta(ctx, "rst", "rs0", node); err != nil {
			t.Fatalf("UpdateNodeMeta: %v", err)
		}

		got := getNode(t, repo, "rst", "rs0", "rs0-1")
		if got.Status != StatusInProgress {
			t.Errorf("Status = %q, want %q", got.Status, StatusInProgress)
		}
	})

	t.Run("replaces the node of the same name", func(t *testing.T) {
		repo := newTestRepo(t)
		insertWithRS(t, repo, "rst", "rs0")

		if err := repo.UpdateNodeMeta(ctx, "rst", "rs0", &RestoreNode{
			Name:   "rs0-1",
			Status: StatusInProgress,
		}); err != nil {
			t.Fatalf("first UpdateNodeMeta: %v", err)
		}
		if err := repo.UpdateNodeMeta(ctx, "rst", "rs0", &RestoreNode{
			Name:   "rs0-1",
			Status: StatusError,
			Error:  "boom",
		}); err != nil {
			t.Fatalf("second UpdateNodeMeta: %v", err)
		}

		meta, err := repo.Get(ctx, "rst")
		if err != nil {
			t.Fatalf("Get: %v", err)
		}
		if n := len(meta.Replsets[0].Nodes); n != 1 {
			t.Fatalf("got %d nodes, want 1", n)
		}
		got := meta.Replsets[0].Nodes[0]
		if got.Status != StatusError || got.Error != "boom" {
			t.Errorf("node = (%q, %q), want (%q, %q)", got.Status, got.Error, StatusError, "boom")
		}
	})

	t.Run("leaves other nodes, sections and top-level fields alone", func(t *testing.T) {
		repo := newTestRepo(t)
		insertWithRS(t, repo, "rst", "rs0", "rs1")

		for _, n := range []string{"rs0-1", "rs0-2"} {
			if err := repo.UpdateNodeMeta(ctx, "rst", "rs0", &RestoreNode{
				Name:   n,
				Status: StatusInProgress,
			}); err != nil {
				t.Fatalf("UpdateNodeMeta %s: %v", n, err)
			}
		}

		if err := repo.UpdateNodeMeta(ctx, "rst", "rs0", &RestoreNode{
			Name:   "rs0-2",
			Status: StatusDone,
		}); err != nil {
			t.Fatalf("UpdateNodeMeta rs0-2: %v", err)
		}

		meta, err := repo.Get(ctx, "rst")
		if err != nil {
			t.Fatalf("Get: %v", err)
		}
		nodes := meta.Replsets[0].Nodes
		if len(nodes) != 2 {
			t.Fatalf("got %d nodes, want 2", len(nodes))
		}
		if nodes[0].Name != "rs0-1" || nodes[0].Status != StatusInProgress {
			t.Errorf("rs0-1 = (%q, %q), want (%q, %q)",
				nodes[0].Name, nodes[0].Status, "rs0-1", StatusInProgress)
		}
		if nodes[1].Name != "rs0-2" || nodes[1].Status != StatusDone {
			t.Errorf("rs0-2 = (%q, %q), want (%q, %q)",
				nodes[1].Name, nodes[1].Status, "rs0-2", StatusDone)
		}
		if meta.Replsets[0].Status != StatusInProgress {
			t.Errorf("rs0 Status = %q, want %q", meta.Replsets[0].Status, StatusInProgress)
		}
		if len(meta.Replsets[1].Nodes) != 0 {
			t.Errorf("rs1 got %d nodes, want 0", len(meta.Replsets[1].Nodes))
		}
		if meta.Status != StatusInProgress {
			t.Errorf("top-level Status = %q, want %q", meta.Status, StatusInProgress)
		}
	})

	t.Run("survives a concurrent write to another node", func(t *testing.T) {
		cli := newEtcdClient(t)
		repo := New(cli)
		insertWithRS(t, repo, "rst", "rs0")

		// rs0-2 lands while rs0-1 is being written, so rs0-1 retries and
		// both nodes end up stored.
		concurrent := false
		_, err := repo.modify(ctx, "rst", func(m *RestoreMeta) error {
			if !concurrent {
				concurrent = true
				if err := repo.UpdateNodeMeta(ctx, "rst", "rs0", &RestoreNode{Name: "rs0-2"}); err != nil {
					t.Fatalf("concurrent UpdateNodeMeta: %v", err)
				}
			}
			m.Replsets[0].Nodes = append(m.Replsets[0].Nodes, RestoreNode{Name: "rs0-1"})
			return nil
		})
		if err != nil {
			t.Fatalf("modify: %v", err)
		}

		meta, err := repo.Get(ctx, "rst")
		if err != nil {
			t.Fatalf("Get: %v", err)
		}
		if n := len(meta.Replsets[0].Nodes); n != 2 {
			t.Fatalf("got %d nodes, want 2: a concurrent node was lost", n)
		}
	})

	t.Run("reports an unknown replset", func(t *testing.T) {
		repo := newTestRepo(t)
		insertWithRS(t, repo, "rst", "rs0")

		err := repo.UpdateNodeMeta(ctx, "rst", "rs9", &RestoreNode{Name: "rs9-1"})
		if !errors.Is(err, ErrRSNotFound) {
			t.Errorf("err = %v, want %v", err, ErrRSNotFound)
		}
	})

	t.Run("reports an unknown restore", func(t *testing.T) {
		repo := newTestRepo(t)

		err := repo.UpdateNodeMeta(ctx, "ghost", "rs0", &RestoreNode{Name: "rs0-1"})
		if !errors.Is(err, ErrNotFound) {
			t.Errorf("err = %v, want %v", err, ErrNotFound)
		}
	})

	t.Run("empty restore name returns ErrNoName", func(t *testing.T) {
		repo := newTestRepo(t)

		err := repo.UpdateNodeMeta(ctx, "", "rs0", &RestoreNode{Name: "rs0-1"})
		if !errors.Is(err, ErrNoName) {
			t.Errorf("err = %v, want %v", err, ErrNoName)
		}
	})

	t.Run("empty replset name returns ErrNoRSName", func(t *testing.T) {
		repo := newTestRepo(t)

		err := repo.UpdateNodeMeta(ctx, "rst", "", &RestoreNode{Name: "rs0-1"})
		if !errors.Is(err, ErrNoRSName) {
			t.Errorf("err = %v, want %v", err, ErrNoRSName)
		}
	})

	t.Run("nil node returns ErrNoNodeName", func(t *testing.T) {
		repo := newTestRepo(t)

		err := repo.UpdateNodeMeta(ctx, "rst", "rs0", nil)
		if !errors.Is(err, ErrNoNodeName) {
			t.Errorf("err = %v, want %v", err, ErrNoNodeName)
		}
	})

	t.Run("empty node name returns ErrNoNodeName", func(t *testing.T) {
		repo := newTestRepo(t)
		insertWithRS(t, repo, "rst", "rs0")

		err := repo.UpdateNodeMeta(ctx, "rst", "rs0", &RestoreNode{})
		if !errors.Is(err, ErrNoNodeName) {
			t.Errorf("err = %v, want %v", err, ErrNoNodeName)
		}

		meta, err := repo.Get(ctx, "rst")
		if err != nil {
			t.Fatalf("Get: %v", err)
		}
		if n := len(meta.Replsets[0].Nodes); n != 0 {
			t.Errorf("got %d nodes, want 0", n)
		}
	})
}

func TestSetNodeError(t *testing.T) {
	ctx := context.Background()

	t.Run("records the error and the status on the node", func(t *testing.T) {
		repo := newTestRepo(t)
		insertWithNodes(t, repo, "rst", "rs0", "rs0-1")

		if err := repo.SetNodeError(ctx, "rst", "rs0", "rs0-1", errors.New("boom")); err != nil {
			t.Fatalf("SetNodeError: %v", err)
		}

		got := getNode(t, repo, "rst", "rs0", "rs0-1")
		if got.Error != "boom" {
			t.Errorf("Error = %q, want %q", got.Error, "boom")
		}
		if got.Status != StatusError {
			t.Errorf("Status = %q, want %q", got.Status, StatusError)
		}
	})

	t.Run("tolerates a nil cause", func(t *testing.T) {
		repo := newTestRepo(t)
		insertWithNodes(t, repo, "rst", "rs0", "rs0-1")

		if err := repo.SetNodeError(ctx, "rst", "rs0", "rs0-1", nil); err != nil {
			t.Fatalf("SetNodeError: %v", err)
		}

		got := getNode(t, repo, "rst", "rs0", "rs0-1")
		if got.Error != "" {
			t.Errorf("Error = %q, want empty", got.Error)
		}
		if got.Status != StatusError {
			t.Errorf("Status = %q, want %q", got.Status, StatusError)
		}
	})

	t.Run("leaves the other nodes, the section and the top level alone", func(t *testing.T) {
		repo := newTestRepo(t)
		insertWithNodes(t, repo, "rst", "rs0", "rs0-1", "rs0-2")

		if err := repo.SetNodeError(ctx, "rst", "rs0", "rs0-2", errors.New("boom")); err != nil {
			t.Fatalf("SetNodeError: %v", err)
		}

		meta, err := repo.Get(ctx, "rst")
		if err != nil {
			t.Fatalf("Get: %v", err)
		}
		other := meta.Replsets[0].Nodes[0]
		if other.Status != StatusInProgress || other.Error != "" {
			t.Errorf("rs0-1 = (%q, %q), want (%q, empty)", other.Status, other.Error, StatusInProgress)
		}
		if meta.Replsets[0].Status != StatusInProgress || meta.Replsets[0].Error != "" {
			t.Errorf("rs0 = (%q, %q), want (%q, empty)",
				meta.Replsets[0].Status, meta.Replsets[0].Error, StatusInProgress)
		}
		if meta.Status != StatusInProgress || meta.Error != "" {
			t.Errorf("top level = (%q, %q), want (%q, empty)", meta.Status, meta.Error, StatusInProgress)
		}
	})

	t.Run("reports an unknown node", func(t *testing.T) {
		repo := newTestRepo(t)
		insertWithNodes(t, repo, "rst", "rs0", "rs0-1")

		err := repo.SetNodeError(ctx, "rst", "rs0", "rs0-9", errors.New("boom"))
		if !errors.Is(err, ErrNodeNotFound) {
			t.Errorf("err = %v, want %v", err, ErrNodeNotFound)
		}
	})

	t.Run("reports an unknown replset", func(t *testing.T) {
		repo := newTestRepo(t)
		insertWithNodes(t, repo, "rst", "rs0", "rs0-1")

		err := repo.SetNodeError(ctx, "rst", "rs9", "rs0-1", errors.New("boom"))
		if !errors.Is(err, ErrRSNotFound) {
			t.Errorf("err = %v, want %v", err, ErrRSNotFound)
		}
	})

	t.Run("reports an unknown restore", func(t *testing.T) {
		repo := newTestRepo(t)

		err := repo.SetNodeError(ctx, "ghost", "rs0", "rs0-1", errors.New("boom"))
		if !errors.Is(err, ErrNotFound) {
			t.Errorf("err = %v, want %v", err, ErrNotFound)
		}
	})

	t.Run("empty restore name returns ErrNoName", func(t *testing.T) {
		repo := newTestRepo(t)

		err := repo.SetNodeError(ctx, "", "rs0", "rs0-1", errors.New("boom"))
		if !errors.Is(err, ErrNoName) {
			t.Errorf("err = %v, want %v", err, ErrNoName)
		}
	})

	t.Run("empty replset name returns ErrNoRSName", func(t *testing.T) {
		repo := newTestRepo(t)

		err := repo.SetNodeError(ctx, "rst", "", "rs0-1", errors.New("boom"))
		if !errors.Is(err, ErrNoRSName) {
			t.Errorf("err = %v, want %v", err, ErrNoRSName)
		}
	})

	t.Run("empty node name returns ErrNoNodeName", func(t *testing.T) {
		repo := newTestRepo(t)

		err := repo.SetNodeError(ctx, "rst", "rs0", "", errors.New("boom"))
		if !errors.Is(err, ErrNoNodeName) {
			t.Errorf("err = %v, want %v", err, ErrNoNodeName)
		}
	})
}

func TestSetNodeDone(t *testing.T) {
	ctx := context.Background()

	t.Run("moves the node to done", func(t *testing.T) {
		repo := newTestRepo(t)
		insertWithNodes(t, repo, "rst", "rs0", "rs0-1")

		if err := repo.SetNodeDone(ctx, "rst", "rs0", "rs0-1"); err != nil {
			t.Fatalf("SetNodeDone: %v", err)
		}

		got := getNode(t, repo, "rst", "rs0", "rs0-1")
		if got.Status != StatusDone {
			t.Errorf("Status = %q, want %q", got.Status, StatusDone)
		}
	})

	t.Run("leaves the other nodes, the section and the top level alone", func(t *testing.T) {
		repo := newTestRepo(t)
		insertWithNodes(t, repo, "rst", "rs0", "rs0-1", "rs0-2")

		if err := repo.SetNodeDone(ctx, "rst", "rs0", "rs0-2"); err != nil {
			t.Fatalf("SetNodeDone: %v", err)
		}

		meta, err := repo.Get(ctx, "rst")
		if err != nil {
			t.Fatalf("Get: %v", err)
		}
		if s := meta.Replsets[0].Nodes[0].Status; s != StatusInProgress {
			t.Errorf("rs0-1 Status = %q, want %q", s, StatusInProgress)
		}
		if s := meta.Replsets[0].Nodes[1].Status; s != StatusDone {
			t.Errorf("rs0-2 Status = %q, want %q", s, StatusDone)
		}
		if meta.Replsets[0].Status != StatusInProgress {
			t.Errorf("rs0 Status = %q, want %q", meta.Replsets[0].Status, StatusInProgress)
		}
		if meta.Status != StatusInProgress {
			t.Errorf("top-level Status = %q, want %q", meta.Status, StatusInProgress)
		}
	})

	t.Run("reports an unknown node", func(t *testing.T) {
		repo := newTestRepo(t)
		insertWithNodes(t, repo, "rst", "rs0", "rs0-1")

		err := repo.SetNodeDone(ctx, "rst", "rs0", "rs0-9")
		if !errors.Is(err, ErrNodeNotFound) {
			t.Errorf("err = %v, want %v", err, ErrNodeNotFound)
		}
	})

	t.Run("reports an unknown replset", func(t *testing.T) {
		repo := newTestRepo(t)
		insertWithNodes(t, repo, "rst", "rs0", "rs0-1")

		err := repo.SetNodeDone(ctx, "rst", "rs9", "rs0-1")
		if !errors.Is(err, ErrRSNotFound) {
			t.Errorf("err = %v, want %v", err, ErrRSNotFound)
		}
	})

	t.Run("reports an unknown restore", func(t *testing.T) {
		repo := newTestRepo(t)

		err := repo.SetNodeDone(ctx, "ghost", "rs0", "rs0-1")
		if !errors.Is(err, ErrNotFound) {
			t.Errorf("err = %v, want %v", err, ErrNotFound)
		}
	})

	t.Run("empty restore name returns ErrNoName", func(t *testing.T) {
		repo := newTestRepo(t)

		err := repo.SetNodeDone(ctx, "", "rs0", "rs0-1")
		if !errors.Is(err, ErrNoName) {
			t.Errorf("err = %v, want %v", err, ErrNoName)
		}
	})

	t.Run("empty replset name returns ErrNoRSName", func(t *testing.T) {
		repo := newTestRepo(t)

		err := repo.SetNodeDone(ctx, "rst", "", "rs0-1")
		if !errors.Is(err, ErrNoRSName) {
			t.Errorf("err = %v, want %v", err, ErrNoRSName)
		}
	})

	t.Run("empty node name returns ErrNoNodeName", func(t *testing.T) {
		repo := newTestRepo(t)

		err := repo.SetNodeDone(ctx, "rst", "rs0", "")
		if !errors.Is(err, ErrNoNodeName) {
			t.Errorf("err = %v, want %v", err, ErrNoNodeName)
		}
	})
}

// newEtcdClient dials the test etcd and resets the restore keyspace, so each
// test starts from an empty store.
func newEtcdClient(t *testing.T) *clientv3.Client {
	t.Helper()

	cli, err := clientv3.New(clientv3.Config{
		Endpoints:   testEndpoints,
		DialTimeout: 5 * time.Second,
	})
	if err != nil {
		t.Fatalf("dial etcd client: %v", err)
	}
	t.Cleanup(func() { _ = cli.Close() })

	if _, err := cli.Delete(t.Context(), keyPrefix, clientv3.WithPrefix()); err != nil {
		t.Fatalf("reset restore keys: %v", err)
	}

	return cli
}

// newTestRepo builds a repo backed by a fresh etcd keyspace.
func newTestRepo(t *testing.T) *Repo {
	t.Helper()

	return New(newEtcdClient(t))
}

func testMeta(name string) *RestoreMeta {
	return &RestoreMeta{
		Name:   name,
		Type:   defs.PhysicalBackup,
		Status: StatusInProgress,
	}
}

// concurrentWrite rewrites the stored restore metadata through a second repo.
func concurrentWrite(t *testing.T, cli *clientv3.Client, name string, fn func(*RestoreMeta)) {
	t.Helper()

	other := New(cli)

	_, err := other.modify(t.Context(), name, func(m *RestoreMeta) error {
		fn(m)
		return nil
	})
	if err != nil {
		t.Fatalf("concurrent modify: %v", err)
	}
}

// insertWithRS stores a new in-progress restore carrying an empty section for
// each of rsNames.
func insertWithRS(t *testing.T, repo *Repo, name string, rsNames ...string) {
	t.Helper()

	if err := repo.Insert(t.Context(), testMeta(name)); err != nil {
		t.Fatalf("Insert: %v", err)
	}
	for _, rs := range rsNames {
		if err := repo.UpdateRSMeta(t.Context(), name, &RestoreReplset{
			Name:   rs,
			Status: StatusInProgress,
		}); err != nil {
			t.Fatalf("UpdateRSMeta %s: %v", rs, err)
		}
	}
}

// insertWithNodes stores a new in-progress restore with the rsName section
// holding an in-progress entry for each of nodeNames.
func insertWithNodes(t *testing.T, repo *Repo, name, rsName string, nodeNames ...string) {
	t.Helper()

	insertWithRS(t, repo, name, rsName)
	for _, n := range nodeNames {
		if err := repo.UpdateNodeMeta(t.Context(), name, rsName, &RestoreNode{
			Name:   n,
			Status: StatusInProgress,
		}); err != nil {
			t.Fatalf("UpdateNodeMeta %s: %v", n, err)
		}
	}
}

// getNode reads back the nodeName entry of the rsName section.
func getNode(t *testing.T, repo *Repo, name, rsName, nodeName string) RestoreNode {
	t.Helper()

	meta, err := repo.Get(t.Context(), name)
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	for _, rs := range meta.Replsets {
		if rs.Name != rsName {
			continue
		}
		for _, n := range rs.Nodes {
			if n.Name == nodeName {
				return n
			}
		}
	}
	t.Fatalf("node %s/%s not found", rsName, nodeName)

	return RestoreNode{}
}
