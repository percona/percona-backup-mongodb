package restore

import (
	"context"
	"encoding/json"
	"math/rand/v2"
	"slices"
	"time"

	clientv3 "go.etcd.io/etcd/client/v3"

	"github.com/percona/percona-backup-mongodb/x/pbm/errors"
)

const keyPrefix = "/pbm/restores/"

var (
	ErrNotFound      = errors.New("restore not found")
	ErrAlreadyExists = errors.New("restore already exists")
	ErrNoName        = errors.New("restore name is empty")
	ErrConflict      = errors.New("restore meta conflict")
	ErrNoRSName      = errors.New("replset name is empty")
	ErrRSNotFound    = errors.New("replset not found in restore")
	ErrNoNodeName    = errors.New("node name is empty")
	ErrNodeNotFound  = errors.New("node not found in replset")
)

const (
	// maxModifyAttempts bounds the read-modify-write loop
	maxModifyAttempts = 10
	// modifyBackoff is the delay before the first retry of a lost race
	modifyBackoff = 5 * time.Millisecond
	// modifyMaxBackoff caps the delay between attempts
	modifyMaxBackoff = 200 * time.Millisecond
)

// Repo is the restores repository.
// It manages restore metadata documents persisted in etcd as part
// of PBM's control-collection state. Each document is stored under
// "/pbm/restores/{name}" with a JSON-encoded RestoreMeta value.
type Repo struct {
	ccDB *clientv3.Client
}

// New creates a restore repository which persists metadata to etcd.
func New(ccDB *clientv3.Client) *Repo {
	return &Repo{
		ccDB: ccDB,
	}
}

// Get returns the restore metadata under the given name.
func (r *Repo) Get(ctx context.Context, name string) (*RestoreMeta, error) {
	if name == "" {
		return nil, ErrNoName
	}

	resp, err := r.ccDB.Get(ctx, key(name))
	if err != nil {
		return nil, errors.Wrap(err, "get restore meta")
	}
	if len(resp.Kvs) == 0 {
		return nil, ErrNotFound
	}

	meta := &RestoreMeta{}
	if err := json.Unmarshal(resp.Kvs[0].Value, meta); err != nil {
		return nil, errors.Wrap(err, "unmarshal restore meta")
	}

	return meta, nil
}

// GetAll returns every stored restore metadata, ordered by name ascending.
// As restore names are timestamps, this yields chronological order.
// It returns an empty slice when no restores exist.
func (r *Repo) GetAll(ctx context.Context) ([]*RestoreMeta, error) {
	resp, err := r.ccDB.Get(ctx, keyPrefix, clientv3.WithPrefix())
	if err != nil {
		return nil, errors.Wrap(err, "get restores")
	}

	out := make([]*RestoreMeta, 0, len(resp.Kvs))
	for _, kv := range resp.Kvs {
		meta := &RestoreMeta{}
		if err := json.Unmarshal(kv.Value, meta); err != nil {
			return nil, errors.Wrapf(err, "unmarshal restore meta %s", string(kv.Key))
		}
		out = append(out, meta)
	}

	return out, nil
}

// Insert stores a new restore metadata document.
// It returns ErrAlreadyExists if a restore with that name is already present.
func (r *Repo) Insert(ctx context.Context, meta *RestoreMeta) error {
	if meta.Name == "" {
		return ErrNoName
	}

	data, err := json.Marshal(meta)
	if err != nil {
		return errors.Wrap(err, "marshal restore")
	}

	k := key(meta.Name)
	resp, err := r.ccDB.Txn(ctx).
		If(clientv3.Compare(clientv3.Version(k), "=", 0)).
		Then(clientv3.OpPut(k, string(data))).
		Commit()
	if err != nil {
		return errors.Wrap(err, "insert restore meta")
	}
	if !resp.Succeeded {
		return ErrAlreadyExists
	}

	return nil
}

// UpdateRSMeta adds or replaces the section of rs.Name in the restore metadata.
// It returns ErrNoRSName when rs is nil or carries no name, as such a section
// could never be addressed again.
func (r *Repo) UpdateRSMeta(ctx context.Context, name string, rs *RestoreReplset) error {
	if rs == nil || rs.Name == "" {
		return ErrNoRSName
	}

	_, err := r.modify(ctx, name, func(meta *RestoreMeta) error {
		for i := range meta.Replsets {
			if meta.Replsets[i].Name == rs.Name {
				meta.Replsets[i] = *rs
				return nil
			}
		}
		meta.Replsets = append(meta.Replsets, *rs)

		return nil
	})

	return err
}

// SetFinishedStatus records when and how the restore ended.
// Without a cause the restore is done. Otherwise the cause is set as the error
// on the restore and on every replica set that has a node which isn't done.
// An error that a replica set already has is kept.
// It returns ErrNotFound if no such restore exists.
func (r *Repo) SetFinishedStatus(ctx context.Context, name string, ts int64, cause error) error {
	_, err := r.modify(ctx, name, func(meta *RestoreMeta) error {
		meta.FinishTime = ts
		if cause == nil {
			meta.Status = StatusDone
			return nil
		}

		meta.Error = cause.Error()
		meta.Status = StatusError
		for i := range meta.Replsets {
			rs := &meta.Replsets[i]
			hasFailed := slices.ContainsFunc(rs.Nodes, func(n RestoreNode) bool {
				return n.Status != StatusDone
			})
			if hasFailed && rs.Status != StatusError {
				rs.Error = cause.Error()
				rs.Status = StatusError
			}
		}

		return nil
	})

	return err
}

// SetError records the error the restore failed with error status.
// It returns ErrNotFound if no such restore exists.
func (r *Repo) SetError(ctx context.Context, name string, cause error) error {
	msg := ""
	if cause != nil {
		msg = cause.Error()
	}

	_, err := r.modify(ctx, name, func(meta *RestoreMeta) error {
		meta.Error = msg
		meta.FinishTime = time.Now().UTC().Unix()
		meta.Status = StatusError
		return nil
	})

	return err
}

// SetRSError sets on the rsName section the error that replset failed with,
// and the error status.
// It returns ErrNotFound if no such restore exists and ErrRSNotFound if RS doesn't exist.
func (r *Repo) SetRSError(ctx context.Context, name, rsName string, cause error) error {
	if rsName == "" {
		return ErrNoRSName
	}

	msg := ""
	if cause != nil {
		msg = cause.Error()
	}

	_, err := r.modify(ctx, name, func(meta *RestoreMeta) error {
		for i := range meta.Replsets {
			if meta.Replsets[i].Name == rsName {
				meta.Replsets[i].Error = msg
				meta.Replsets[i].Status = StatusError
				return nil
			}
		}

		return ErrRSNotFound
	})

	return err
}

// SetRSDone moves the rsName section to the done status.
// The error status is kept, because some other node of the RS has failed.
// It returns ErrNotFound if no such restore exists and ErrRSNotFound if RS doesn't exist.
func (r *Repo) SetRSDone(ctx context.Context, name, rsName string) error {
	if rsName == "" {
		return ErrNoRSName
	}

	_, err := r.modify(ctx, name, func(meta *RestoreMeta) error {
		for i := range meta.Replsets {
			if meta.Replsets[i].Name == rsName {
				if meta.Replsets[i].Status != StatusError {
					meta.Replsets[i].Status = StatusDone
				}
				return nil
			}
		}

		return ErrRSNotFound
	})

	return err
}

// UpdateNodeMeta adds or replaces the node.
func (r *Repo) UpdateNodeMeta(
	ctx context.Context,
	name, rsName string,
	node *RestoreNode,
) error {
	if rsName == "" {
		return ErrNoRSName
	}
	if node == nil || node.Name == "" {
		return ErrNoNodeName
	}

	_, err := r.modify(ctx, name, func(meta *RestoreMeta) error {
		rs, err := findRS(meta, rsName)
		if err != nil {
			return err
		}

		for i := range rs.Nodes {
			if rs.Nodes[i].Name == node.Name {
				rs.Nodes[i] = *node
				return nil
			}
		}
		rs.Nodes = append(rs.Nodes, *node)

		return nil
	})

	return err
}

// SetNodeError sets on the node entry the error status and message.
func (r *Repo) SetNodeError(
	ctx context.Context,
	name, rsName, nodeName string,
	cause error,
) error {
	msg := ""
	if cause != nil {
		msg = cause.Error()
	}

	return r.modifyNode(ctx, name, rsName, nodeName, func(node *RestoreNode) {
		node.Error = msg
		node.Status = StatusError
	})
}

// SetNodeDone moves the node entry to the done status.
func (r *Repo) SetNodeDone(ctx context.Context, name, rsName, nodeName string) error {
	return r.modifyNode(ctx, name, rsName, nodeName, func(node *RestoreNode) {
		node.Status = StatusDone
	})
}

// modifyNode applies fn to the nodeName entry of the rsName section and writes
// the result back.
func (r *Repo) modifyNode(
	ctx context.Context,
	name, rsName, nodeName string,
	fn func(*RestoreNode),
) error {
	if rsName == "" {
		return ErrNoRSName
	}
	if nodeName == "" {
		return ErrNoNodeName
	}

	_, err := r.modify(ctx, name, func(meta *RestoreMeta) error {
		rs, err := findRS(meta, rsName)
		if err != nil {
			return err
		}

		for i := range rs.Nodes {
			if rs.Nodes[i].Name == nodeName {
				fn(&rs.Nodes[i])
				return nil
			}
		}

		return ErrNodeNotFound
	})

	return err
}

// findRS returns the rsName section of meta, to be modified in place.
func findRS(meta *RestoreMeta, rsName string) (*RestoreReplset, error) {
	for i := range meta.Replsets {
		if meta.Replsets[i].Name == rsName {
			return &meta.Replsets[i], nil
		}
	}

	return nil, ErrRSNotFound
}

// modify applies fn to the restore metadata stored under name and writes the
// result back.
// Retrying the read-modify-write when a concurrent writer wins the race.
func (r *Repo) modify(
	ctx context.Context,
	name string,
	fn func(*RestoreMeta) error,
) (*RestoreMeta, error) {
	if name == "" {
		return nil, ErrNoName
	}

	k := key(name)
	for attempt := range maxModifyAttempts {
		if attempt > 0 {
			backoff(attempt)
		}

		resp, err := r.ccDB.Get(ctx, k)
		if err != nil {
			return nil, errors.Wrap(err, "get restore meta")
		}
		if len(resp.Kvs) == 0 {
			return nil, ErrNotFound
		}

		meta := &RestoreMeta{}
		if err := json.Unmarshal(resp.Kvs[0].Value, meta); err != nil {
			return nil, errors.Wrap(err, "unmarshal restore meta")
		}

		if err := fn(meta); err != nil {
			return nil, err
		}

		data, err := json.Marshal(meta)
		if err != nil {
			return nil, errors.Wrap(err, "marshal restore")
		}

		// document must still be at the revision it was read at
		txnResp, err := r.ccDB.Txn(ctx).
			If(clientv3.Compare(clientv3.ModRevision(k), "=", resp.Kvs[0].ModRevision)).
			Then(clientv3.OpPut(k, string(data))).
			Commit()
		if err != nil {
			return nil, errors.Wrap(err, "put restore meta")
		}
		if txnResp.Succeeded {
			return meta, nil
		}
	}

	return nil, ErrConflict
}

// backoff waits before retrying a lost race randomly 5-200ms.
func backoff(attempt int) {
	shift := min(attempt-1, 16)
	d := min(modifyBackoff<<shift, modifyMaxBackoff)

	time.Sleep(rand.N(d))
}

// key resolves the restore name to its etcd key.
func key(name string) string {
	return keyPrefix + name
}
