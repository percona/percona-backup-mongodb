package task

import (
	"context"
	"encoding/json"
	"time"

	clientv3 "go.etcd.io/etcd/client/v3"
	"go.uber.org/zap"

	"github.com/percona/percona-backup-mongodb/x/pbm/errors"
)

var ErrAlreadyExists = errors.New("backup task already exists")

const leaseTTL = 10 * time.Second

// Composer puts cluster-wide tasks together and delegates the work to the
// agents. It is the central-coordination half of an operation:
// - the service owning the operation (e.g. backup) decides exact phases and actions,
// - composer selects the agents by using scheduler,
// - composer makes the cluster aware of it by delegating tasks over etcd.
type Composer struct {
	lg    *zap.Logger
	ccDB  *clientv3.Client
	sched *Scheduler
}

// NewComposer creates a task composer.
// ccDB holds the control state.
func NewComposer(lg *zap.Logger, ccDB *clientv3.Client, scheduler *Scheduler) *Composer {
	return &Composer{
		lg:    lg.Named("composer"),
		ccDB:  ccDB,
		sched: scheduler,
	}
}

// Backup schedules a new backup:
// - picks the agents
// - records the task,
// - and drops an item into every participant's inbox.
// All of it shares a single lease.
// It returns as soon as the work is delegated; the backup itself runs on the
// agents.
// opts are the caller's backup options, composer only carries them over to the agents.
func (c *Composer) Backup(ctx context.Context, name string, opts any) (*Task, error) {
	lg := c.lg.With(zap.String("backup", name))

	rawOpts, err := json.Marshal(opts)
	if err != nil {
		return nil, errors.Wrap(err, "marshal backup options")
	}

	agents, leader, err := c.sched.ResolveAgentsForBackup(ctx)
	if err != nil {
		return nil, errors.Wrap(err, "resolve backup agents")
	}

	t := &Task{
		Name:      name,
		Agents:    agents,
		Leader:    leader,
		GroupSize: len(agents),
		Options:   rawOpts,
	}

	taskDoc, err := json.Marshal(t)
	if err != nil {
		return nil, errors.Wrap(err, "marshal backup task")
	}

	lease, err := c.ccDB.Grant(ctx, int64(leaseTTL.Seconds()))
	if err != nil {
		return nil, errors.Wrap(err, "grant backup task lease")
	}

	ops := make([]clientv3.Op, 0, len(agents)+1)
	ops = append(ops, clientv3.OpPut(backupKey(t.Name), string(taskDoc), clientv3.WithLease(lease.ID)))
	for _, agent := range agents {
		item, err := json.Marshal(InboxItem{
			Type:      TaskBackup,
			Task:      t.Name,
			GroupSize: t.GroupSize,
			IsLeader:  agent == leader,
			Options:   rawOpts,
		})
		if err != nil {
			c.revoke(ctx, lg, lease.ID)
			return nil, errors.Wrapf(err, "marshal item for %s", agent)
		}
		ops = append(ops,
			clientv3.OpPut(inboxKey(agent, t.Name), string(item), clientv3.WithLease(lease.ID)))
	}

	resp, err := c.ccDB.Txn(ctx).
		If(clientv3.Compare(clientv3.Version(backupKey(t.Name)), "=", 0)).
		Then(ops...).
		Commit()
	if err != nil {
		c.revoke(ctx, lg, lease.ID)
		return nil, errors.Wrap(err, "put backup task")
	}
	if !resp.Succeeded {
		c.revoke(ctx, lg, lease.ID)
		return nil, ErrAlreadyExists
	}

	return t, nil
}

// revoke drops a lease whose keys were never written.
func (c *Composer) revoke(ctx context.Context, lg *zap.Logger, id clientv3.LeaseID) {
	if _, err := c.ccDB.Revoke(ctx, id); err != nil {
		lg.Warn("revoke lease", zap.Int64("lease", int64(id)), zap.Error(err))
	}
}

func (c *Composer) Restore(ctx context.Context, name string, opts any) (*Task, error) {
	// todo: add implementation
	return nil, nil
}
