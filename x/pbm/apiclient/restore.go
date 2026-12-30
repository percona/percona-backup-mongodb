package apiclient

import (
	"context"
	"encoding/json"

	"github.com/percona/percona-backup-mongodb/x/pbm/errors"
	"github.com/percona/percona-backup-mongodb/x/pbm/restore"
	"github.com/percona/percona-backup-mongodb/x/pbm/task"
)

// StartRestore requests a new restore with opts via POST /restore and returns the
// scheduled task. It returns as soon as the restore is delegated to the agents.
func (c *Client) StartRestore(ctx context.Context, opts restore.Options) (*task.Task, error) {
	body, err := json.Marshal(opts)
	if err != nil {
		return nil, errors.Wrap(err, "marshal restore options")
	}

	t := &task.Task{}
	if err := c.post(ctx, "/restore", body, t); err != nil {
		return nil, err
	}
	return t, nil
}
