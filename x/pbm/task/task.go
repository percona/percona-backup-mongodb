// Package task holds PBM's task state in etcd: the record of a running
// cluster-wide task and the per-agent inboxes through which the composer hands
// work out to the agents.
//
// The key layout is:
//
//	/pbm/tasks/backups/<backup-name>          the cluster-wide backup task
//	/pbm/tasks/inbox/<agent-id>/<backup-name> one agent's inbox item
//	/pbm/tasks/restores/<restore-name>        the cluster-wide restore task
//	/pbm/tasks/inbox/<agent-id>/<restore-name> one agent's inbox item
//
// All keys of a single backup share one lease, which the participating agents
// keep alive while they work. When every agent is gone the lease expires and
// the task leaves no stale trace behind.
package task

import "encoding/json"

const (
	backupsPrefix  = "/pbm/tasks/backups/"
	restoresPrefix = "/pbm/tasks/restores/"
	inboxPrefix    = "/pbm/tasks/inbox/"
)

// Task is the cluster-wide record of a running backup or restore. It is the trace
// the composer leaves in the CC DB so the rest of the cluster can
// tell which task runs and who takes part in it.
type Task struct {
	Name string `json:"name"`
	// Agents are the agents taking part in the backup, one per replica set.
	Agents []string `json:"agents"`
	// Leader is the agent coordinating the backup within the cluster
	Leader    string `json:"leader"`
	GroupSize int    `json:"group_size"`
	// Options is what the backup was started with (service owning the operation defines its shape)
	Options json.RawMessage `json:"options,omitempty"`
}

type TaskType string

const (
	TaskBackup  TaskType = "backup"
	TaskRestore TaskType = "restore"
)

// InboxItem is one agent's copy of the work.
type InboxItem struct {
	Type      TaskType `json:"type"`
	Task      string   `json:"task"`
	GroupSize int      `json:"group_size"`
	IsLeader  bool     `json:"leader"`
	// Options is the task's options, copied verbatim from BackupTask.
	Options json.RawMessage `json:"options,omitempty"`
}

// backupKey resolves the backup name to the task key.
func backupKey(name string) string {
	return backupsPrefix + name
}

// restoreKey resolves the restore name to the task key.
func restoreKey(name string) string {
	return restoresPrefix + name
}

// inboxKey resolves an agent's inbox item for the named backup.
func inboxKey(agentID, backupName string) string {
	return inboxPrefix + agentID + "/" + backupName
}

// agentInboxPrefix is the prefix an agent watches for its own inbox items.
func agentInboxPrefix(agentID string) string {
	return inboxPrefix + agentID + "/"
}
