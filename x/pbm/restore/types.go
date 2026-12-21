// PBM 2.x package
package restore

import (

	// "github.com/mongodb/mongo-tools/common/db"

	"github.com/percona/percona-backup-mongodb/x/pbm/defs"
	"github.com/percona/percona-backup-mongodb/x/pbm/restore/phys"
)

type RestoreMeta struct {
	Name     string            `bson:"name" json:"name"`
	Type     defs.BackupType   `bson:"type" json:"type"`
	Backup   string            `bson:"backup" json:"backup"`
	BcpChain []string          `bson:"bcp_chain" json:"bcp_chain"`
	PITR     int64             `bson:"pitr" json:"pitr"`
	Replsets []RestoreReplset  `bson:"replsets" json:"replsets"`
	Stat     *phys.RestoreStat `bson:"stat,omitempty" json:"stat,omitempty"`

	PBMVersion   string `bson:"pbm_version,omitempty" json:"pbm_version,omitempty"`
	MongoVersion string `bson:"mongo_version,omitempty" json:"mongo_version,omitempty"`
	FCV          string `bson:"fcv" json:"fcv"`

	Status     Status `bson:"status" json:"status"`
	StartTime  int64  `bson:"start_time" json:"start_time"`
	FinishTime int64  `bson:"finish_time" json:"finish_time"`
	Error      string `bson:"error,omitempty" json:"error,omitempty"`
}

type RestoreReplset struct {
	Name  string        `bson:"name" json:"name"`
	Nodes []RestoreNode `bson:"nodes,omitempty" json:"nodes,omitempty"`

	PBMVersion   string `bson:"pbm_version,omitempty" json:"pbm_version,omitempty"`
	MongoVersion string `bson:"mongo_version,omitempty" json:"mongo_version,omitempty"`
	FCV          string `bson:"fcv" json:"fcv"`

	CommittedTxn    []phys.RestoreTxn `bson:"committed_txn" json:"committed_txn"`
	CommittedTxnSet bool              `bson:"txn_set" json:"txn_set"`
	// PartialTxn       []db.Oplog            `bson:"partial_txn" json:"partial_txn"` // todo: finalize this
	Stat phys.RestoreShardStat `bson:"stat" json:"stat"`

	Status Status `bson:"status" json:"status"`
	Error  string `bson:"error,omitempty" json:"error,omitempty"`
}

type RestoreNode struct {
	Name string `bson:"name" json:"name"`

	PBMVersion   string `bson:"pbm_version,omitempty" json:"pbm_version,omitempty"`
	MongoVersion string `bson:"mongo_version,omitempty" json:"mongo_version,omitempty"`
	FCV          string `bson:"fcv" json:"fcv"`

	Status Status `bson:"status" json:"status"`
	Error  string `bson:"error,omitempty" json:"error,omitempty"`
}

type Status string

const (
	StatusInProgress Status = "inProgress"
	StatusDone       Status = "done"
	StatusError      Status = "error"
)
