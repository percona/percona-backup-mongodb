package restore

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	slog "log"
	"math/rand"
	"net"
	"os"
	"os/exec"
	"path"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"go.mongodb.org/mongo-driver/v2/mongo/writeconcern"
	"go.uber.org/zap"
	"golang.org/x/mod/semver"
	"golang.org/x/sync/errgroup"
	"gopkg.in/yaml.v2"

	"github.com/percona/percona-backup-mongodb/x/pbm/backup"
	"github.com/percona/percona-backup-mongodb/x/pbm/compress"
	"github.com/percona/percona-backup-mongodb/x/pbm/config"
	"github.com/percona/percona-backup-mongodb/x/pbm/connect"
	"github.com/percona/percona-backup-mongodb/x/pbm/defs"
	"github.com/percona/percona-backup-mongodb/x/pbm/errors"
	"github.com/percona/percona-backup-mongodb/x/pbm/restore/phys"
	"github.com/percona/percona-backup-mongodb/x/pbm/storage"
	"github.com/percona/percona-backup-mongodb/x/pbm/storage/factory"
	"github.com/percona/percona-backup-mongodb/x/pbm/topo"
	"github.com/percona/percona-backup-mongodb/x/pbm/version"
)

const (
	defaultRSdbpath   = "/data/db"
	defaultCSRSdbpath = "/data/configdb"
	fallbackDir       = ".fallbacksync"
	bcpDir            = "__dir__"

	mongofslock = "mongod.lock"

	defaultPort = 27017

	tryConnCount      = 5
	tryConnTimeout    = 5 * time.Minute
	mongodPortTimeout = 5 * time.Minute

	internalMongodLog = "pbm.restore.log"

	hbFrameSec          = 60 * 2
	syncHbSuffix        = "hb"
	syncHbCleanupSuffix = "cleanup.hb"
	extDumpSuffix       = "ext.dump"
	hbCleanupFrame      = 15 * time.Second
	hbCleanupTimeout    = 3
)

type files struct {
	BcpName string
	Cmpr    compress.CompressionType
	Data    []backup.File

	// dbpath to cut from destination if there is any (see PBM-1058)
	dbpath string
}

// todo: rename
type PhysRestore struct {
	lg       *zap.Logger
	leadConn connect.Client
	node     *mongo.Client // todo: rename to nodeConn to be the sama as on the other places

	configSvc *config.Svc
	repo      *Repo
	bcpRepo   *backup.Repo

	dbpath string
	// an ephemeral port to restart mongod on during the restore
	tmpPort int
	tmpConf *os.File
	rsConf  *topo.RSConfig    // original replset config
	shards  map[string]string // original shards list on config server
	cfgConn string            // shardIdentity configsvrConnectionString
	startTS int64
	secOpts *topo.MongodOptsSec

	name       string
	opid       string
	nodeInfo   *topo.NodeInfo
	stg        storage.Storage
	bcpStg     storage.Storage
	bcp        *backup.BackupMeta
	files      []files
	bcpSizeRS  int64 // total uncompressed size of the backup for RS (including all increments)
	restoreTS  bson.Timestamp
	newStorage func() (storage.Storage, error) //todo: delete this

	confOpts *config.RestoreConf

	mongod string // location of mongod used for internal restarts

	rsMap           map[string]string
	fallback        bool
	allowPartlyDone bool
	bufSize         int

	numParallelFiles int
}

func NewPhysical(
	ctx context.Context,
	lg *zap.Logger,
	restoreRepo *Repo,
	backupRepo *backup.Repo,
	leadConn connect.Client,
	node *mongo.Client,
	inf *topo.NodeInfo,
	rsMap map[string]string,
	fallback bool,
	allowPartlyDone bool,
	bufSize int,
) (*PhysRestore, error) {
	opts, err := topo.GetMongodOpts(ctx, node, nil)
	if err != nil {
		return nil, errors.Wrap(err, "get mongo options")
	}
	p := opts.Storage.DBpath
	if p == "" {
		switch inf.ReplsetRole() {
		case topo.RoleConfigSrv:
			p = defaultCSRSdbpath
		default:
			p = defaultRSdbpath
		}
	}

	if opts.Net.Port == 0 {
		opts.Net.Port = defaultPort
	}

	rcf, err := topo.GetReplSetConfig(ctx, node)
	if err != nil {
		return nil, errors.Wrap(err, "get replset config")
	}

	var shards map[string]string
	var csvr string
	if inf.IsSharded() {
		ss, err := topo.ClusterMembers(ctx, leadConn.MongoClient())
		if err != nil {
			return nil, errors.Wrap(err, "get shards")
		}

		shards = make(map[string]string)
		for _, s := range ss {
			shards[s.ID] = s.Host
		}

		if inf.ReplsetRole() != topo.RoleConfigSrv {
			csvr, err = topo.ConfSvrConn(ctx, node)
			if err != nil {
				return nil, errors.Wrap(err, "get configsvrConnectionString")
			}
		}
	}

	if inf.SetName == "" {
		return nil, errors.New("undefined replica set")
	}

	tmpPort, err := peekTmpPort(opts.Net.Port)
	if err != nil {
		return nil, errors.Wrap(err, "peek tmp port")
	}

	return &PhysRestore{
		lg:              lg.Named("restore"),
		repo:            restoreRepo,
		bcpRepo:         backupRepo,
		leadConn:        leadConn,
		node:            node,
		dbpath:          p,
		rsConf:          rcf,
		shards:          shards,
		cfgConn:         csvr,
		nodeInfo:        inf,
		tmpPort:         tmpPort,
		secOpts:         opts.Security,
		rsMap:           rsMap,
		fallback:        fallback,
		allowPartlyDone: allowPartlyDone,
		bufSize:         bufSize,
	}, nil
}

func (r *PhysRestore) closeStorages() {
	//todo: provide logic
	// storage.Close(r.bcpStg, r.log)
	// r.bcpStg = nil
	//
	// storage.Close(r.stg, r.log)
	// r.stg = nil
}

// peeks a random free port in a range [minPort, maxPort]
func peekTmpPort(current int) (int, error) {
	const (
		rng = 1111
		try = 150
	)

	for i := 0; i < try; i++ {
		p := current + rand.Intn(rng) + 1
		ln, err := net.Listen("tcp", ":"+strconv.Itoa(p))
		if err == nil {
			ln.Close()
			return p, nil
		}
	}

	return -1, errors.Errorf("can't find unused port in range [%d, %d]", current, current+rng)
}

// doFullCleanup is node's cleanup strategy for deleting the whole dbpath.
func (r *PhysRestore) doFullCleanup() error {
	r.lg.Warn("apply full cleanup strategy")
	err := removeAll(r.dbpath, r.lg, getInternalLogFileSkipRule())
	if err != nil {
		return errors.Wrapf(err, "flush dbpath %s", r.dbpath)
	}

	// cleanup went file, bug full cleanup represents error in case of restore
	return errors.New("full cleanup applyed")
}

func (r *PhysRestore) flush(ctx context.Context) error {
	r.lg.Debug("shutting down server")
	rsStat, err := topo.GetReplsetStatus(ctx, r.node)
	if err != nil {
		return errors.Wrap(err, "get replset status")
	}

	if r.nodeInfo.IsConfigSrv() {
		// todo: add status wait
		// r.lg.Debug("waiting for shards to shutdown")
		// _, err := r.waitFiles(defs.StatusDown, r.syncPathDataShards, false)
		// if err != nil {
		// 	return errors.Wrap(err, "wait for datashards to shutdown")
		// }
	}

	for {
		inf, err := topo.GetNodeInfoExt(ctx, r.node)
		if err != nil {
			return errors.Wrap(err, "get node info")
		}
		// single-node replica set won't stepdown do secondary
		// so we have to shut it down despite of role
		if !inf.IsPrimary || len(rsStat.Members) == 1 {
			err = nodeShutdown(ctx, r.node)
			if err != nil && isNonRecoverableShutdownErr(err) {
				return errors.Wrap(err, "shutdown server")
			}
			break
		}
		r.lg.Debug("waiting to become secondary before shutting it down")
		time.Sleep(time.Second * 1)
	}

	r.lg.Debug("waiting for the node to shutdown")
	err = waitMgoShutdown(r.dbpath, r.mongodShutdownTimeout())
	if err != nil {
		return errors.Wrap(err, "shutdown")
	}

	if r.nodeInfo.IsPrimary {
		//todo: set status
		// err = storage.RetryableWrite(r.stg, r.syncPathRS+"."+string(defs.StatusDown), okStatus())
		// if err != nil {
		// 	return errors.Wrap(err, "write replset StatusDown")
		// }
	}

	if r.fallback {
		// todd: add fallback handling
		// err = r.migrateDBDirToFallbackDir()
		// if err != nil {
		// 	return errors.Wrapf(err, "move files to fallback path")
		// }
	} else {
		// fallback strategy is disabled, just wipe-up everything in dbpath
		err = removeAll(r.dbpath, r.lg)
		if err != nil {
			return errors.Wrapf(err, "remove db path")
		}
	}

	return nil
}

func (r *PhysRestore) authEnabled(ctx context.Context) (bool, error) {
	var result struct {
		Parsed struct {
			Security struct {
				Authorization   string `bson:"authorization"`
				KeyFile         string `bson:"keyFile"`
				ClusterAuthMode string `bson:"clusterAuthMode"`
			} `bson:"security"`
		} `bson:"parsed"`
	}
	err := r.node.Database("admin").RunCommand(ctx, bson.D{{"getCmdLineOpts", 1}}).Decode(&result)
	if err != nil {
		return false, errors.Wrap(err, "get mongod auth config")
	}

	sec := result.Parsed.Security
	return sec.KeyFile != "" || sec.Authorization == "enabled" || sec.ClusterAuthMode != "", nil
}

// checkShutdownFails returns an error if mongod rejects {shutdown: 1}.
// Without auth, MongoDB only accepts shutdown from localhost connections.
func (r *PhysRestore) checkShutdownFails(ctx context.Context) error {
	authOn, err := r.authEnabled(ctx)
	if err != nil {
		return err
	}
	if authOn {
		return nil
	}

	// Auth is not enforced — check if the connection is from localhost
	res := r.node.Database("admin").RunCommand(ctx, bson.D{{"whatsmyuri", 1}})
	var uri struct {
		You string `bson:"you"`
	}
	if err := res.Decode(&uri); err != nil {
		return errors.Wrap(err, "check connection source address")
	}

	host, _, err := net.SplitHostPort(uri.You)
	if err != nil {
		return errors.Wrapf(err, "parse connection address %q", uri.You)
	}

	ip := net.ParseIP(host)
	if ip != nil && ip.IsLoopback() {
		return nil
	}

	return errors.New("shutdown not possible: non-localhost connection with auth disabled")
}

func nodeShutdown(ctx context.Context, m *mongo.Client) error {
	err := m.Database("admin").RunCommand(ctx, bson.D{{"shutdown", 1}}).Err()
	if err == nil || strings.Contains(err.Error(), "connection closed unexpectedly by the other side") {
		return nil
	}
	return err
}

// isNonRecoverableShutdownErr returns true if the error from nodeShutdown
// indicates that mongod will not shut down and waiting would be futile.
func isNonRecoverableShutdownErr(err error) bool {
	if err == nil {
		return false
	}
	s := err.Error()
	// Add new non-recoverable error patterns here as needed.
	nonRecoverablePatterns := []string{
		"(Unauthorized)",
		"(ConflictingOperationInProgress) This node is already in the process of stepping down",
	}
	for _, p := range nonRecoverablePatterns {
		if strings.Contains(s, p) {
			return true
		}
	}
	return false
}

// mongodShutdownTimeout returns configured (restore.timeouts.mongodShutdown)
// or default timeout to wait for mongod shutdown.
func (r *PhysRestore) mongodShutdownTimeout() time.Duration {
	if r.confOpts == nil {
		return config.DefaultMongodShutdownTimeout
	}

	return r.confOpts.MongodShutdown()
}

// waitMgoShutdown waits until mongod releases mongod.lock file within dbpath dir.
// In case of timeout or unexpected error it'll return error.
func waitMgoShutdown(dbpath string, timeout time.Duration) error {
	tk := time.NewTicker(time.Second)
	defer tk.Stop()

	to := time.After(timeout)

	for {
		select {
		case <-tk.C:
			f, err := os.Stat(path.Join(dbpath, mongofslock))
			if err != nil {
				return errors.Wrapf(err, "check for lock file %s", path.Join(dbpath, mongofslock))
			}

			if f.Size() == 0 {
				return nil
			}

		case <-to:
			return errors.Errorf("timeout (%s) during waiting for lock file %s",
				timeout,
				path.Join(dbpath, mongofslock),
			)
		}
	}
}

// waitMgoFreePort waits for port p to be free.
// It case of timeout it'll return error.
func waitMgoFreePort(p int) error {
	tk := time.NewTicker(time.Second)
	defer tk.Stop()

	to := time.After(mongodPortTimeout)

	for {
		select {
		case <-tk.C:
			ln, err := net.Listen("tcp", ":"+strconv.Itoa(p))
			if err == nil {
				ln.Close()
				return nil
			}

		case <-to:
			return errors.Errorf("timeout during waiting for mongod free port %d", p)
		}
	}
}

// waitToBecomePrimary pause execution until RS member becomes primary node.
// Error is returned in case of timeout.
// Unexpected error while getting node info is just logged.
func (r *PhysRestore) waitToBecomePrimary(ctx context.Context, m *mongo.Client) error {
	tk := time.NewTicker(time.Second)
	defer tk.Stop()

	tout := time.NewTimer(2 * time.Minute)
	defer tout.Stop()

	for {
		select {
		case <-tk.C:
			inf, err := topo.GetNodeInfo(ctx, m)
			if err != nil {
				r.lg.Debug(
					"get node info error while waiting to become primary",
					zap.Error(err),
				)
				continue
			}

			if inf.IsPrimary {
				return nil
			}
			r.lg.Debug(
				"node is still not primary, waiting for another cycle",
				zap.String("node", inf.Me),
			)

		case <-tout.C:
			return errors.New("timeout while waiting the node to become primary")

		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

// todo: reimplement this
func (r *PhysRestore) getTSFromSyncFile(path string) (bson.Timestamp, error) {
	// res, err := r.stg.SourceReader(path + "." + string(defs.StatusExtTS))
	// if err != nil {
	// 	return bson.Timestamp{}, errors.Wrap(err, "get timestamp")
	// }
	// b, err := io.ReadAll(res)
	// if err != nil {
	// 	return bson.Timestamp{}, errors.Wrap(err, "read timestamp")
	// }
	// tsb := bytes.Split(b, []byte(":"))
	// if len(tsb) != 2 {
	// 	return bson.Timestamp{}, errors.Errorf("wrong file format: %s", tsb)
	// }
	// tsparts := bytes.Split(tsb[1], []byte(","))
	// if len(tsparts) != 2 {
	// 	return bson.Timestamp{}, errors.Errorf("wrong timestamp format: %s", tsparts)
	// }
	// ctsT, err := strconv.Atoi(string(tsparts[0]))
	// if err != nil {
	// 	return bson.Timestamp{}, errors.Wrap(err, "parse ts.T")
	// }
	// ctsI, err := strconv.Atoi(string(tsparts[1]))
	// if err != nil {
	// 	return bson.Timestamp{}, errors.Wrap(err, "parse ts.I")
	// }
	//
	// return bson.Timestamp{
	// 	T: uint32(ctsT),
	// 	I: uint32(ctsI),
	// }, nil
	return bson.Timestamp{}, nil
}

// todo: only temp: replace this
type restoreCmd struct {
	Name            string            `bson:"name"`
	BackupName      string            `bson:"backupName"`
	Namespaces      []string          `bson:"nss,omitempty"`
	NamespaceFrom   string            `bson:"nsFrom,omitempty"`
	NamespaceTo     string            `bson:"nsTo,omitempty"`
	UsersAndRoles   bool              `bson:"usersAndRoles,omitempty"`
	RSMap           map[string]string `bson:"rsMap,omitempty"`
	Fallback        *bool             `bson:"fallbackEnabled"`
	AllowPartlyDone *bool             `bson:"allowPartlyDone"`

	NumParallelColls    *int32                   `bson:"numParallelColls,omitempty"`
	NumParallelFiles    *int32                   `bson:"numParallelFiles,omitempty"`
	NumInsertionWorkers *int32                   `bson:"numInsertionWorkers,omitempty"`
	IndexCommitQuorum   config.IndexCommitQuorum `bson:"indexCommitQuorum,omitempty"`

	OplogTS bson.Timestamp `bson:"oplogTS,omitempty"`
}

// todo: update description
// Snapshot restores data from the physical snapshot.
//
// Initial sync and coordination between nodes happens via `admin.pbmRestore`
// metadata as with logical restores. But later, since mongod being shutdown,
// status sync going via storage (see `PhysRestore.toState`)
//
// Unlike in logical restore, _every_ node of the replicaset is taking part in
// a physical restore. In that way, we avoid logical resync between nodes after
// the restore. Each node in the cluster does:
//   - Stores current replicset config and mongod port.
//   - Checks backup and stops all routine writes to the db.
//   - Stops mongod and wipes out datadir.
//   - Copies backup data to the datadir.
//   - Starts standalone mongod on ephemeral (tmp) port and reset some internal
//     data also setting one-node replicaset and sets oplogTruncateAfterPoint
//     to the backup's `last write`. `oplogTruncateAfterPoint` set the time up
//     to which journals would be replayed.
//   - Starts standalone mongod to recover oplog from journals.
//   - Cleans up data and resets replicaset config to the working state.
//   - Shuts down mongod and agent (the leader also dumps metadata to the storage).
//
// An External restore doesn't need to have specified backup. It will look
// for the replset metadata in the datadir after data is copied. And take
// all needed inputs from there (restoreTS, files list, and mongod config).
// The user may also specify restoreTS and a mongod config via CLI. The priority:
// - CLI provided values
// - replset metada in the datadir
// - backup meta
//
//nolint:nonamedreturns
func (r *PhysRestore) Snapshot(
	ctx context.Context,
	cmd *restoreCmd,
	pitr bson.Timestamp,
) (err error) {
	r.lg.Debug("start snapshot", zap.Int("tmp-port", r.tmpPort))

	meta := &RestoreMeta{
		Type:     defs.PhysicalBackup,
		Name:     cmd.Name,
		Backup:   cmd.BackupName,
		StartTS:  time.Now().Unix(),
		Status:   defs.StatusInit,
		Replsets: []RestoreReplset{{Name: r.nodeInfo.Me}},
	}
	if r.nodeInfo.IsClusterLeader() {
		meta.Leader = r.nodeInfo.Me + "/" + r.rsConf.ID
	}

	// todo: cleandup, status handling, and closing logic
	// var progress nodeStatus
	// defer func() {
	// 	if cmd.Exit && err == nil {
	// 		// nothing to cleanup in case of successful ext restore with exit
	// 		r.closeStorages()
	// 		return
	// 	}
	// 	if err != nil && !errors.Is(err, ErrNoDataForShard) {
	// 		r.MarkFailed(err)
	// 	}
	//
	// 	noerr := err == nil
	// 	err = r.close(noerr, progress)
	// 	if err != nil {
	// 		err = errors.Wrap(err, "snapshot close")
	// 	}
	// }()

	err = r.init(ctx, cmd.Name)
	if err != nil {
		return errors.Wrap(err, "init")
	}

	if cmd.NumParallelFiles != nil && *cmd.NumParallelFiles > 0 {
		r.numParallelFiles = int(*cmd.NumParallelFiles)
	}

	if cmd.BackupName != "" {
		err = r.prepareBackup(ctx, cmd.BackupName)
		if err != nil {
			return err
		}
		r.restoreTS = r.bcp.LastWriteTS
	}

	// turn off pitr, slicer shold be stop during restore

	// Detect configurations where mongod shutdown is impossible.
	if err = r.checkShutdownFails(ctx); err != nil {
		return err
	}

	// _, err = r.toState(defs.StatusStarting)
	// if err != nil {
	// 	return errors.Wrap(err, "move to running state")
	// }
	r.lg.Debug(
		"set status",
		zap.String("status", string(defs.StatusStarting)),
	)

	// _, err = r.toState(defs.StatusRunning)
	// if err != nil {
	// 	return errors.Wrapf(err, "moving to state %s", defs.StatusRunning)
	// }

	// On this stage, mongod is gonna be turned off.

	r.lg.Info("stopping mongod and flushing old data")
	err = r.flush(ctx)
	if err != nil {
		return err
	}

	// A point of no return. From now on, we should clean the dbPath if an
	// error happens before the node is restored successfully.
	// The mongod most probably won't start anyway (or will start in an
	// inconsistent state). But the clean path will allow starting the cluster
	// and doing InitialSync on this node should the restore succeed on other
	// nodes.
	//
	// Should not be set before `r.flush()` as `flush` cleans the dbPath on its
	// own (which sets the no-return point).

	r.lg.Info("copying backup data")
	err = r.copyFiles() //todo: see about download stats
	if err != nil {
		return errors.Wrap(err, "copy files")
	}

	if err = r.patchSysData(pitr, nil); err != nil {
		return err
	}
	r.lg.Info("restore on node succeed")
	// The node at this stage was restored successfully, so we shouldn't
	// clean up dbPath nor write error status for the node whatever happens
	// next.

	// stat, err := r.toState(defs.StatusDone)
	// if err != nil {
	// 	if r.nodeInfo.IsLeader() {
	// 		// before returning try to create meta
	// 		merr := r.dumpMeta(meta, stat, "")
	// 		if merr != nil {
	// 			r.log.Warning("writing restore meta to storage: %v", merr)
	// 		}
	// 	}
	// 	return errors.Wrapf(err, "moving to state %s", defs.StatusDone)
	// }

	// todo: add for PoC
	// err = r.dumpMeta(meta, stat, "")
	// if err != nil {
	// 	return errors.Wrap(err, "writing restore meta to storage")
	// }

	return nil
}

// patchSysData performs system files/collections related patching data files.
// It uses a few mongod restarts during that process.
func (r *PhysRestore) patchSysData(
	pitr bson.Timestamp,
	stats *phys.RestoreShardStat,
) error {
	r.lg.Info("preparing data")
	err := r.prepareData()
	if err != nil {
		return errors.Wrap(err, "prepare data")
	}

	r.lg.Info("recovering oplog as standalone")
	err = r.recoverStandaloneFromOplog()
	if err != nil {
		return errors.Wrap(err, "recover oplog as standalone")
	}

	// apply pitr here

	r.lg.Info("clean-up and reset replicaset config")
	err = r.resetRS()
	if err != nil {
		return errors.Wrap(err, "clean-up, rs_reset")
	}

	return nil
}

var rmFromDatadir = map[string]struct{}{
	"WiredTiger.lock":    {},
	"WiredTiger.turtle":  {},
	"WiredTiger.wt":      {},
	"mongod.lock":        {},
	"ongoingBackup.lock": {},
}

// removes obsolete files from the datadir
func (r *PhysRestore) cleanupDatadir(bcpFiles []backup.File) error {
	var rm func(f string) bool

	needFiles := bcpFiles
	if needFiles == nil && r.bcp != nil {
		rs := getRS(r.bcp, r.nodeInfo.SetName)
		if rs != nil {
			needFiles = rs.Files
		}
	}

	if needFiles != nil {
		m := make(map[string]struct{})
		for _, f := range needFiles {
			m[f.Name] = struct{}{}
		}
		rm = func(f string) bool {
			_, ok := m[f]
			return !ok
		}
	} else {
		rm = func(f string) bool {
			_, ok := rmFromDatadir[f]
			return ok
		}
	}

	dbpath := path.Clean(r.dbpath) + "/"
	return filepath.Walk(dbpath, func(p string, info os.FileInfo, err error) error {
		if err != nil {
			return errors.Wrap(err, "walking the path")
		}
		if info.IsDir() || !rm(strings.TrimPrefix(p, dbpath)) {
			return nil
		}

		r.lg.Debug("remove file during cleanup", zap.String("file-name", p))
		err = os.Remove(p)
		if err != nil {
			r.lg.Error(
				"datadir cleanup: remove file",
				zap.String("file-name", p),
				zap.Error(err),
			)
		}
		return nil
	})
}

// todo: should be called writeMeta, see backup
func (r *PhysRestore) dumpMeta(meta *RestoreMeta, s defs.Status, msg string) error {
	r.lg.Info("writing restore meta")

	// todo: get meta from etcd, write it on the storage

	// name := fmt.Sprintf("%s/%s.json", defs.PhysRestoresDir, meta.Name)
	// _, err := r.stg.FileStat(name)
	// if err == nil {
	// 	r.lg.Warning("meta `%s` already exists, trying write %s status with '%s'", name, s, msg)
	// 	return nil
	// }
	// if !errors.Is(err, storage.ErrNotExist) {
	// 	return errors.Wrapf(err, "check restore meta `%s`", name)
	// }

	// We'll try to build as accurate meta as possible but it won't
	// be 100% accurate as not all agents have reported its final state yet
	// The meta generated here is more for debugging porpuses (just in case).
	// `pbm status` and `resync` will always rebuild it from agents' reports
	// not relying solely on this file.
	// condsm, err := GetPhysRestoreMeta(meta.Name, r.stg, r.lg)
	// if err == nil {
	// 	meta.Replsets = condsm.Replsets
	// 	meta.Status = condsm.Status
	// 	meta.LastTransitionTS = condsm.LastTransitionTS
	// 	meta.Error = condsm.Error
	// 	meta.Hb = condsm.Hb
	// 	meta.Conditions = condsm.Conditions
	// }
	// if err != nil || s == defs.StatusError {
	// 	ts := time.Now().Unix()
	// 	meta.Status = s
	// 	meta.Conditions = append(meta.Conditions, &Condition{Timestamp: ts, Status: s})
	// 	meta.LastTransitionTS = ts
	// 	meta.Error = fmt.Sprintf("%s/%s: %s", r.nodeInfo.SetName, r.nodeInfo.Me, msg)
	// }
	//
	// buf, err := json.MarshalIndent(meta, "", "\t")
	// if err != nil {
	// 	return errors.Wrap(err, "encode restore meta")
	// }
	// err = storage.RetryableWrite(r.stg, name, buf)
	// if err != nil {
	// 	return errors.Wrap(err, "write restore meta")
	// }
	//
	return nil
}

// copyFileJob is all copy operations targeting one destination file, in the
// order they must be applied: base backup first and then increments.
// The main purpose is ability to execute jobs in parallel.
// ops is empty for a directory-only entry which ensures dst's directory exists.
type copyFileJob struct {
	dst string
	ops []copyOp
}

// copyOp is a single block/layer to write into a destination file.
type copyOp struct {
	src   string
	fMeta backup.File
	cmpr  compress.CompressionType
}

// planCopyFiles walks r.files in restore order (base -> target) and groups
// every copy operation by its destination file. The grouping is what makes
// parallel copying safe, across jobs the destinations differ so they don't race.
func (r *PhysRestore) planCopyFiles(setName string) []copyFileJob {
	var jobs []copyFileJob
	idxByDst := make(map[string]int)

	add := func(dst string, op *copyOp) {
		idx, ok := idxByDst[dst]
		if !ok {
			idx = len(jobs)
			idxByDst[dst] = idx
			jobs = append(jobs, copyFileJob{dst: dst})
		}
		if op != nil {
			jobs[idx].ops = append(jobs[idx].ops, *op)
		}
	}

	for i := len(r.files) - 1; i >= 0; i-- {
		set := r.files[i]
		for _, f := range set.Data {
			src := filepath.Join(set.BcpName, setName, f.Path(set.Cmpr))
			// cut dbpath from destination if there is any (see PBM-1058)
			fname := f.Name
			if set.dbpath != "" {
				fname = strings.TrimPrefix(fname, set.dbpath)
			}
			dst := filepath.Join(r.dbpath, fname)

			// if this is a directory, only ensure it is created.
			if set.BcpName == bcpDir {
				add(dst, nil)
				continue
			}

			add(dst, &copyOp{src: src, fMeta: f, cmpr: set.Cmpr})
		}
	}

	return jobs
}

func (r *PhysRestore) copyFiles() error {
	setName := MakeReverseRSMapFunc(r.rsMap)(r.nodeInfo.SetName)
	jobs := r.planCopyFiles(setName)

	numWorkers := r.GetNumParallelFiles()
	if numWorkers > 1 {
		r.lg.Info(
			"downloading data",
			zap.Int("files-in-parallel", numWorkers),
		)
	}

	bufLen := 32 * 1024 // original/default bufSize
	if r.bufSize != 0 {
		bufLen = r.bufSize
	}
	// each concurrent copy needs its own buffer
	bufPool := make(chan []byte, numWorkers)
	allBufs := make([]byte, numWorkers*bufLen)
	for i := range numWorkers {
		// preallocate buffer for each worker
		bufPool <- allBufs[i*bufLen : (i+1)*bufLen : (i+1)*bufLen]
	}

	eg, egCtx := errgroup.WithContext(context.Background())
	eg.SetLimit(min(numWorkers, len(jobs)))

	for _, job := range jobs {
		// stop processing once a copy has failed
		if egCtx.Err() != nil {
			break
		}

		eg.Go(func() error {
			if err := os.MkdirAll(filepath.Dir(job.dst), os.ModeDir|0o700); err != nil {
				return errors.Wrapf(err, "create path %s", filepath.Dir(job.dst))
			}
			// directory-only entry: nothing to copy.
			if len(job.ops) == 0 {
				r.lg.Info(
					"create dir",
					zap.String("dir-name", filepath.Dir(job.dst)),
				)
				return nil
			}

			cpBuf := <-bufPool
			defer func() { bufPool <- cpBuf }()

			for _, op := range job.ops {
				if err := egCtx.Err(); err != nil {
					return err
				}
				if err := r.copyFile(op.src, job.dst, op.fMeta, op.cmpr, cpBuf); err != nil {
					return err
				}
			}
			return nil
		})
	}

	if err := eg.Wait(); err != nil {
		return err
	}
	return nil
}

// copyFile copies file from the storage into local FS.
func (r *PhysRestore) copyFile(src, dst string, fMeta backup.File, cType compress.CompressionType, cpbuf []byte) error {
	r.lg.Info(
		"copying file",
		zap.String("src", src),
		zap.String("dst", dst),
	)
	sr, err := r.bcpStg.SourceReader(src)
	if err != nil {
		return errors.Wrapf(err, "create source reader for <%s>", src)
	}
	defer sr.Close()

	data, err := compress.Decompress(sr, cType)
	if err != nil {
		return errors.Wrapf(err, "decompress object %s", src)
	}
	defer data.Close()

	fw, err := os.OpenFile(dst, os.O_WRONLY|os.O_CREATE, fMeta.Fmode)
	if err != nil {
		return errors.Wrapf(err, "create/open destination file <%s>", dst)
	}
	defer fw.Close()

	if fMeta.Off != 0 {
		_, err := fw.Seek(fMeta.Off, io.SeekStart)
		if err != nil {
			return errors.Wrapf(err, "set file offset <%s>|%d", dst, fMeta.Off)
		}
	}

	if r.bufSize == 0 {
		_, err = io.CopyBuffer(fw, data, cpbuf)
	} else {
		_, err = io.CopyBuffer(
			struct{ io.Writer }{fw},
			struct{ io.Reader }{data},
			cpbuf,
		)
	}
	if err != nil {
		return errors.Wrapf(err, "copy file <%s>", dst)
	}

	if fMeta.Size != 0 {
		err = fw.Truncate(fMeta.Size)
		if err != nil {
			return errors.Wrapf(err, "truncate file <%s>|%d", dst, fMeta.Size)
		}
	}
	return nil
}

func (r *PhysRestore) getLasOpTime() (bson.Timestamp, error) {
	err := r.startMongo("--dbpath", r.dbpath,
		"--setParameter", "disableLogicalSessionCacheRefresh=true")
	if err != nil {
		return bson.Timestamp{}, errors.Wrap(err, "start mongo")
	}

	c, err := tryConn(r.tmpPort, path.Join(r.dbpath, internalMongodLog))
	if err != nil {
		return bson.Timestamp{}, errors.Wrap(err, "connect to mongo")
	}

	ctx := context.TODO()

	res := c.Database("local").Collection("oplog.rs").FindOne(
		ctx,
		bson.M{},
		options.FindOne().SetSort(bson.D{{"ts", -1}}),
	)
	if res.Err() != nil {
		return bson.Timestamp{}, errors.Wrap(res.Err(), "get oplog entry")
	}
	rb, err := res.Raw()
	if err != nil {
		return bson.Timestamp{}, errors.Wrap(err, "decode oplog entry")
	}
	ts := bson.Timestamp{}
	var ok bool
	ts.T, ts.I, ok = rb.Lookup("ts").TimestampOK()
	if !ok {
		return ts, errors.Errorf("get the timestamp of record %v", rb)
	}

	err = r.shutdown(c)
	return ts, err
}

func (r *PhysRestore) prepareData() error {
	err := r.startMongo("--dbpath", r.dbpath,
		"--setParameter", "disableLogicalSessionCacheRefresh=true")
	if err != nil {
		return errors.Wrap(err, "start mongo")
	}

	c, err := tryConn(r.tmpPort, path.Join(r.dbpath, internalMongodLog))
	if err != nil {
		return errors.Wrap(err, "connect to mongo")
	}

	ctx := context.Background()

	_, err = c.Database("local").Collection("replset.minvalid").DeleteMany(ctx, bson.D{})
	if err != nil {
		return errors.Wrap(err, "drop replset.minvalid")
	}
	_, err = c.Database("local").Collection("replset.oplogTruncateAfterPoint").DeleteMany(ctx, bson.D{})
	if err != nil {
		return errors.Wrap(err, "drop replset.oplogTruncateAfterPoint")
	}
	_, err = c.Database("local").Collection("replset.election").DeleteMany(ctx, bson.D{})
	if err != nil {
		return errors.Wrap(err, "drop replset.election")
	}
	_, err = c.Database("local").Collection("system.replset").DeleteMany(ctx, bson.D{})
	if err != nil {
		return errors.Wrap(err, "delete from system.replset")
	}

	_, err = c.Database("local").Collection("replset.minvalid").InsertOne(
		ctx,
		bson.M{"_id": bson.NewObjectID(), "t": -1, "ts": bson.Timestamp{0, 1}},
	)
	if err != nil {
		return errors.Wrap(err, "insert to replset.minvalid")
	}

	r.lg.Debug("oplogTruncateAfterPoint", zap.Any("restoreTS", r.restoreTS))
	_, err = c.Database("local").
		Collection("replset.oplogTruncateAfterPoint").
		InsertOne(ctx,
			bson.M{
				"_id":                     "oplogTruncateAfterPoint",
				"oplogTruncateAfterPoint": r.restoreTS,
			},
		)
	if err != nil {
		return errors.Wrap(err, "set oplogTruncateAfterPoint")
	}

	return r.shutdown(c)
}

func (r *PhysRestore) shutdown(c *mongo.Client) error {
	timeout := r.mongodShutdownTimeout()
	err := shutdownImpl(c, r.dbpath, false, r.tmpPort, timeout)
	if err != nil {
		if strings.Contains(err.Error(), "ConflictingOperationInProgress") {
			r.lg.Warn(
				"try force shutdown",
				zap.NamedError("reason", err),
			)
			err = shutdownImpl(c, r.dbpath, true, r.tmpPort, timeout)
			return errors.Wrap(err, "force shutdown mongo")
		}

		return errors.Wrap(err, "shutdown mongo") // unexpected
	}

	return nil
}

func shutdownImpl(c *mongo.Client, dbpath string, force bool, port int, timeout time.Duration) error {
	res := c.Database("admin").RunCommand(context.TODO(),
		bson.D{{"shutdown", 1}, {"force", force}})
	err := res.Err()
	if err != nil && !strings.Contains(err.Error(), "connection closed unexpectedly by the other side") {
		return errors.Wrapf(err, "run shutdown (force: %v)", force)
	}

	err = waitMgoShutdown(dbpath, timeout)
	if err != nil {
		return errors.Wrap(err, "wait mongod shutdown")
	}
	err = waitMgoFreePort(port)
	if err != nil {
		return errors.Wrap(err, "wait mongod free port")
	}

	return nil
}

func (r *PhysRestore) recoverStandaloneFromOplog() error {
	err := r.startMongo("--dbpath", r.dbpath,
		"--setParameter", "recoverFromOplogAsStandalone=true",
		"--setParameter", "takeUnstableCheckpointOnShutdown=true")
	if err != nil {
		return errors.Wrap(err, "start mongo")
	}

	c, err := tryConn(r.tmpPort, path.Join(r.dbpath, internalMongodLog))
	if err != nil {
		return errors.Wrap(err, "connect to mongo")
	}

	return r.shutdown(c)
}

func (r *PhysRestore) resetRS() error {
	err := r.startMongo("--dbpath", r.dbpath,
		"--setParameter", "disableLogicalSessionCacheRefresh=true",
		"--setParameter", "skipShardingConfigurationChecks=true")
	if err != nil {
		return errors.Wrap(err, "start mongo")
	}

	c, err := tryConn(r.tmpPort, path.Join(r.dbpath, internalMongodLog))
	if err != nil {
		return errors.Wrap(err, "connect to mongo")
	}

	ctx := context.TODO()

	if r.nodeInfo.IsConfigSrv() {
		_, err = c.Database("config").Collection("mongos").DeleteMany(ctx, bson.D{})
		if err != nil {
			return errors.Wrap(err, "drop config.mongos")
		}
		_, err = c.Database("config").Collection("lockpings").DeleteMany(ctx, bson.D{})
		if err != nil {
			return errors.Wrap(err, "drop config.lockpings")
		}

		cur, err := c.Database("config").Collection("shards").Find(ctx, bson.D{})
		if err != nil {
			return errors.Wrap(err, "find: config.shards")
		}

		var docs []struct {
			I string         `bson:"_id"`
			H string         `bson:"host"`
			R map[string]any `bson:",inline"`
		}
		if err := cur.All(ctx, &docs); err != nil {
			return errors.Wrap(err, "decode: config.shards")
		}

		sMap := r.getShardMapping(r.bcp)
		mapS := MakeRSMapFunc(sMap)
		ms := []mongo.WriteModel{&mongo.DeleteManyModel{Filter: bson.D{}}}
		for _, doc := range docs {
			doc.I = mapS(doc.I)
			doc.H = r.shards[doc.I]
			ms = append(ms, &mongo.InsertOneModel{Document: doc})
		}

		_, err = c.Database("config").Collection("shards").BulkWrite(ctx, ms)
		if err != nil {
			return errors.Wrap(err, "update config.shards")
		}

		// skip for now, not necessary
		// if len(sMap) != 0 {
		// 	r.lg.Debug("updating router config")
		// 	if err := updateRouterTables(ctx, connect.UnsafeClient(c), sMap); err != nil {
		// 		return errors.Wrap(err, "update router tables")
		// 	}
		// }
	} else {
		var currS string
		for s, uri := range r.shards {
			rs, _, _ := strings.Cut(uri, "/")
			if rs == r.nodeInfo.SetName {
				currS = s
				break
			}
		}

		_, err = c.Database("admin").Collection("system.version").UpdateOne(
			ctx,
			bson.D{{"_id", "shardIdentity"}},
			bson.D{{"$set", bson.M{
				"shardName":                 currS,
				"configsvrConnectionString": r.cfgConn,
			}}},
		)
		if err != nil {
			return errors.Wrap(err, "update shardIdentity in admin.system.version")
		}
	}

	colls, err := c.Database("config").ListCollectionNames(ctx, bson.D{{"name", bson.M{"$regex": `^cache\.`}}})
	if err != nil {
		return errors.Wrap(err, "list cache collections")
	}
	for _, coll := range colls {
		_, err := c.Database("config").Collection(coll).DeleteMany(ctx, bson.D{})
		if err != nil {
			return errors.Wrapf(err, "drop %q", coll)
		}
	}

	const retry = 5
	for i := 0; i < retry; i++ {
		_, err = c.Database("config").Collection("system.sessions").DeleteMany(ctx, bson.D{})
		if err == nil || !strings.Contains(err.Error(), "(BackgroundOperationInProgressForNamespace)") {
			break
		}
		r.lg.Debug("drop config.system.sessions: BackgroundOperationInProgressForNamespace, retrying")
		time.Sleep(time.Second * time.Duration(i+1))
	}
	if err != nil {
		return errors.Wrap(err, "drop config.system.sessions")
	}

	_, err = c.Database("local").Collection("system.replset").DeleteMany(ctx, bson.D{})
	if err != nil {
		return errors.Wrap(err, "delete from system.replset")
	}

	_, err = c.Database("local").Collection("system.replset").InsertOne(ctx,
		topo.RSConfig{
			ID:       r.rsConf.ID,
			CSRS:     r.nodeInfo.IsConfigSrv(),
			Version:  1,
			Members:  r.rsConf.Members,
			Settings: r.rsConf.Settings,
		},
	)
	if err != nil {
		return errors.Wrapf(err, "update rs.member host to %s", r.nodeInfo.Me)
	}

	return r.shutdown(c)
}

func (r *PhysRestore) getShardMapping(bcp *backup.BackupMeta) map[string]string {
	source := make(map[string]string)
	if bcp != nil && bcp.ShardRemap != nil {
		for i := range bcp.Replsets {
			rs := bcp.Replsets[i].Name
			if s, ok := bcp.ShardRemap[rs]; ok {
				source[rs] = s
			}
		}
	}

	mapRevRS := MakeReverseRSMapFunc(r.rsMap)
	rv := make(map[string]string)
	for targetS, uri := range r.shards {
		targetRS, _, _ := strings.Cut(uri, "/")
		sourceRS := mapRevRS(targetRS)
		sourceS, ok := source[sourceRS]
		if !ok {
			sourceS = sourceRS
		}
		if sourceS != targetS {
			rv[sourceS] = targetS
		}
	}

	return rv
}

// Tries to connect to mongo n times, timeout is applied for each try.
// If a try is unsuccessful, it will check the mongo logs and retry if
// there are no errors or fatals.
func tryConn(port int, logpath string) (*mongo.Client, error) {
	type mlog struct {
		T struct {
			Date string `json:"$date"`
		} `json:"t"`
		S   string `json:"s"`
		Msg string `json:"msg"`
	}

	var cn *mongo.Client
	var err error
	host := fmt.Sprintf("mongodb://localhost:%d", port)
	for i := 0; i < tryConnCount; i++ {
		cn, err = connect.MongoConnect(context.Background(), host,
			connect.AppName("pbm-physical-restore"),
			connect.Direct(true),
			connect.WriteConcern(writeconcern.W1()),
			connect.ConnectTimeout(time.Second*120),
			connect.ServerSelectionTimeout(tryConnTimeout),
		)
		if err == nil {
			return cn, nil
		}

		f, ferr := os.Open(logpath)
		if ferr != nil {
			return nil, errors.Errorf("open logs: %v, connect err: %v", ferr, err)
		}
		defer f.Close()

		dec := json.NewDecoder(f)
		for {
			var m mlog
			if derr := dec.Decode(&m); errors.Is(derr, io.EOF) {
				break
			} else if derr != nil {
				return nil, errors.Errorf("decode logs: %v, connect err: %v", derr, err)
			}
			if m.S == "E" || m.S == "F" {
				return nil, errors.Errorf("mongo failed with [%s] %s / %s, connect err: %v", m.S, m.Msg, m.T.Date, err)
			}
		}
	}

	return nil, errors.Errorf("failed to  connect after %d tries: %v", tryConnCount, err)
}

func (r *PhysRestore) startMongo(opts ...string) error {
	// PBM-1779: disable TTL Monitor during restore (all mongod restarts)
	opts = append(opts, []string{"--setParameter", "ttlMonitorEnabled=false"}...)

	if r.tmpConf != nil {
		opts = append(opts, []string{"-f", r.tmpConf.Name()}...)
	}

	opts = append(opts, []string{"--logpath", path.Join(r.dbpath, internalMongodLog)}...)

	errBuf := &bytes.Buffer{}
	cmd := exec.Command(r.mongod, opts...)

	cmd.Stderr = errBuf
	err := cmd.Start()
	if err != nil {
		return err
	}

	// release process resources
	go func() {
		err := cmd.Wait()
		if err != nil {
			slog.Printf("mongod process: %v, %s", err, errBuf)
			mlog := path.Join(r.dbpath, internalMongodLog)
			f, err := os.Open(mlog)
			if err != nil {
				slog.Printf("open mongod log %s: %v", mlog, err)
				return
			}
			buf, err := io.ReadAll(f)
			if err != nil {
				slog.Printf("read mongod log %s: %v", mlog, err)
				return
			}
			slog.Printf("mongod log:\n%s", buf)
		}
	}()
	return nil
}

// todo: this is not needed anymore, make it flat
func (r *PhysRestore) init(ctx context.Context, name string) error {
	cfg, err := r.configSvc.Get(ctx, "")
	if err != nil {
		return errors.Wrap(err, "get pbm config")
	}

	r.stg, err = factory.Create(&cfg.Storage)
	if err != nil {
		return errors.Wrap(err, "get storage")
	}

	r.confOpts = cfg.Restore

	r.mongod = "mongod" // run from $PATH by default
	if r.confOpts.MongodLocation != "" {
		r.mongod = r.confOpts.MongodLocation
	}
	if m, ok := r.confOpts.MongodLocationMap[r.nodeInfo.Me]; ok {
		r.mongod = m
	}

	//todo: remove this
	r.name = name
	r.startTS = time.Now().Unix()

	return nil
}

// setTmpConf creates mongod tmp config file for patching data files.
func (r *PhysRestore) setTmpConf(xopts *topo.MongodOpts) error {
	opts := &topo.MongodOpts{}
	opts.Storage = *topo.NewMongodOptsStorage()
	if xopts != nil {
		opts.Storage = xopts.Storage
	} else if r.bcp != nil {
		setName := MakeReverseRSMapFunc(r.rsMap)(r.nodeInfo.SetName)
		for _, v := range r.bcp.Replsets {
			if v.Name == setName {
				if v.MongodOpts != nil {
					opts.Storage = v.MongodOpts.Storage
				}
				break
			}
		}
	}

	opts.Net.BindIP = "localhost"
	opts.Net.Port = r.tmpPort
	opts.Storage.DBpath = r.dbpath
	opts.Security = r.secOpts

	var err error
	r.tmpConf, err = os.CreateTemp("", "pbmMongdTmpConf")
	if err != nil {
		return errors.Wrap(err, "create tmp config")
	}
	defer r.tmpConf.Close()

	enc := yaml.NewEncoder(r.tmpConf)
	err = enc.Encode(opts)
	if err != nil {
		return errors.Wrap(err, "encode options")
	}
	err = enc.Close()
	if err != nil {
		return errors.Wrap(err, "close encoder")
	}
	err = r.tmpConf.Sync()
	if err != nil {
		return errors.Wrap(err, "fsync")
	}

	return nil
}

// rmTmpConf removes mongod tmp config file created with setTmpConf.
func (r *PhysRestore) rmTmpConf() {
	if r.tmpConf == nil {
		return
	}

	r.lg.Debug("rm tmp conf")
	err := os.Remove(r.tmpConf.Name())
	if err != nil {
		r.lg.Error(
			"remove tmp config",
			zap.String("tmp-conf-name", r.tmpConf.Name()),
			zap.Error(err),
		)
	}
}

// Sets replset files that have to be copied to the target during the restore.
// For non-incremental backups it's just the content of backups files (data) and
// journals. For the incrementals, it will gather files from preceding backups
// traveling back in time from the target backup up to the closest base.
// `Off == -1 && Len == -1` means the file remains unchanged since the last
// backup and there is no data in this backup. We need such info in
// the target backup to know which files from preceding backups should be
// restored. Only files listed in the target backup will be restored.
//
// The restore should be done in reverse order. Applying files (diffs)
// starting from the base and moving forward in time up to the target backup.
//
// Additionally total uncompressed backup size for RS is callculated
// in this method.
func (r *PhysRestore) setBcpFiles(ctx context.Context) error {
	bcp := r.bcp

	setName := MakeReverseRSMapFunc(r.rsMap)(r.nodeInfo.SetName)
	rs := getRS(bcp, setName)
	if rs == nil {
		return errors.Errorf("no data in the backup for the replica set %s", setName)
	}

	if version.HasFilelistFile(bcp.PBMVersion) {
		filelistPath := path.Join(bcp.Name, setName, backup.FilelistName)
		rdr, err := r.bcpStg.SourceReader(filelistPath)
		if err != nil {
			return errors.Wrapf(err, "open filelist %q", filelistPath)
		}
		defer rdr.Close()

		filelist, err := backup.ReadFilelist(rdr)
		rdr.Close()
		if err != nil {
			return errors.Wrap(err, "parse filelist")
		}

		rs.Files = filelist
	}

	targetFiles := make(map[string]bool)
	for _, f := range append(rs.Files, rs.Journal...) {
		targetFiles[f.Name] = false
	}

	r.bcpSizeRS = rs.SizeUncompressed

	for {
		data := files{
			BcpName: bcp.Name,
			Cmpr:    bcp.Compression,
			Data:    []backup.File{},
		}
		// todo: can be removed or at least refactored
		// PBM-1058
		var is1058 bool
		for _, f := range append(rs.Files, rs.Journal...) {
			if _, ok := targetFiles[f.Name]; ok && f.Off >= 0 && f.Len >= 0 {
				data.Data = append(data.Data, f)
				targetFiles[f.Name] = true

				if data.dbpath == "" {
					is1058, data.dbpath = findDBpath(f.Name)
				}
			}
		}
		if is1058 {
			r.lg.Debug(
				"issue PBM-1058 detected in backup",
				zap.String("backupName", bcp.Name),
				zap.String("dbpath", data.dbpath),
			)
		}

		r.files = append(r.files, data)

		if bcp.SrcBackup == "" {
			// if base backup doesn't have size, we cannot calculate total size
			if rs.SizeUncompressed == 0 {
				r.bcpSizeRS = 0 // zero is used as the flag
			}
			break
		}

		r.lg.Debug(
			"get source backup",
			zap.String("sourceBackup", bcp.SrcBackup),
		)
		var err error
		bcp, err = r.bcpRepo.Get(ctx, bcp.SrcBackup)
		if err != nil {
			return errors.Wrapf(err, "get source backup")
		}
		rs = getRS(bcp, setName)
		r.bcpSizeRS += rs.SizeUncompressed

		// todo: remove file list check, and extract this into method
		if version.HasFilelistFile(bcp.PBMVersion) {
			filelistPath := path.Join(bcp.Name, setName, backup.FilelistName)
			rdr, err := r.bcpStg.SourceReader(filelistPath)
			if err != nil {
				return errors.Wrapf(err, "open filelist %q", filelistPath)
			}
			defer rdr.Close()

			filelist, err := backup.ReadFilelist(rdr)
			rdr.Close()
			if err != nil {
				return errors.Wrap(err, "parse filelist")
			}

			rs.Files = filelist
		}
	}

	// Directories only. Incremental $backupCusor returns collections that
	// were created but haven't ended up in the checkpoint yet in the format
	// if they don't belong to this backup (see PBM-1063). PBM doesn't copy
	// such files. But they are already in WT metadata. PSMDB (WT) handles
	// this by creating such files during the start. But fails to do so if
	// it runs with `directoryPerDB` option. Namely fails to create a directory
	// for the collections. So we have to detect and create these directories
	// during the restore.
	var dirs []backup.File
	dirsm := make(map[string]struct{})
	for f, was := range targetFiles {
		if !was {
			dir := path.Dir(f)
			if _, ok := dirsm[dir]; dir != "." && !ok {
				dirs = append(dirs, backup.File{
					Name: f,
					Off:  -1,
					Len:  -1,
					Size: -1,
				})
				dirsm[dir] = struct{}{}
			}
		}
	}

	if len(dirs) > 0 {
		r.files = append(r.files, files{
			BcpName: bcpDir,
			Data:    dirs,
		})
	}

	return nil
}

// Checks if dbpath exists in the file name (affected by PBM-1058) and
// returns it.
// We suppose that "journal" will always be present in the backup and it is
// always in the dbpath root and doesn't contain subdirs, only files. Having
// a leading `/` indicates that restore was affected by PBM-1058 but only
// with journal files we may detect the exact prefix.
func findDBpath(fname string) (bool, string) {
	if !strings.HasPrefix(fname, "/") {
		return false, ""
	}

	is := true
	d, _ := path.Split(fname)
	prefix := ""
	if strings.HasSuffix(d, "/journal/") {
		prefix = path.Dir(d[0 : len(d)-1])
	}
	if prefix != "" && !strings.HasSuffix(prefix, "/") {
		prefix += "/"
	}

	return is, prefix
}

func getRS(bcp *backup.BackupMeta, rs string) *backup.BackupReplset {
	for _, r := range bcp.Replsets {
		if r.Name == rs {
			return &r
		}
	}
	return nil
}

func (r *PhysRestore) prepareBackup(ctx context.Context, backupName string) error {
	var err error
	r.bcp, err = r.bcpRepo.Get(ctx, backupName)
	// todo: we don't need this handling, backup should be in db
	// if errors.Is(err, errors.ErrNotFound) {
	// 	r.bcp, err = GetMetaFromStore(r.stg, backupName)
	// }
	if err != nil {
		return errors.Wrap(err, "get backup metadata")
	}
	// todo: cannot happened remove it
	if r.bcp == nil {
		return errors.New("snapshot name doesn't set")
	}
	// r.bcpStg, err = util.StorageWithDownloaderFromConfig(
	// 	&r.bcp.Store.StorageConf, r.confOpts, r.nodeInfo.Me, log.LogEventFromContext(ctx))
	// if err != nil {
	// 	return errors.Wrap(err, "get backup storage")
	// }
	//

	err = r.repo.SetBackup(r.name, r.bcp.Name)
	if err != nil {
		return errors.Wrap(err, "set backup name")
	}

	// todo: move validation befoer
	if r.bcp.Status != backup.StatusDone {
		return errors.Errorf("backup wasn't successful: status: %s, error: %s", r.bcp.Status, r.bcp.Error)
	}

	if !version.CompatibleWith(r.bcp.PBMVersion, version.BreakingChangesMap[r.bcp.Type]) {
		return errors.Errorf("backup version (v%s) is not compatible with PBM v%s",
			r.bcp.PBMVersion, version.Current().Version)
	}

	mgoV, err := version.GetMongoVersion(ctx, r.node)
	if err != nil || len(mgoV.Version) < 1 {
		return errors.Wrap(err, "define mongo version")
	}

	if semver.Compare(majmin(r.bcp.MongoVersion), majmin(mgoV.VersionString)) != 0 {
		return errors.Errorf("backup's Mongo version (%s) is not compatible with Mongo %s",
			r.bcp.MongoVersion, mgoV.VersionString)
	}

	mv, err := r.checkMongod(r.bcp.MongoVersion)
	if err != nil {
		return errors.Wrap(err, "check mongod binary")
	}
	r.lg.Debug("mongod binary: %s, version: %s",
		zap.String("mongodVer", r.mongod),
		zap.String("mongodBackupVer", mv),
	)

	err = r.setBcpFiles(ctx)
	if err != nil {
		return errors.Wrap(err, "get data for restore")
	}

	// todo: not necessary probably
	s, err := topo.ClusterMembers(ctx, r.leadConn.MongoClient())
	if err != nil {
		return errors.Wrap(err, "get cluster members")
	}

	mapRevRS := MakeReverseRSMapFunc(r.rsMap)
	fl := make(map[string]topo.Shard, len(s))
	for _, rs := range s {
		fl[mapRevRS(rs.RS)] = rs
	}

	var nors []string
	for _, sh := range r.bcp.Replsets {
		if _, ok := fl[sh.Name]; !ok {
			nors = append(nors, sh.Name)
		}
	}

	if len(nors) > 0 {
		return errors.Errorf("extra/unknown replica set found in the backup: %s", strings.Join(nors, ","))
	}

	setName := mapRevRS(r.nodeInfo.SetName)

	var ok bool
	for _, v := range r.bcp.Replsets {
		if v.Name == setName {
			ok = true
			break
		}
	}
	if !ok {
		if r.nodeInfo.IsLeader() {
			// return ErrNoDataForConfigsvr
		}
		// return ErrNoDataForShard
	}

	return nil
}

// ensure mongod for internal restarts is available and matches
// the backup's version
//
//nolint:nonamedreturns
func (r *PhysRestore) checkMongod(needVersion string) (version string, err error) {
	cmd := exec.Command(r.mongod, "--version")

	stderr := &bytes.Buffer{}
	stdout := &bytes.Buffer{}

	cmd.Stderr = stderr
	cmd.Stdout = stdout

	err = cmd.Run()
	if err != nil {
		return "", errors.Errorf("run: %v. stderr: %s", err, stderr)
	}

	_, v, ok := strings.Cut(strings.Split(stdout.String(), "\n")[0], "db version ")
	if !ok {
		return "", errors.Errorf("parse version from output %s", stdout.String())
	}

	if semver.Compare(majmin(needVersion), majmin(v)) != 0 {
		return "", errors.Errorf("backup's Mongo version (%s) is not compatible with mongod %s", needVersion, v)
	}

	return v, nil
}

// MarkFailed sets the restore and rs state as failed with the given message
func (r *PhysRestore) MarkFailed(e error) {
	// r.log.Error("mark error during restore: %v", e)
	//
	// err := storage.RetryableWrite(r.stg,
	// 	r.syncPathNode+"."+string(defs.StatusError), errStatus(e))
	// if err != nil {
	// 	r.log.Error("write error state `%v` to storage: %v", e, err)
	// }
	//
	// // At some point, every node will try to set an rs and cluster state
	// // (in `toState` method).
	// // Here we are not aware of partlyDone etc so leave it to the `toState`.
	// if r.checkForRSLevelErr() {
	// 	r.log.Debug("set error on rs level")
	// 	serr := storage.RetryableWrite(r.stg,
	// 		r.syncPathRS+"."+string(defs.StatusError), errStatus(e))
	// 	if serr != nil {
	// 		r.log.Error("MarkFailed: write replset error state `%v`: %v", e, serr)
	// 	}
	// }
	// if r.nodeInfo.IsLeader() && r.checkForClusterLevelErr() {
	// 	r.log.Debug("set error on cluster level")
	// 	serr := storage.RetryableWrite(r.stg,
	// 		r.syncPathCluster+"."+string(defs.StatusError), errStatus(e))
	// 	if serr != nil {
	// 		r.log.Error("MarkFailed: write cluster error state `%v`: %v", e, serr)
	// 	}
	// }
}

func (r *PhysRestore) MarkAsFallback() error {
	// 	r.log.Debug("set fallback error on cluster level")
	// 	err := storage.RetryableWrite(r.stg,
	// 		r.syncPathCluster+"."+string(defs.StatusError), errStatus(errors.New("fallback is applied")))
	// 	if err != nil {
	// 		r.log.Error("write cluster error state for fallback: %v", err)
	// 		// lets try to create restore meta
	// 	}
	//
	// 	mf := filepath.Join(defs.PhysRestoresDir, r.name) + ".json"
	// 	_, err = r.stg.FileStat(mf)
	// 	if err != nil {
	// 		return errors.Errorf("file stat %s: %v", mf, err)
	// 	}
	//
	// 	var meta *RestoreMeta
	// 	src, err := r.stg.SourceReader(mf)
	// 	if err != nil {
	// 		return errors.Errorf("get file %s: %v", mf, err)
	// 	}
	// 	err = json.NewDecoder(src).Decode(&meta)
	// 	if err != nil {
	// 		return errors.Wrap(err, "decode meta")
	// 	}
	//
	// 	meta.Status = defs.StatusError
	// 	meta.Error = "fallback strategy is applied"
	//
	// 	buf, err := json.MarshalIndent(meta, "", "\t")
	// 	if err != nil {
	// 		return errors.Wrapf(err, "encode restore meta")
	// 	}
	// 	err = storage.RetryableWrite(r.stg, mf, buf)
	// 	if err != nil {
	// 		return errors.Wrap(err, "write restore meta")
	// 	}
	//
	return nil
}

func GetMongodConfig(mongodCfg string) (*topo.MongodOpts, error) {
	mOpts := &topo.MongodOpts{}
	buf, err := os.ReadFile(mongodCfg)
	if err != nil {
		return nil, errors.Wrap(err, "unable to read mongod config file")
	}
	err = yaml.UnmarshalStrict(buf, mOpts)
	if err != nil {
		return nil, errors.Wrap(err, "unable to unmarshal mongod config file")
	}
	return mOpts, nil
}

// todo: implement this
// GetNumParallelFiles is the number of files to copy concurrently during
// physical restore. Defaults to 1 (sequential) when unset in the config.
func (r *PhysRestore) GetNumParallelFiles() int {
	// if r.bcpStg.Type() != storage.Filesystem {
	// 	// there's no parallelism for cloud storage on this level
	// 	return 1
	// }
	// if r.numParallelFiles > 0 {
	// 	return r.numParallelFiles
	// }
	// return r.confOpts.GetNumParallelFiles()
	return 1
}

// todo: convert to method
// moveAll moves fromDir content (files and dirs) to toDir content.
// It ignores all files/dirs specified within toIgnore slice.
func moveAll(lg *zap.Logger, fromDir, toDir string, toIgnore []string) error {
	d, err := os.Open(fromDir)
	if err != nil {
		return errors.Wrap(err, "open dir")
	}
	defer d.Close()

	names, err := d.Readdirnames(-1)
	if err != nil {
		return errors.Wrap(err, "read file names")
	}
	for _, n := range names {
		if slices.Contains(toIgnore, n) {
			continue
		}
		err = os.Rename(filepath.Join(fromDir, n), filepath.Join(toDir, n))
		if err != nil {
			return errors.Wrapf(err, "move %s", n)
		}
		lg.Debug(
			"move to directory",
			zap.String("targetDir", toDir),
			zap.String("sourceName", n),
		)
	}
	return nil
}

// todo: convert to method
// removeAll removes all files and directories from specified dir.
// It ignores files selected with filesSkipRules parameter.
func removeAll(dir string, lg *zap.Logger, fileSkipRules ...fileSkipRule) error {
	d, err := os.Open(dir)
	if err != nil {
		return errors.Wrap(err, "open dir")
	}
	defer d.Close()

	names, err := d.Readdirnames(-1)
	if err != nil {
		return errors.Wrap(err, "read file names")
	}
	for _, n := range names {
		if isFileToSkip(n, fileSkipRules...) {
			continue
		}
		err = os.RemoveAll(filepath.Join(dir, n))
		if err != nil {
			return errors.Wrapf(err, "remove '%s'", n)
		}
		lg.Debug("remove path", zap.String("file", filepath.Join(dir, n)))
	}
	return nil
}

// todo: convert to method
// removeInternalMongoLogs removes internal mongod logs from directory.
// It'll remove everything that starts with 'pbm.restore.log'
func removeInternalMongoLogs(lg *zap.Logger, dir string) error {
	d, err := os.Open(dir)
	if err != nil {
		return errors.Wrap(err, "open dir")
	}
	defer d.Close()

	names, err := d.Readdirnames(-1)
	if err != nil {
		return errors.Wrap(err, "read file names")
	}
	for _, n := range names {
		if isInternalMongoLog(n) {
			err = os.RemoveAll(filepath.Join(dir, n))
			if err != nil {
				return errors.Wrapf(err, "remove '%s", n)
			}

			lg.Debug(
				"remove internal log file",
				zap.String("logName", filepath.Join(dir, n)),
			)
		}
	}

	return nil
}

// isInternalMongoLog checks whether the file with the name f
// is internal mongo log file
func isInternalMongoLog(f string) bool {
	return strings.HasPrefix(f, internalMongodLog)
}

type fileSkipRule func(string) bool

// isFileToSkip for the given file name f and the given set of skip rules: skipRules,
// function returns true if at least one rule is satisfied. In case when all rules
// are false it returns false, which means that file shouldn't be skipped.
func isFileToSkip(f string, skipRules ...fileSkipRule) bool {
	for _, rule := range skipRules {
		if rule(f) {
			return true
		}
	}
	return false
}

func getInternalLogFileSkipRule() fileSkipRule {
	return func(f string) bool {
		return isInternalMongoLog(f)
	}
}

func getFallbackSyncFileSkipRule() fileSkipRule {
	return func(f string) bool {
		return f == fallbackDir
	}
}

func majmin(v string) string {
	if len(v) == 0 {
		return v
	}

	if v[0] != 'v' {
		v = "v" + v
	}

	return semver.MajorMinor(v)
}
