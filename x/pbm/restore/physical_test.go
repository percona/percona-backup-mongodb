package restore

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path"
	"path/filepath"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
	"go.uber.org/zap/zaptest/observer"
	"gopkg.in/yaml.v2"

	"github.com/percona/percona-backup-mongodb/x/pbm/backup"
	"github.com/percona/percona-backup-mongodb/x/pbm/compress"
	"github.com/percona/percona-backup-mongodb/x/pbm/config"
	fsconfig "github.com/percona/percona-backup-mongodb/x/pbm/config/fs"
	"github.com/percona/percona-backup-mongodb/x/pbm/connect"
	"github.com/percona/percona-backup-mongodb/x/pbm/defs"
	"github.com/percona/percona-backup-mongodb/x/pbm/errors"
	"github.com/percona/percona-backup-mongodb/x/pbm/status"
	"github.com/percona/percona-backup-mongodb/x/pbm/storage"
	"github.com/percona/percona-backup-mongodb/x/pbm/storage/fs"
	"github.com/percona/percona-backup-mongodb/x/pbm/topo"
	"github.com/percona/percona-backup-mongodb/x/pbm/version"
)

const mongoImage = "percona/percona-server-mongodb:8.0"

func TestCheckBackup(t *testing.T) {
	current := version.Current().Version

	for _, tc := range []struct {
		name    string
		bcp     backup.BackupMeta
		wantErr string // part of the error message, empty if the backup is valid
	}{
		{
			name: "done physical backup",
			bcp:  backup.BackupMeta{Type: defs.PhysicalBackup, Status: backup.StatusDone, PBMVersion: current},
		},
		{
			name: "physical backup from an old PBM version",
			bcp:  backup.BackupMeta{Type: defs.PhysicalBackup, Status: backup.StatusDone, PBMVersion: "2.0.0"},
		},
		{
			name: "incremental backup from the first compatible PBM version",
			bcp:  backup.BackupMeta{Type: defs.IncrementalBackup, Status: backup.StatusDone, PBMVersion: "2.1.0"},
		},
		{
			name:    "incremental backup from an incompatible PBM version",
			bcp:     backup.BackupMeta{Type: defs.IncrementalBackup, Status: backup.StatusDone, PBMVersion: "2.0.0"},
			wantErr: "backup version (v2.0.0) is not compatible",
		},
		{
			name:    "logical backup",
			bcp:     backup.BackupMeta{Type: defs.LogicalBackup, Status: backup.StatusDone, PBMVersion: current},
			wantErr: "backup type logical is not supported",
		},
		{
			name:    "external backup",
			bcp:     backup.BackupMeta{Type: defs.ExternalBackup, Status: backup.StatusDone, PBMVersion: current},
			wantErr: "backup type external is not supported",
		},
		{
			name:    "backup in progress",
			bcp:     backup.BackupMeta{Type: defs.PhysicalBackup, Status: backup.StatusInProgress, PBMVersion: current},
			wantErr: "status: inProgress",
		},
		{
			name: "failed backup reports its error",
			bcp: backup.BackupMeta{
				Type:       defs.PhysicalBackup,
				Status:     backup.StatusError,
				Error:      "disk is full",
				PBMVersion: current,
			},
			wantErr: "status: error, error: disk is full",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := checkBackup(&tc.bcp)
			if tc.wantErr == "" {
				if err != nil {
					t.Fatalf("checkBackup: %v", err)
				}
				return
			}
			if err == nil {
				t.Fatalf("checkBackup: got nil, want=%s", tc.wantErr)
			}
			if !strings.Contains(err.Error(), tc.wantErr) {
				t.Errorf("checkBackup: got %q, want=%s", err, tc.wantErr)
			}
		})
	}
}

func TestCheckReplsets(t *testing.T) {
	for _, tc := range []struct {
		name    string
		bcp     []string // replica sets in the backup
		cluster []string // replica set of each agent, empty if it has no mongod
		rsMap   map[string]string
		wantErr string // empty if the replica sets match
	}{
		{
			name:    "same replica sets",
			bcp:     []string{"cfg", "rs1"},
			cluster: []string{"rs1", "rs1", "cfg", ""},
		},
		{
			name:    "shards are missing in the backup",
			bcp:     []string{"cfg", "rs1"},
			cluster: []string{"rs3", "cfg", "rs2", "rs1", "rs2"},
			wantErr: "no data in the backup for the replica sets: rs2, rs3",
		},
		{
			name:    "shards are missing in the cluster",
			bcp:     []string{"rs3", "cfg", "rs2", "rs1"},
			cluster: []string{"cfg", "rs1"},
			wantErr: "replica sets from the backup are not in the cluster: rs2, rs3",
		},
		{
			name:    "mapped names",
			bcp:     []string{"cfg", "source"},
			cluster: []string{"cfg", "target"},
			rsMap:   map[string]string{"source": "target"},
		},
		{
			name:    "swapped names",
			bcp:     []string{"rs1", "rs2"},
			cluster: []string{"rs1", "rs2"},
			rsMap:   map[string]string{"rs1": "rs2", "rs2": "rs1"},
		},
		{
			name:    "different names without the mapping",
			bcp:     []string{"cfg", "source"},
			cluster: []string{"cfg", "target"},
			wantErr: "no data in the backup for the replica sets: target",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			bcp := &backup.BackupMeta{}
			for _, rs := range tc.bcp {
				bcp.Replsets = append(bcp.Replsets, backup.BackupReplset{Name: rs})
			}
			var members []status.AgentInfo
			for _, rs := range tc.cluster {
				members = append(members, status.AgentInfo{MongoInfo: status.MongoInfo{SetName: rs}})
			}

			var got string
			if err := checkReplsets(bcp, members, tc.rsMap); err != nil {
				got = err.Error()
			}
			if got != tc.wantErr {
				t.Errorf("checkReplsets error = %q, want %q", got, tc.wantErr)
			}
		})
	}
}

func TestResolveBcpFiles(t *testing.T) {
	lg := zap.NewNop()
	const rsName = "rs0"
	mCfg := &mongoCfg{nodeInfo: &topo.NodeInfo{SetName: rsName}}

	t.Run("physical backup", func(t *testing.T) {
		t.Run("files are read from the filelist", func(t *testing.T) {
			env := newBcpEnv(t)
			list := backup.Filelist{
				{Name: "WiredTiger", Size: 10},
				{Name: "db/collection-1.wt", Size: 20},
				{Name: "journal/WiredTigerLog.1", Size: 30},
			}
			bcp := env.addBackup(t, "bcp", "", rsName, 60, list)

			got, size, err := env.svc.resolveBcpFiles(t.Context(), lg, env.stg, mCfg, &restoreCfg{}, bcp)
			if err != nil {
				t.Fatalf("resolveBcpFiles: %v", err)
			}
			want := []files{{BcpName: "bcp", Cmpr: compress.CompressionTypeS2, Data: list}}
			if !reflect.DeepEqual(got, want) {
				t.Errorf("files = %+v, want %+v", got, want)
			}
			if size != 60 {
				t.Errorf("size = %d, want 60", size)
			}
		})

		t.Run("files and journal are read from the metadata of an old backup", func(t *testing.T) {
			env := newBcpEnv(t)
			data := backup.File{Name: "WiredTiger", Size: 10}
			journal := backup.File{Name: "journal/WiredTigerLog.1", Size: 30}
			bcp := &backup.BackupMeta{
				Name:       "bcp",
				PBMVersion: "2.4.0", // the last one without the filelist
				Replsets: []backup.BackupReplset{{
					Name:             rsName,
					Files:            []backup.File{data},
					Journal:          []backup.File{journal},
					SizeUncompressed: 40,
				}},
			}

			got, size, err := env.svc.resolveBcpFiles(t.Context(), lg, env.stg, mCfg, &restoreCfg{}, bcp)
			if err != nil {
				t.Fatalf("resolveBcpFiles: %v", err)
			}
			want := []files{{BcpName: "bcp", Data: []backup.File{data, journal}}}
			if !reflect.DeepEqual(got, want) {
				t.Errorf("files = %+v, want %+v", got, want)
			}
			if size != 40 {
				t.Errorf("size = %d, want 40", size)
			}
		})

		t.Run("dbpath prefix is detected from the journal", func(t *testing.T) {
			env := newBcpEnv(t)
			bcp := env.addBackup(t, "bcp", "", rsName, 40, backup.Filelist{
				{Name: "/data/db/WiredTiger", Size: 10},
				{Name: "/data/db/journal/WiredTigerLog.1", Size: 30},
			})

			got, _, err := env.svc.resolveBcpFiles(t.Context(), lg, env.stg, mCfg, &restoreCfg{}, bcp)
			if err != nil {
				t.Fatalf("resolveBcpFiles: %v", err)
			}
			if len(got) != 1 {
				t.Fatalf("got %d entries, want 1: %+v", len(got), got)
			}
			if got[0].dbpath != "/data/db/" {
				t.Errorf("dbpath = %q, want %q", got[0].dbpath, "/data/db/")
			}
		})
	})

	t.Run("incremental backup", func(t *testing.T) {
		t.Run("chain is resolved from the target to the base", func(t *testing.T) {
			env := newBcpEnv(t)
			env.addBackup(t, "base", "", rsName, 100, backup.Filelist{
				{Name: "changed.wt", Size: 50},
				{Name: "unchanged.wt", Size: 30},
				{Name: "dropped.wt", Size: 20},
			})
			env.addBackup(t, "inc1", "base", rsName, 10, backup.Filelist{
				{Name: "changed.wt", Off: 0, Len: 10, Size: 50},
				unchanged("unchanged.wt"),
				{Name: "dropped.wt", Off: 0, Len: 5, Size: 20},
			})
			target := env.addBackup(t, "inc2", "inc1", rsName, 7, backup.Filelist{
				{Name: "changed.wt", Off: 10, Len: 5, Size: 50},
				unchanged("unchanged.wt"),
				{Name: "new.wt", Off: 0, Len: 2, Size: 2},
			})

			got, size, err := env.svc.resolveBcpFiles(t.Context(), lg, env.stg, mCfg, &restoreCfg{}, target)
			if err != nil {
				t.Fatalf("resolveBcpFiles: %v", err)
			}
			// dropped.wt isn't in the target, so it must not come from any backup
			want := []files{
				{BcpName: "inc2", Cmpr: compress.CompressionTypeS2, Data: []backup.File{
					{Name: "changed.wt", Off: 10, Len: 5, Size: 50},
					{Name: "new.wt", Off: 0, Len: 2, Size: 2},
				}},
				{BcpName: "inc1", Cmpr: compress.CompressionTypeS2, Data: []backup.File{
					{Name: "changed.wt", Off: 0, Len: 10, Size: 50},
				}},
				{BcpName: "base", Cmpr: compress.CompressionTypeS2, Data: []backup.File{
					{Name: "changed.wt", Size: 50},
					{Name: "unchanged.wt", Size: 30},
				}},
			}
			if !reflect.DeepEqual(got, want) {
				t.Errorf("files = %+v, want %+v", got, want)
			}
			if size != 117 {
				t.Errorf("size = %d, want 117", size)
			}
		})

		t.Run("size is zero if the base has no size", func(t *testing.T) {
			env := newBcpEnv(t)
			env.addBackup(t, "base", "", rsName, 0, backup.Filelist{{Name: "a.wt", Size: 50}})
			target := env.addBackup(t, "inc1", "base", rsName, 10, backup.Filelist{
				{Name: "a.wt", Off: 0, Len: 10, Size: 50},
			})

			_, size, err := env.svc.resolveBcpFiles(t.Context(), lg, env.stg, mCfg, &restoreCfg{}, target)
			if err != nil {
				t.Fatalf("resolveBcpFiles: %v", err)
			}
			if size != 0 {
				t.Errorf("size = %d, want 0", size)
			}
		})

		t.Run("directories of files without data are listed last", func(t *testing.T) {
			env := newBcpEnv(t)
			env.addBackup(t, "base", "", rsName, 50, backup.Filelist{{Name: "db1/a.wt", Size: 50}})
			target := env.addBackup(t, "inc1", "base", rsName, 10, backup.Filelist{
				unchanged("db1/a.wt"),
				// not in any backup of the chain
				unchanged("db2/b.wt"),
				unchanged("db2/c.wt"),
				unchanged("root.wt"),
			})

			got, _, err := env.svc.resolveBcpFiles(t.Context(), lg, env.stg, mCfg, &restoreCfg{}, target)
			if err != nil {
				t.Fatalf("resolveBcpFiles: %v", err)
			}
			if len(got) != 3 {
				t.Fatalf("got %d entries, want 3 (inc1, base, dirs): %+v", len(got), got)
			}
			dirs := got[2]
			if dirs.BcpName != bcpDir {
				t.Errorf("last entry = %q, want %q", dirs.BcpName, bcpDir)
			}
			// one entry per directory, carried by any of its files
			if len(dirs.Data) != 1 || path.Dir(dirs.Data[0].Name) != "db2" {
				t.Errorf("directories = %+v, want only db2", dirs.Data)
			}
		})

		t.Run("missing source backup", func(t *testing.T) {
			env := newBcpEnv(t)
			target := env.addBackup(t, "inc1", "base", rsName, 10, backup.Filelist{{Name: "a.wt"}})

			_, _, err := env.svc.resolveBcpFiles(t.Context(), lg, env.stg, mCfg, &restoreCfg{}, target)
			if !errors.Is(err, backup.ErrNotFound) {
				t.Errorf("err = %v, want %v", err, backup.ErrNotFound)
			}
		})

		t.Run("replica set is not in the source backup", func(t *testing.T) {
			env := newBcpEnv(t)
			env.addBackup(t, "base", "", "other", 50, backup.Filelist{{Name: "a.wt", Size: 50}})
			target := env.addBackup(t, "inc1", "base", rsName, 10, backup.Filelist{{Name: "a.wt", Len: 10, Size: 50}})

			_, _, err := env.svc.resolveBcpFiles(t.Context(), lg, env.stg, mCfg, &restoreCfg{}, target)
			wantErr := "no data in the source backup base for the replica set rs0"
			if err == nil || !strings.Contains(err.Error(), wantErr) {
				t.Errorf("err = %v, want it to contain %q", err, wantErr)
			}
		})
	})

	t.Run("replica set", func(t *testing.T) {
		t.Run("name is mapped to the one in the backup", func(t *testing.T) {
			env := newBcpEnv(t)
			list := backup.Filelist{{Name: "a.wt", Size: 50}}
			bcp := env.addBackup(t, "bcp", "", "source", 50, list)
			rCfg := &restoreCfg{rsMap: map[string]string{"source": rsName}}

			got, _, err := env.svc.resolveBcpFiles(t.Context(), lg, env.stg, mCfg, rCfg, bcp)
			if err != nil {
				t.Fatalf("resolveBcpFiles: %v", err)
			}
			want := []files{{BcpName: "bcp", Cmpr: compress.CompressionTypeS2, Data: list}}
			if !reflect.DeepEqual(got, want) {
				t.Errorf("files = %+v, want %+v", got, want)
			}
		})

		t.Run("not in the backup", func(t *testing.T) {
			env := newBcpEnv(t)
			bcp := env.addBackup(t, "bcp", "", "other", 50, backup.Filelist{{Name: "a.wt"}})

			_, _, err := env.svc.resolveBcpFiles(t.Context(), lg, env.stg, mCfg, &restoreCfg{}, bcp)
			if err == nil || !strings.Contains(err.Error(), "no data in the backup for the replica set rs0") {
				t.Errorf("err = %v, want no data for rs0", err)
			}
		})
	})

	t.Run("missing filelist", func(t *testing.T) {
		env := newBcpEnv(t)
		bcp := env.addBackup(t, "bcp", "", rsName, 50, backup.Filelist{{Name: "a.wt"}})
		if err := env.stg.Delete(path.Join("bcp", rsName, backup.FilelistName)); err != nil {
			t.Fatalf("delete filelist: %v", err)
		}

		_, _, err := env.svc.resolveBcpFiles(t.Context(), lg, env.stg, mCfg, &restoreCfg{}, bcp)
		if err == nil || !strings.Contains(err.Error(), "open filelist") {
			t.Errorf("err = %v, want open filelist error", err)
		}
	})

	// testdata/backups holds the metadata and the rs2 filelists of real backups
	// made by PBM 2.18.0 on PSMDB 8.0. Only the backup names are changed.
	t.Run("real backups", func(t *testing.T) {
		env := newBcpEnv(t)
		env.loadBackups(t, "testdata/backups", "physical", "inc-base", "inc-1", "inc-2")
		mCfg := &mongoCfg{nodeInfo: &topo.NodeInfo{SetName: "rs2"}}

		type entry struct {
			bcpName  string
			numFiles int
		}
		for _, tc := range []struct {
			bcpName  string
			want     []entry
			wantSize int64
		}{
			{
				bcpName:  "physical",
				want:     []entry{{"physical", 65}},
				wantSize: 210984423,
			},
			{
				bcpName:  "inc-base",
				want:     []entry{{"inc-base", 65}},
				wantSize: 210984417,
			},
			// Increments also list collections which have no data in the whole
			// chain (PBM-1063). They are in the dbpath root, so there are no
			// directories to create.
			{
				bcpName:  "inc-1",
				want:     []entry{{"inc-1", 10}, {"inc-base", 65}},
				wantSize: 630672030,
			},
			{
				bcpName:  "inc-2",
				want:     []entry{{"inc-2", 10}, {"inc-1", 10}, {"inc-base", 65}},
				wantSize: 1259996865,
			},
		} {
			t.Run(tc.bcpName, func(t *testing.T) {
				bcp, err := env.svc.bcpRepo.Get(t.Context(), tc.bcpName)
				if err != nil {
					t.Fatalf("get backup: %v", err)
				}

				bcpFiles, size, err := env.svc.resolveBcpFiles(t.Context(), lg, env.stg, mCfg, &restoreCfg{}, bcp)
				if err != nil {
					t.Fatalf("resolveBcpFiles: %v", err)
				}
				var got []entry
				for _, f := range bcpFiles {
					got = append(got, entry{f.BcpName, len(f.Data)})
				}
				if !slices.Equal(got, tc.want) {
					t.Errorf("files per backup = %v, want %v", got, tc.want)
				}
				if size != tc.wantSize {
					t.Errorf("size = %d, want %d", size, tc.wantSize)
				}
			})
		}
	})
}

func TestResolveCfgParams(t *testing.T) {
	const me = "rs1-node1:27017"
	mCfg := &mongoCfg{nodeInfo: &topo.NodeInfo{Me: me}}

	physSvc := &PhysSvc{}

	t.Run("defaults", func(t *testing.T) {
		want := &restoreCfg{
			mongod:                "mongod",
			mongodShutdownTimeout: config.DefaultMongodShutdownTimeout,
			numParallelFiles:      1,
		}
		for _, tc := range []struct {
			name string
			cfg  *config.Config
		}{
			{
				name: "no restore and filesystem sections",
				cfg:  &config.Config{},
			},
			{
				name: "empty restore and filesystem sections",
				cfg: &config.Config{
					Restore: &config.RestoreConf{},
					Storage: config.StorageConf{Filesystem: &fsconfig.Config{}},
				},
			},
		} {
			t.Run(tc.name, func(t *testing.T) {
				got := physSvc.resolveCfgParams(mCfg, tc.cfg, &Options{})
				if !reflect.DeepEqual(got, want) {
					t.Errorf("resolveCfgParams = %+v, want %+v", got, want)
				}
			})
		}
	})

	t.Run("config overrides defaults", func(t *testing.T) {
		cfg := &config.Config{
			Restore: &config.RestoreConf{
				MongodLocation:    "/usr/bin/mongod",
				MongodShutdownSec: 90,
				NumParallelFiles:  3,
			},
			Storage: config.StorageConf{
				Filesystem: &fsconfig.Config{RestoreBuffSize: 1024 * 1024},
			},
		}
		got := physSvc.resolveCfgParams(mCfg, cfg, &Options{})
		want := &restoreCfg{
			mongod:                "/usr/bin/mongod",
			mongodShutdownTimeout: 90 * time.Second,
			bufSize:               1024 * 1024,
			numParallelFiles:      3,
		}
		if !reflect.DeepEqual(got, want) {
			t.Errorf("resolveCfgParams = %+v, want %+v", got, want)
		}
	})

	t.Run("options override config", func(t *testing.T) {
		rsMap := map[string]string{"source": "target"}
		cfg := &config.Config{Restore: &config.RestoreConf{NumParallelFiles: 3}}
		got := physSvc.resolveCfgParams(mCfg, cfg, &Options{NumParallelFiles: 7, RSMap: rsMap})
		if got.numParallelFiles != 7 {
			t.Errorf("numParallelFiles = %d, want 7", got.numParallelFiles)
		}
		if !reflect.DeepEqual(got.rsMap, rsMap) {
			t.Errorf("rsMap = %v, want %v", got.rsMap, rsMap)
		}
	})

	t.Run("mongod location map", func(t *testing.T) {
		for _, tc := range []struct {
			name     string
			location string
			locMap   map[string]string
			want     string
		}{
			{
				name:     "node entry overrides the common location",
				location: "/usr/bin/mongod",
				locMap:   map[string]string{me: "/node/mongod"},
				want:     "/node/mongod",
			},
			{
				name:   "node entry without the common location",
				locMap: map[string]string{me: "/node/mongod"},
				want:   "/node/mongod",
			},
			{
				name:     "entry of another node is ignored",
				location: "/usr/bin/mongod",
				locMap:   map[string]string{"rs1-node2:27017": "/node/mongod"},
				want:     "/usr/bin/mongod",
			},
		} {
			t.Run(tc.name, func(t *testing.T) {
				cfg := &config.Config{Restore: &config.RestoreConf{
					MongodLocation:    tc.location,
					MongodLocationMap: tc.locMap,
				}}
				got := physSvc.resolveCfgParams(mCfg, cfg, &Options{})
				if got.mongod != tc.want {
					t.Errorf("mongod = %q, want %q", got.mongod, tc.want)
				}
			})
		}
	})
}

func TestNodeShutdown(t *testing.T) {
	// less than 15 seconds, which mongod waits by default before it shuts down
	const shutdownTimeout = 10 * time.Second

	for _, tc := range []struct {
		name string
		size int
	}{
		{name: "primary without secondaries", size: 1},
		{name: "all replica set members at the same time", size: 3},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			rs := startMongoRS(t, tc.size, true)

			ctx, cancel := context.WithTimeout(t.Context(), shutdownTimeout)
			defer cancel()

			var wg sync.WaitGroup
			for i, node := range rs.nodes {
				wg.Go(func() {
					if err := nodeShutdown(ctx, node); err != nil {
						t.Errorf("nodeShutdown for node %d: %v", i, err)
						return
					}
					if err := rs.waitDown(ctx, i); err != nil {
						t.Errorf("node %d is still running: %v", i, err)
					}
				})
			}
			wg.Wait()
		})
	}

	// without auth, mongod accepts shutdown only from localhost,
	// and the test is a remote client for mongod in the container
	t.Run("remote connection without auth", func(t *testing.T) {
		t.Parallel()
		node := startMongoRS(t, 1, false).nodes[0]

		err := nodeShutdown(t.Context(), node)
		if err == nil {
			t.Fatal("nodeShutdown: want error")
		}
		if !isNonRecoverableShutdownErr(err) {
			t.Errorf("error = %q, want non-recoverable one", err)
		}
		if err := node.Ping(t.Context(), nil); err != nil {
			t.Errorf("ping after rejected shutdown: %v", err)
		}
	})
}

func TestWaitMgoShutdown(t *testing.T) {
	// mongod keeps its pid in the lock file, and empties the file on shutdown
	pid := []byte("12345\n")

	t.Run("mongod is down", func(t *testing.T) {
		t.Parallel()
		dbpath := t.TempDir()
		writeLockFile(t, dbpath, nil)

		if err := waitMgoShutdown(dbpath, 10*time.Second); err != nil {
			t.Errorf("waitMgoShutdown: %v", err)
		}
	})

	t.Run("mongod shuts down while waiting", func(t *testing.T) {
		t.Parallel()
		dbpath := t.TempDir()
		writeLockFile(t, dbpath, pid)

		done := make(chan error, 1)
		go func() { done <- waitMgoShutdown(dbpath, 10*time.Second) }()

		select {
		case err := <-done:
			t.Fatalf("waitMgoShutdown returned while mongod is running: %v", err)
		case <-time.After(1500 * time.Millisecond): // lock file is checked every second
		}

		writeLockFile(t, dbpath, nil)
		if err := <-done; err != nil {
			t.Errorf("waitMgoShutdown: %v", err)
		}
	})

	t.Run("mongod is still running after timeout", func(t *testing.T) {
		t.Parallel()
		dbpath := t.TempDir()
		writeLockFile(t, dbpath, pid)

		err := waitMgoShutdown(dbpath, 1500*time.Millisecond)
		if err == nil {
			t.Fatal("waitMgoShutdown: want error")
		}
		if wantErr := "timeout (1.5s)"; !strings.Contains(err.Error(), wantErr) {
			t.Errorf("error = %q, want it to contain %q", err, wantErr)
		}
	})

	t.Run("lock file doesn't exist", func(t *testing.T) {
		t.Parallel()

		err := waitMgoShutdown(t.TempDir(), 10*time.Second)
		if !errors.Is(err, os.ErrNotExist) {
			t.Errorf("error = %v, want %v", err, os.ErrNotExist)
		}
	})
}

func TestSetTmpConf(t *testing.T) {
	const (
		rsName = "rs1"
		dbpath = "/data/node"
		port   = 28017
	)

	bcpStorage := topo.NewMongodOptsStorage()
	bcpStorage.DBpath = "/data/backup"
	bcpStorage.DirectoryPerDB = true
	bcpStorage.WiredTiger.CollectionConfig.BlockCompressor = "zstd"

	// everything but dbpath comes from the backup
	wantStorage := *bcpStorage
	wantStorage.DBpath = dbpath
	wantDefault := *topo.NewMongodOptsStorage()
	wantDefault.DBpath = dbpath

	encrypted := true
	keyFile := "/etc/mongod.key"
	secOpts := &topo.MongodOptsSec{EnableEncryption: &encrypted, EncryptionKeyFile: &keyFile}

	for _, tc := range []struct {
		name     string
		replsets []backup.BackupReplset
		rsMap    map[string]string
		secOpts  *topo.MongodOptsSec
		want     topo.MongodOptsStorage
	}{
		{
			name: "storage options of the node's replica set",
			replsets: []backup.BackupReplset{
				{Name: "rs0", MongodOpts: &topo.MongodOpts{Storage: *topo.NewMongodOptsStorage()}},
				{Name: rsName, MongodOpts: &topo.MongodOpts{Storage: *bcpStorage}},
			},
			want: wantStorage,
		},
		{
			name: "storage options of the mapped replica set",
			replsets: []backup.BackupReplset{
				{Name: rsName, MongodOpts: &topo.MongodOpts{Storage: *topo.NewMongodOptsStorage()}},
				{Name: "source", MongodOpts: &topo.MongodOpts{Storage: *bcpStorage}},
			},
			rsMap: map[string]string{"source": rsName},
			want:  wantStorage,
		},
		{
			name:     "defaults if the backup has no mongod options",
			replsets: []backup.BackupReplset{{Name: rsName}},
			want:     wantDefault,
		},
		{
			name:     "security options of the node",
			replsets: []backup.BackupReplset{{Name: rsName}},
			secOpts:  secOpts,
			want:     wantDefault,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv("TMPDIR", t.TempDir())
			mCfg := &mongoCfg{
				dbpath:   dbpath,
				tmpPort:  port,
				secOpts:  tc.secOpts,
				nodeInfo: &topo.NodeInfo{SetName: rsName},
			}
			bData := &bcpData{bcp: &backup.BackupMeta{Replsets: tc.replsets}}

			physSvc := &PhysSvc{}
			if err := physSvc.setTmpConf(mCfg, &restoreCfg{rsMap: tc.rsMap}, bData); err != nil {
				t.Fatalf("setTmpConf: %v", err)
			}

			got, err := getMongodConfig(mCfg.tmpConf.Name())
			if err != nil {
				t.Fatalf("read tmp config: %v", err)
			}
			if got.Net.BindIP != "localhost" || got.Net.Port != port {
				t.Errorf("net = %+v, want localhost:%d", got.Net, port)
			}
			if got.Storage != tc.want {
				t.Errorf("storage = %+v, want %+v", got.Storage, tc.want)
			}
			if !reflect.DeepEqual(got.Security, tc.secOpts) {
				t.Errorf("security = %+v, want %+v", got.Security, tc.secOpts)
			}
		})
	}
}

func TestRmTmpConf(t *testing.T) {
	physSvc := &PhysSvc{}

	t.Run("removes the config", func(t *testing.T) {
		f, err := os.CreateTemp(t.TempDir(), "")
		if err != nil {
			t.Fatalf("create tmp config: %v", err)
		}
		defer f.Close()

		physSvc.rmTmpConf(zap.NewNop(), &mongoCfg{tmpConf: f})
		if _, err := os.Stat(f.Name()); !errors.Is(err, os.ErrNotExist) {
			t.Errorf("stat tmp config: got %v, want %v", err, os.ErrNotExist)
		}
	})

	t.Run("config was not created", func(t *testing.T) {
		core, logs := observer.New(zapcore.DebugLevel)

		physSvc.rmTmpConf(zap.New(core), &mongoCfg{})
		if logs.Len() != 0 {
			t.Errorf("logs = %+v, want none", logs.All())
		}
	})
}

func TestStartMongo(t *testing.T) {
	t.Run("tmp config is not set", func(t *testing.T) {
		physSvc := &PhysSvc{}
		err := physSvc.startMongo(&mongoCfg{dbpath: t.TempDir()}, &restoreCfg{mongod: "mongod"})
		if err == nil {
			t.Fatal("startMongo: want error")
		}
		if wantErr := "tmp mongod config is not set"; !strings.Contains(err.Error(), wantErr) {
			t.Errorf("error = %q, want it to contain %q", err, wantErr)
		}
	})

	//todo: add other tests for startMongo
}

func TestRestoreData(t *testing.T) {
	const (
		bcpName = "bcp"
		rsName  = "rs1"
	)

	for _, tc := range []struct {
		name    string
		files   []backup.File
		wantErr string
	}{
		{
			name: "dbpath is wiped if copying fails",
			files: []backup.File{
				{Name: "first.wt", Fmode: 0o600},
				{Name: "missing.wt", Fmode: 0o600},
			},
			wantErr: "copy files",
		},
		{
			// mongod can't be started without the tmp config
			name:    "dbpath is wiped if patching fails",
			files:   []backup.File{{Name: "first.wt", Fmode: 0o600}},
			wantErr: "prepare data",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			stgDir, dbpath := t.TempDir(), t.TempDir()
			stg, err := fs.New(&fsconfig.Config{Path: stgDir})
			if err != nil {
				t.Fatalf("create storage: %v", err)
			}
			bcpPath := filepath.Join(stgDir, bcpName, rsName)
			if err := os.MkdirAll(bcpPath, 0o700); err != nil {
				t.Fatalf("create backup dir: %v", err)
			}
			if err := os.WriteFile(filepath.Join(bcpPath, "first.wt"), []byte("data"), 0o600); err != nil {
				t.Fatalf("write backup file: %v", err)
			}

			mCfg := &mongoCfg{dbpath: dbpath, nodeInfo: &topo.NodeInfo{SetName: rsName}}
			bData := &bcpData{files: []files{{
				BcpName: bcpName,
				Cmpr:    compress.CompressionTypeNone,
				Data:    tc.files,
			}}}
			core, logs := observer.New(zapcore.DebugLevel)

			physSvc := &PhysSvc{}
			err = physSvc.restoreData(zap.New(core), stg, mCfg, &restoreCfg{numParallelFiles: 1}, bData)
			if err == nil {
				t.Fatal("restoreData: want error")
			}
			if !strings.Contains(err.Error(), tc.wantErr) {
				t.Errorf("error = %q, want it to contain %q", err, tc.wantErr)
			}
			// make sure there was something to wipe
			if logs.FilterMessage("remove path").Len() == 0 {
				t.Error("no files were removed")
			}
			if got := dirNames(t, dbpath); len(got) != 0 {
				t.Errorf("dbpath content = %v, want none", got)
			}
		})
	}
}

func TestDoFullCleanup(t *testing.T) {
	physSvc := &PhysSvc{}

	// newDBpath returns dbpath with data and an internal mongod log
	newDBpath := func(t *testing.T) string {
		t.Helper()

		dbpath := t.TempDir()
		if err := os.Mkdir(filepath.Join(dbpath, "journal"), 0o700); err != nil {
			t.Fatalf("create dir: %v", err)
		}
		for _, name := range []string{"WiredTiger.wt", "journal/log.1", internalMongodLog} {
			if err := os.WriteFile(filepath.Join(dbpath, name), []byte("data"), 0o600); err != nil {
				t.Fatalf("write file: %v", err)
			}
		}
		return dbpath
	}
	want := []string{internalMongodLog}

	t.Run("mongod was not started", func(t *testing.T) {
		dbpath := newDBpath(t)
		if err := physSvc.doFullCleanup(zap.NewNop(), &mongoCfg{dbpath: dbpath}); err != nil {
			t.Fatalf("doFullCleanup: %v", err)
		}
		if got := dirNames(t, dbpath); !slices.Equal(got, want) {
			t.Errorf("dbpath content = %v, want %v", got, want)
		}
	})

	for _, tc := range []struct {
		name   string
		script string
		exited bool
	}{
		{name: "mongod is running", script: "exec sleep 60"},
		{name: "mongod has already exited", script: "exit 0", exited: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mongod := filepath.Join(t.TempDir(), "mongod")
			if err := os.WriteFile(mongod, []byte("#!/bin/sh\n"+tc.script+"\n"), 0o700); err != nil {
				t.Fatalf("write fake mongod: %v", err)
			}
			tmpConf, err := os.CreateTemp(t.TempDir(), "")
			if err != nil {
				t.Fatalf("create tmp config: %v", err)
			}
			defer tmpConf.Close()

			mCfg := &mongoCfg{dbpath: newDBpath(t), tmpConf: tmpConf}
			if err := physSvc.startMongo(mCfg, &restoreCfg{mongod: mongod}); err != nil {
				t.Fatalf("startMongo: %v", err)
			}
			if tc.exited {
				<-mCfg.tmpMongodDone
			}

			if err := physSvc.doFullCleanup(zap.NewNop(), mCfg); err != nil {
				t.Fatalf("doFullCleanup: %v", err)
			}
			select {
			case <-mCfg.tmpMongodDone:
			default:
				t.Fatal("mongod is still running")
			}
			if got := dirNames(t, mCfg.dbpath); !slices.Equal(got, want) {
				t.Errorf("dbpath content=%v, want=%v", got, want)
			}
		})
	}
}

// bcpEnv is a service with an empty backup repo and an empty backup storage.
type bcpEnv struct {
	svc *PhysSvc
	stg storage.Storage
}

func newBcpEnv(t *testing.T) *bcpEnv {
	t.Helper()

	bcpRepo := backup.New(newEtcdClient(t))
	if _, err := bcpRepo.DeleteAll(t.Context()); err != nil {
		t.Fatalf("reset backups: %v", err)
	}
	stg, err := fs.New(&fsconfig.Config{Path: t.TempDir()})
	if err != nil {
		t.Fatalf("create storage: %v", err)
	}

	return &bcpEnv{svc: &PhysSvc{bcpRepo: bcpRepo}, stg: stg}
}

// addBackup stores the backup's metadata in the repo and its filelist on the
// storage.
func (e *bcpEnv) addBackup(
	t *testing.T,
	name, src, rsName string,
	size int64,
	list backup.Filelist,
) *backup.BackupMeta {
	t.Helper()

	bcp := &backup.BackupMeta{
		Name:        name,
		SrcBackup:   src,
		Status:      backup.StatusDone,
		Compression: compress.CompressionTypeS2,
		PBMVersion:  version.Current().Version,
		Replsets:    []backup.BackupReplset{{Name: rsName, SizeUncompressed: size}},
	}
	if err := e.svc.bcpRepo.Insert(t.Context(), bcp); err != nil {
		t.Fatalf("insert backup %s: %v", name, err)
	}

	buf := &bytes.Buffer{}
	if _, err := list.WriteTo(buf); err != nil {
		t.Fatalf("encode filelist: %v", err)
	}
	if err := e.stg.Save(path.Join(name, rsName, backup.FilelistName), buf); err != nil {
		t.Fatalf("save filelist: %v", err)
	}

	return bcp
}

// loadBackups stores the metadata of the named backups from dir in the repo and
// makes dir the backup storage.
func (e *bcpEnv) loadBackups(t *testing.T, dir string, names ...string) {
	t.Helper()

	for _, name := range names {
		data, err := os.ReadFile(filepath.Join(dir, name+".pbm.json"))
		if err != nil {
			t.Fatalf("read metadata: %v", err)
		}
		bcp := &backup.BackupMeta{}
		if err := json.Unmarshal(data, bcp); err != nil {
			t.Fatalf("decode metadata of %s: %v", name, err)
		}
		if err := e.svc.bcpRepo.Insert(t.Context(), bcp); err != nil {
			t.Fatalf("insert backup %s: %v", name, err)
		}
	}

	stg, err := fs.New(&fsconfig.Config{Path: dir})
	if err != nil {
		t.Fatalf("open storage: %v", err)
	}
	e.stg = stg
}

// unchanged is a file with no data in an incremental backup.
func unchanged(name string) backup.File {
	return backup.File{Name: name, Off: -1, Len: -1}
}

// mongoRS is a replica set with all members running in a single container.
type mongoRS struct {
	ctr   testcontainers.Container
	nodes []*mongo.Client // direct connection for each member
}

// startMongoRS starts replica set with the given number of members.
// Members are advertised under localhost, so they reach each other within
// the container, while the test connects directly to the mapped ports.
func startMongoRS(t *testing.T, size int, auth bool) *mongoRS {
	t.Helper()

	const (
		firstPort = 27017
		script    = `
set -e
if [ "$AUTH" = true ]; then
	head -c 256 /dev/urandom | base64 -w0 > /tmp/key
	chmod 400 /tmp/key
	opts="--keyFile /tmp/key"
fi
for ((i = 0; i < SIZE; i++)); do
	mkdir /tmp/db$i
	mongod --replSet rs0 --port $((FIRST_PORT + i)) --dbpath /tmp/db$i --bind_ip_all \
		--fork --logpath /tmp/db$i.log $opts
done
mongosh --quiet --port $FIRST_PORT --eval '
	const size = Number(process.env.SIZE), port = Number(process.env.FIRST_PORT);
	// Only the first member can become primary. Without an electable secondary,
	// mongod refuses to shut down the primary unless it is forced.
	const members = [...Array(size).keys()].map(i => (
		{_id: i, host: "127.0.0.1:" + (port + i), priority: i == 0 ? 1 : 0}));
	rs.initiate({_id: "rs0", members, settings: {electionTimeoutMillis: 2000}});
	while (!db.hello().isWritablePrimary) sleep(100);
	db.getSiblingDB("admin").createUser({user: "pbm", pwd: "pbm", roles: ["root"]}, {w: size});
'
echo "replica set is ready"
exec sleep infinity`
	)

	ports := make([]string, size)
	for i := range ports {
		ports[i] = fmt.Sprintf("%d/tcp", firstPort+i)
	}

	ctx := t.Context()
	ctr, err := testcontainers.Run(ctx, mongoImage,
		testcontainers.WithEntrypoint("bash", "-c", script),
		testcontainers.WithEnv(map[string]string{
			"SIZE":       strconv.Itoa(size),
			"FIRST_PORT": strconv.Itoa(firstPort),
			"AUTH":       strconv.FormatBool(auth),
		}),
		testcontainers.WithExposedPorts(ports...),
		testcontainers.WithWaitStrategyAndDeadline(2*time.Minute, wait.ForLog("replica set is ready")),
	)
	testcontainers.CleanupContainer(t, ctr, testcontainers.StopTimeout(0))
	if err != nil {
		t.Fatalf("start mongodb replica set: %v", err)
	}

	rs := &mongoRS{ctr: ctr}
	for _, port := range ports {
		endpoint, err := ctr.PortEndpoint(ctx, port, "")
		if err != nil {
			t.Fatalf("get endpoint for port %s: %v", port, err)
		}
		uri := "mongodb://" + endpoint
		if auth {
			uri = "mongodb://pbm:pbm@" + endpoint
		}
		node, err := connect.MongoConnect(ctx, uri, connect.Direct(true), connect.NoRS())
		if err != nil {
			t.Fatalf("connect to %s: %v", endpoint, err)
		}
		t.Cleanup(func() { _ = node.Disconnect(context.Background()) })
		rs.nodes = append(rs.nodes, node)
	}

	return rs
}

// waitDown waits until mongod of the i-th member releases its lock file.
func (rs *mongoRS) waitDown(ctx context.Context, i int) error {
	for {
		code, _, err := rs.ctr.Exec(ctx, []string{"test", "-s", fmt.Sprintf("/tmp/db%d/mongod.lock", i)})
		if err != nil {
			return errors.Wrap(err, "check lock file")
		}
		if code != 0 {
			return nil
		}
		time.Sleep(100 * time.Millisecond)
	}
}

// writeLockFile replaces content of the mongod lock file within dbpath.
func writeLockFile(t *testing.T, dbpath string, content []byte) {
	t.Helper()

	if err := os.WriteFile(filepath.Join(dbpath, mongofslock), content, 0o600); err != nil {
		t.Fatalf("write lock file: %v", err)
	}
}

// dirNames returns sorted names of everything within dir.
func dirNames(t *testing.T, dir string) []string {
	t.Helper()

	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatalf("read dir: %v", err)
	}
	var names []string
	for _, e := range entries {
		names = append(names, e.Name())
	}
	return names
}

// getMongodConfig reads mongod options from the config file.
func getMongodConfig(mongodCfg string) (*topo.MongodOpts, error) {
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
