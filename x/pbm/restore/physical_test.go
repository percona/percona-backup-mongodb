package restore

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"math/rand/v2"
	"net"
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

	"github.com/moby/moby/api/types/container"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/modules/mongodb"
	"github.com/testcontainers/testcontainers-go/wait"
	"go.mongodb.org/mongo-driver/v2/bson"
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

const (
	mongoImage = "percona/percona-server-mongodb:8.0"
	mongoPort  = "27017/tcp"
)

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
		{
			name:    "two replica sets mapped to the same one",
			bcp:     []string{"cfg", "rs0"},
			cluster: []string{"cfg", "rs0", "rs1"},
			rsMap:   map[string]string{"rs0": "rs1"},
			wantErr: "the cluster has 3 replica sets, but the backup has 2",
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

func TestSaveClusterError(t *testing.T) {
	t.Run("status is saved", func(t *testing.T) {
		repo := newTestRepo(t)
		insertWithNodes(t, repo, "rst", "rs0", "rs0-1")

		physSvc := &PhysSvc{repo: repo}
		physSvc.saveClusterError(zap.NewNop(), "rst", errors.New("boom"))

		got, err := repo.Get(t.Context(), "rst")
		if err != nil {
			t.Fatalf("get restore: %v", err)
		}
		if got.Status != StatusError || got.Error != "boom" {
			t.Errorf("status, error = (%q, %q), want (%q, %q)", got.Status, got.Error, StatusError, "boom")
		}
	})

	t.Run("failure is logged", func(t *testing.T) {
		core, logs := observer.New(zapcore.ErrorLevel)

		physSvc := &PhysSvc{repo: newTestRepo(t)}
		physSvc.saveClusterError(zap.New(core), "missing", errors.New("boom"))
		if logs.FilterMessage("set cluster error status").Len() != 1 {
			t.Errorf("logs = %+v, want one %q", logs.All(), "set cluster error status")
		}
	})
}

func TestSaveRSError(t *testing.T) {
	t.Run("status is saved", func(t *testing.T) {
		repo := newTestRepo(t)
		insertWithNodes(t, repo, "rst", "rs0", "rs0-1")

		physSvc := &PhysSvc{repo: repo}
		physSvc.saveRSError(zap.NewNop(), "rst", "rs0", errors.New("boom"))

		meta, err := repo.Get(t.Context(), "rst")
		if err != nil {
			t.Fatalf("get restore: %v", err)
		}
		got := meta.Replsets[0]
		if got.Status != StatusError || got.Error != "boom" {
			t.Errorf("status, error = (%q, %q), want (%q, %q)", got.Status, got.Error, StatusError, "boom")
		}
	})

	t.Run("failure is logged", func(t *testing.T) {
		core, logs := observer.New(zapcore.ErrorLevel)

		physSvc := &PhysSvc{repo: newTestRepo(t)}
		physSvc.saveRSError(zap.New(core), "missing", "rs0", errors.New("boom"))
		if logs.FilterMessage("set RS error status").Len() != 1 {
			t.Errorf("logs = %+v, want one %q", logs.All(), "set RS error status")
		}
	})
}

func TestSaveNodeError(t *testing.T) {
	t.Run("status is saved", func(t *testing.T) {
		repo := newTestRepo(t)
		insertWithNodes(t, repo, "rst", "rs0", "rs0-1")

		physSvc := &PhysSvc{repo: repo}
		physSvc.saveNodeError(zap.NewNop(), "rst", "rs0", "rs0-1", errors.New("boom"))

		got := getNode(t, repo, "rst", "rs0", "rs0-1")
		if got.Status != StatusError || got.Error != "boom" {
			t.Errorf("status, error = (%q, %q), want (%q, %q)", got.Status, got.Error, StatusError, "boom")
		}
	})

	t.Run("failure is logged", func(t *testing.T) {
		core, logs := observer.New(zapcore.ErrorLevel)

		physSvc := &PhysSvc{repo: newTestRepo(t)}
		physSvc.saveNodeError(zap.New(core), "missing", "rs0", "rs0-1", errors.New("boom"))
		if logs.FilterMessage("set node error status").Len() != 1 {
			t.Errorf("logs = %+v, want one %q", logs.All(), "set node error status")
		}
	})
}

func TestInitMeta(t *testing.T) {
	repo := newTestRepo(t)
	physSvc := &PhysSvc{repo: repo}

	if err := physSvc.initMeta(t.Context(), "rst", "bcp", 100, "8.0.34-15", "7.0"); err != nil {
		t.Fatalf("initMeta: %v", err)
	}

	got, err := repo.Get(t.Context(), "rst")
	if err != nil {
		t.Fatalf("get restore: %v", err)
	}
	want := &RestoreMeta{
		Type:         defs.PhysicalBackup,
		Name:         "rst",
		Backup:       "bcp",
		Status:       StatusInProgress,
		Replsets:     []RestoreReplset{},
		PBMVersion:   version.Current().Version,
		MongoVersion: "8.0.34-15",
		FCV:          "7.0",
		StartTime:    100,
	}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("meta = %+v, want %+v", got, want)
	}
}

func TestPrepareBackup(t *testing.T) {
	for _, tc := range []struct {
		name     string
		mongoVer string
		wantErr  string
	}{
		{
			name:    "mongod version is not known",
			wantErr: "unknown mongodb version",
		},
		{
			name:     "backup is from another mongod version",
			mongoVer: "7.0.50-26",
			wantErr:  "backup's Mongo version (8.0.34-15) is not compatible with Mongo 7.0.50-26",
		},
		{
			// versions match, so the mongod binary is checked next
			name:     "backup is from the same major version",
			mongoVer: "8.0.4-1",
			wantErr:  "check mongod binary",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			env := newBcpEnv(t)
			bcp := &backup.BackupMeta{
				Name:         "bcp",
				Type:         defs.PhysicalBackup,
				Status:       backup.StatusDone,
				PBMVersion:   version.Current().Version,
				MongoVersion: "8.0.34-15",
			}
			if err := env.svc.bcpRepo.Insert(t.Context(), bcp); err != nil {
				t.Fatalf("insert backup: %v", err)
			}
			rCfg := &restoreCfg{mongod: filepath.Join(t.TempDir(), "missing-mongod")}

			_, err := env.svc.prepareBackup(t.Context(), zap.NewNop(), env.stg, &mongoCfg{}, rCfg, "bcp", tc.mongoVer)
			if err == nil {
				t.Fatal("prepareBackup: want error")
			}
			if !strings.Contains(err.Error(), tc.wantErr) {
				t.Errorf("error = %q, want it to contain %q", err, tc.wantErr)
			}
		})
	}
}

func TestResolveBcpFiles(t *testing.T) {
	lg := zap.NewNop()
	const rsName = "rs0"
	mCfg := &mongoCfg{setName: rsName}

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
		mCfg := &mongoCfg{setName: "rs2"}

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

func TestDstName(t *testing.T) {
	t.Run("inside dbpath", func(t *testing.T) {
		for _, tc := range []struct {
			name, srcDBpath, want string
		}{
			{name: "a.wt", want: "a.wt"},
			{name: "db/a.wt", want: "db/a.wt"},
			{name: "..a.wt", want: "..a.wt"},
			{name: "/data/db/a.wt", srcDBpath: "/data/db/", want: "a.wt"},
			{name: "/data/db/a.wt", srcDBpath: "/data/db", want: "a.wt"},
			{name: "/data/db/a.wt", want: "data/db/a.wt"},
		} {
			t.Run(tc.name+" without "+tc.srcDBpath, func(t *testing.T) {
				got, err := dstName(tc.name, tc.srcDBpath)
				if err != nil {
					t.Fatalf("dstName: %v", err)
				}
				if got != tc.want {
					t.Errorf("dstName = %q, want %q", got, tc.want)
				}
			})
		}
	})

	t.Run("not inside dbpath", func(t *testing.T) {
		for _, tc := range []struct {
			name, srcDBpath string
		}{
			{name: ""},
			{name: "."},
			{name: "db/.."},
			{name: "../outside.wt"},
			{name: "db/../../outside.wt"},
			{name: "/../outside.wt"},
			{name: "/data/db/../outside.wt", srcDBpath: "/data/db/"},
		} {
			t.Run(tc.name, func(t *testing.T) {
				if got, err := dstName(tc.name, tc.srcDBpath); err == nil {
					t.Errorf("dstName = %q, want error", got)
				}
			})
		}
	})
}

func TestResolveCfgParams(t *testing.T) {
	const me = "rs1-node1:27017"
	mCfg := &mongoCfg{nodeName: me}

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
			rs := startMongoRS(t, tc.size)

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
		ctr, err := mongodb.Run(t.Context(), mongoImage, mongodb.WithReplicaSet("rs0"))
		testcontainers.CleanupContainer(t, ctr, testcontainers.StopTimeout(0))
		if err != nil {
			t.Fatalf("start mongodb replica set: %v", err)
		}
		node := connectMongo(t, ctr, "")

		err = nodeShutdown(t.Context(), node)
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

func TestShutdown(t *testing.T) {
	t.Run("mongod is down and its port is free", func(t *testing.T) {
		t.Parallel()
		mCfg, node := startMongoWithHostDBpath(t)

		physSvc := &PhysSvc{}
		rCfg := &restoreCfg{mongodShutdownTimeout: time.Minute}
		if err := physSvc.shutdown(t.Context(), zap.NewNop(), mCfg, rCfg, node); err != nil {
			t.Fatalf("shutdown: %v", err)
		}
		if size := lockFileSize(t, mCfg.dbpath); size != 0 {
			t.Errorf("lock file size = %d, want 0", size)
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
				dbpath:  dbpath,
				tmpPort: port,
				secOpts: tc.secOpts,
				setName: rsName,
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

	// todo: add other tests for startMongo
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

			mCfg := &mongoCfg{dbpath: dbpath, setName: rsName}
			bData := &bcpData{files: []files{{
				BcpName: bcpName,
				Cmpr:    compress.CompressionTypeNone,
				Data:    tc.files,
			}}}
			core, logs := observer.New(zapcore.DebugLevel)

			physSvc := &PhysSvc{}
			err = physSvc.restoreData(t.Context(), zap.New(core), stg, mCfg, &restoreCfg{numParallelFiles: 1}, bData)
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

	t.Run("dbpath is wiped if the restore is canceled", func(t *testing.T) {
		dbpath := t.TempDir()
		if err := os.WriteFile(filepath.Join(dbpath, "first.wt"), []byte("data"), 0o600); err != nil {
			t.Fatalf("write file: %v", err)
		}
		mCfg := &mongoCfg{dbpath: dbpath, setName: rsName}
		bData := &bcpData{files: []files{{BcpName: bcpName, Data: []backup.File{{Name: "first.wt"}}}}}
		ctx, cancel := context.WithCancel(t.Context())
		cancel()

		physSvc := &PhysSvc{}
		stg := newFSStorage(t, t.TempDir())
		err := physSvc.restoreData(ctx, zap.NewNop(), stg, mCfg, &restoreCfg{numParallelFiles: 1}, bData)
		if !errors.Is(err, context.Canceled) {
			t.Errorf("error = %v, want %v", err, context.Canceled)
		}
		if got := dirNames(t, dbpath); len(got) != 0 {
			t.Errorf("dbpath content = %v, want none", got)
		}
	})
}

func TestPlanCopyFiles(t *testing.T) {
	const (
		rsName = "rs0"
		dbpath = "/data/db"
	)
	none := compress.CompressionTypeNone

	// f is a test constructor for the backup.File fields
	f := func(name string, off, length, size int64) backup.File {
		return backup.File{Name: name, Off: off, Len: length, Size: size}
	}

	for _, tc := range []struct {
		name  string
		files []files
		want  []copyFileJob
	}{
		{
			name: "no files",
		},
		{
			name: "layers and blocks of one file are grouped, base first",
			// files are ordered from the target to the base
			files: []files{
				{BcpName: "bcp-target", Cmpr: none, Data: []backup.File{
					f("coll-1.wt", 32, 16, 48),
				}},
				{BcpName: "bcp-base", Cmpr: none, Data: []backup.File{
					f("coll-1.wt", 0, 16, 48),
					f("coll-1.wt", 16, 16, 48),
					f("index-2.wt", 0, 0, 100),
				}},
			},
			want: []copyFileJob{
				{dst: "/data/db/coll-1.wt", ops: []copyOp{
					{src: "bcp-base/rs0/coll-1.wt.0-16", fMeta: f("coll-1.wt", 0, 16, 48), cmpr: none},
					{src: "bcp-base/rs0/coll-1.wt.16-16", fMeta: f("coll-1.wt", 16, 16, 48), cmpr: none},
					{src: "bcp-target/rs0/coll-1.wt.32-16", fMeta: f("coll-1.wt", 32, 16, 48), cmpr: none},
				}},
				{dst: "/data/db/index-2.wt", ops: []copyOp{
					{src: "bcp-base/rs0/index-2.wt", fMeta: f("index-2.wt", 0, 0, 100), cmpr: none},
				}},
			},
		},
		{
			name: "directory-only entry has no ops",
			files: []files{
				{BcpName: bcpDir, Data: []backup.File{f("somedir/coll.wt", -1, -1, -1)}},
			},
			want: []copyFileJob{
				{dst: "/data/db/somedir/coll.wt"},
			},
		},
		{
			name: "dbpath is cut from the destination (PBM-1058)",
			files: []files{
				{BcpName: "bcp1", Cmpr: none, dbpath: "/data/source", Data: []backup.File{
					f("/data/source/coll-9.wt", 0, 16, 16),
				}},
			},
			want: []copyFileJob{
				{dst: "/data/db/coll-9.wt", ops: []copyOp{
					{
						src:   "bcp1/rs0/data/source/coll-9.wt.0-16",
						fMeta: f("/data/source/coll-9.wt", 0, 16, 16),
						cmpr:  none,
					},
				}},
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			physSvc := &PhysSvc{}
			got, err := physSvc.planCopyFiles(&mongoCfg{dbpath: dbpath}, &bcpData{files: tc.files}, rsName)
			if err != nil {
				t.Fatalf("planCopyFiles: %v", err)
			}
			if !reflect.DeepEqual(got, tc.want) {
				t.Errorf("planCopyFiles = %+v, want %+v", got, tc.want)
			}
		})
	}

	t.Run("file name outside of dbpath", func(t *testing.T) {
		physSvc := &PhysSvc{}
		bData := &bcpData{files: []files{{BcpName: "bcp", Cmpr: none, Data: []backup.File{f("../outside.wt", 0, 0, 10)}}}}
		if got, err := physSvc.planCopyFiles(&mongoCfg{dbpath: dbpath}, bData, rsName); err == nil {
			t.Errorf("planCopyFiles = %+v, want error", got)
		}
	})
}

func TestCopyFiles(t *testing.T) {
	const (
		bcpName = "bcp"
		rsName  = "rs1"
	)
	names := []string{"a.wt", "b.wt", "c.wt"}

	for _, tc := range []struct {
		name     string
		canceled bool
		want     []string
		wantErr  error
	}{
		{name: "all files are copied", want: names},
		{name: "nothing is copied if the restore is canceled", canceled: true, wantErr: context.Canceled},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			if tc.canceled {
				cancel()
			}

			stg := newFSStorage(t, t.TempDir())
			set := files{BcpName: bcpName, Cmpr: compress.CompressionTypeNone}
			for _, name := range names {
				saveFile(t, stg, path.Join(bcpName, rsName, name), strings.NewReader("data"), set.Cmpr)
				set.Data = append(set.Data, backup.File{Name: name, Fmode: 0o600})
			}
			mCfg := &mongoCfg{dbpath: t.TempDir(), setName: rsName}
			bData := &bcpData{files: []files{set}}

			physSvc := &PhysSvc{}
			err := physSvc.copyFiles(ctx, zap.NewNop(), stg, mCfg, &restoreCfg{numParallelFiles: 1}, bData)
			if !errors.Is(err, tc.wantErr) {
				t.Errorf("error = %v, want %v", err, tc.wantErr)
			}
			if got := dirNames(t, mCfg.dbpath); !slices.Equal(got, tc.want) {
				t.Errorf("dbpath content = %v, want %v", got, tc.want)
			}
		})
	}
}

func TestCopyFile(t *testing.T) {
	const src = "bcp/rs0/coll.wt"
	none := compress.CompressionTypeNone
	physSvc := &PhysSvc{}

	t.Run("content", func(t *testing.T) {
		for _, tc := range []struct {
			name     string
			existing string // content of the destination file, empty if there is no file
			src      string
			fMeta    backup.File
			want     string
		}{
			{
				name:  "new file",
				src:   "0123456789",
				fMeta: backup.File{Size: 10},
				want:  "0123456789",
			},
			{
				name:  "size is not known",
				src:   "0123456789",
				fMeta: backup.File{},
				want:  "0123456789",
			},
			{
				name:     "block is written at its offset",
				existing: "0123456789",
				src:      "abc",
				fMeta:    backup.File{Off: 4, Len: 3, Size: 10},
				want:     "0123abc789",
			},
			{
				name:     "first block doesn't change the rest of the file",
				existing: "0123456789",
				src:      "abc",
				fMeta:    backup.File{Off: 0, Len: 3, Size: 10},
				want:     "abc3456789",
			},
			{
				name:     "file has shrunk since the previous backup",
				existing: "0123456789",
				src:      "abc",
				fMeta:    backup.File{Off: 2, Len: 3, Size: 6},
				want:     "01abc5",
			},
			{
				name:     "file has grown since the previous backup",
				existing: "0123",
				src:      "abc",
				fMeta:    backup.File{Off: 4, Len: 3, Size: 10},
				want:     "0123abc\x00\x00\x00",
			},
		} {
			t.Run(tc.name, func(t *testing.T) {
				// data is copied differently if the buffer size is configured
				for _, bufSize := range []int{0, 2} {
					t.Run(fmt.Sprintf("bufSize=%d", bufSize), func(t *testing.T) {
						stg := newFSStorage(t, t.TempDir())
						saveFile(t, stg, src, strings.NewReader(tc.src), none)
						dst := filepath.Join(t.TempDir(), "coll.wt")
						if tc.existing != "" {
							if err := os.WriteFile(dst, []byte(tc.existing), 0o600); err != nil {
								t.Fatalf("write destination file: %v", err)
							}
						}

						fMeta := tc.fMeta
						fMeta.Fmode = 0o600
						rCfg := &restoreCfg{bufSize: bufSize}
						err := physSvc.copyFile(zap.NewNop(), stg, rCfg, src, dst, fMeta, none, make([]byte, 2))
						if err != nil {
							t.Fatalf("copyFile: %v", err)
						}
						got, err := os.ReadFile(dst)
						if err != nil {
							t.Fatalf("read destination file: %v", err)
						}
						if string(got) != tc.want {
							t.Errorf("content = %q, want %q", got, tc.want)
						}
					})
				}
			})
		}
	})

	t.Run("compression", func(t *testing.T) {
		want := strings.Repeat("0123456789", 10_000)
		for _, cmpr := range []compress.CompressionType{
			compress.CompressionTypeNone,
			compress.CompressionTypeGZIP,
			compress.CompressionTypePGZIP,
			compress.CompressionTypeSNAPPY,
			compress.CompressionTypeLZ4,
			compress.CompressionTypeS2,
			compress.CompressionTypeZstandard,
		} {
			t.Run(string(cmpr), func(t *testing.T) {
				stg := newFSStorage(t, t.TempDir())
				saveFile(t, stg, src, strings.NewReader(want), cmpr)
				dst := filepath.Join(t.TempDir(), "coll.wt")

				fMeta := backup.File{Fmode: 0o600, Size: int64(len(want))}
				err := physSvc.copyFile(zap.NewNop(), stg, &restoreCfg{}, src, dst, fMeta, cmpr, make([]byte, 1024))
				if err != nil {
					t.Fatalf("copyFile: %v", err)
				}
				got, err := os.ReadFile(dst)
				if err != nil {
					t.Fatalf("read destination file: %v", err)
				}
				if string(got) != want {
					t.Errorf("content of %d bytes differs from the source of %d bytes", len(got), len(want))
				}
			})
		}
	})

	t.Run("file mode is taken from the backup", func(t *testing.T) {
		stg := newFSStorage(t, t.TempDir())
		saveFile(t, stg, src, strings.NewReader("data"), none)
		dst := filepath.Join(t.TempDir(), "coll.wt")

		fMeta := backup.File{Fmode: 0o400}
		err := physSvc.copyFile(zap.NewNop(), stg, &restoreCfg{}, src, dst, fMeta, none, make([]byte, 1024))
		if err != nil {
			t.Fatalf("copyFile: %v", err)
		}
		fi, err := os.Stat(dst)
		if err != nil {
			t.Fatalf("stat destination file: %v", err)
		}
		if fi.Mode() != fMeta.Fmode {
			t.Errorf("mode = %v, want %v", fi.Mode(), fMeta.Fmode)
		}
	})

	t.Run("errors", func(t *testing.T) {
		for _, tc := range []struct {
			name    string
			src     string
			dst     string
			cmpr    compress.CompressionType
			wantErr string
		}{
			{
				name:    "source file doesn't exist",
				src:     "bcp/rs0/missing.wt",
				dst:     "coll.wt",
				cmpr:    none,
				wantErr: "create source reader",
			},
			{
				name:    "source file is not compressed",
				src:     src,
				dst:     "coll.wt",
				cmpr:    compress.CompressionTypeGZIP,
				wantErr: "decompress object",
			},
			{
				name:    "destination directory doesn't exist",
				src:     src,
				dst:     "missing/coll.wt",
				cmpr:    none,
				wantErr: "create/open destination file",
			},
		} {
			t.Run(tc.name, func(t *testing.T) {
				stg := newFSStorage(t, t.TempDir())
				saveFile(t, stg, src, strings.NewReader("not compressed data"), none)
				dst := filepath.Join(t.TempDir(), tc.dst)

				fMeta := backup.File{Fmode: 0o600}
				err := physSvc.copyFile(zap.NewNop(), stg, &restoreCfg{}, tc.src, dst, fMeta, tc.cmpr, make([]byte, 1024))
				if err == nil {
					t.Fatal("copyFile: want error")
				}
				if !strings.Contains(err.Error(), tc.wantErr) {
					t.Errorf("error = %q, want it to contain %q", err, tc.wantErr)
				}
			})
		}
	})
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

func TestRemoveAll(t *testing.T) {
	const rotatedLog = internalMongodLog + ".2025-05-15T14-33-34"

	for _, tc := range []struct {
		name  string
		rules []fileSkipRule
		want  []string
	}{
		{
			name: "everything is removed without skip rules",
		},
		{
			name:  "internal mongod logs are skipped",
			rules: []fileSkipRule{getInternalLogFileSkipRule()},
			want:  []string{internalMongodLog, rotatedLog},
		},
		{
			name: "file is skipped if any rule matches",
			rules: []fileSkipRule{
				getInternalLogFileSkipRule(),
				func(f string) bool { return f == "subdir" },
			},
			want: []string{internalMongodLog, rotatedLog, "subdir"},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			for _, name := range []string{"subdir", "empty"} {
				if err := os.Mkdir(filepath.Join(dir, name), 0o700); err != nil {
					t.Fatalf("create dir: %v", err)
				}
			}
			for _, name := range []string{"file.wt", "subdir/file.wt", internalMongodLog, rotatedLog} {
				if err := os.WriteFile(filepath.Join(dir, name), []byte("data"), 0o600); err != nil {
					t.Fatalf("write file: %v", err)
				}
			}

			if err := removeAll(zap.NewNop(), dir, tc.rules...); err != nil {
				t.Fatalf("removeAll: %v", err)
			}
			if got := dirNames(t, dir); !slices.Equal(got, tc.want) {
				t.Errorf("dir content = %v, want %v", got, tc.want)
			}
		})
	}

	t.Run("dir doesn't exist", func(t *testing.T) {
		err := removeAll(zap.NewNop(), filepath.Join(t.TempDir(), "missing"))
		if !errors.Is(err, os.ErrNotExist) {
			t.Errorf("error = %v, want %v", err, os.ErrNotExist)
		}
	})
}

var (
	storagePath = flag.String("storage-path", os.TempDir(), "FS/NFS file storage dir path")
	storageFile = flag.String("storage-file", "", "path to existing file on storage (relative to storage path)")
	fileSize    = flag.Int64("file-size", 100, "file size in MiB that will be generated and downloaded")
	localPath   = flag.String("local-path", os.TempDir(), "local path where test file will be downloaded")
	bufSize     = flag.Int("buf-size", 0, "restore buffer size: size of internal write buffer, 0 for 32KiB default")
	cleanup     = flag.Bool("cleanup", true, "cleanup generated/downloaded files after the benchmark")
	compression = flag.String("compression", string(compress.CompressionTypeNone),
		"compression type: none|gzip|pgzip|snappy|lz4|s2|zstd")
)

// BenchmarkCopyFile measures download speed from FS/NFS storage specified with
// `storage-path` into `local-path`, for different file and buffer sizes.
// Only the copy (download) operation is measured.
//
// "generated file" creates a file of size `file-size` on the storage:
/*
for sz in 10 50 100 500 2000; do
go test -v -run='^$' -bench='^BenchmarkCopyFile$/^generated_file$' ./pbm/restore/ -benchtime=10x \
	-storage-path=/tmp/backup-storage \
	-file-size=$sz \
	-local-path=/tmp \
	-buf-size=$((5*1024*1024))
done
*/
// "existing file" uses `storage-file`, and it's skipped if the file isn't specified:
/*
mkdir -p /tmp/backup-storage/backup-name/ && mkdir -p /tmp/local-storage
dd if=/dev/urandom of=/tmp/backup-storage/backup-name/pbm-test-file bs=1M count=1024 status=progress
go test -v -run='^$' -bench='^BenchmarkCopyFile$/^existing_file$' ./pbm/restore/ -benchtime=10x \
	-storage-path=/tmp/backup-storage \
	-storage-file=backup-name/pbm-test-file \
	-local-path=/tmp/local-storage \
	-buf-size=$((5*1024*1024))
*/
func BenchmarkCopyFile(b *testing.B) {
	cmpr := compress.CompressionType(*compression)
	if !compress.IsValidCompressionType(*compression) {
		b.Fatalf("invalid compression type: %s", *compression)
	}

	b.Run("generated file", func(b *testing.B) {
		size := *fileSize * mib
		src := fmt.Sprintf("copyfile-bench-%d", rand.Uint64())
		stg := newFSStorage(b, *storagePath)
		if *cleanup {
			b.Cleanup(func() { _ = stg.Delete(src) })
		}
		saveFile(b, stg, src, io.LimitReader(randomDataSrc{}, size), cmpr)

		benchmarkCopyFile(b, stg, src, size, cmpr)
	})

	b.Run("existing file", func(b *testing.B) {
		if *storageFile == "" {
			b.Skip("storage-file isn't specified")
		}
		stg := newFSStorage(b, *storagePath)
		fi, err := stg.FileStat(*storageFile)
		if err != nil {
			b.Fatalf("stat storage file: %v", err)
		}

		benchmarkCopyFile(b, stg, *storageFile, fi.Size, cmpr)
	})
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

const mib = 1024 * 1024

// benchmarkCopyFile copies src from the storage into a new local file in each
// iteration. size is the number of bytes used for calculating the speed.
func benchmarkCopyFile(b *testing.B, stg storage.Storage, src string, size int64, cmpr compress.CompressionType) {
	b.Helper()

	dstDir, err := os.MkdirTemp(*localPath, "copyfile-bench-*")
	if err != nil {
		b.Fatalf("create local dir: %v", err)
	}
	if *cleanup {
		b.Cleanup(func() { _ = os.RemoveAll(dstDir) })
	}

	// the same buffer size as in the restore
	fsCfg := &fsconfig.Config{RestoreBuffSize: *bufSize}
	rCfg := &restoreCfg{bufSize: fsCfg.GetRestoreBuffSize()}
	cpbuf := make([]byte, 32*1024)
	if rCfg.bufSize != 0 {
		cpbuf = make([]byte, rCfg.bufSize)
	}

	physSvc := &PhysSvc{}
	lg := zap.NewNop()
	b.SetBytes(size)

	i := 0
	for b.Loop() {
		dst := filepath.Join(dstDir, strconv.Itoa(i))
		i++

		start := time.Now()
		if err := physSvc.copyFile(lg, stg, rCfg, src, dst, backup.File{Fmode: 0o600}, cmpr, cpbuf); err != nil {
			b.Fatalf("copyFile: %v", err)
		}
		elapsed := time.Since(start)

		sizeMiB := float64(size) / mib
		b.Logf("size: %.2f MiB, buffer: %d B, time: %s, speed: %.2f MiB/s",
			sizeMiB, len(cpbuf), elapsed, sizeMiB/elapsed.Seconds())
	}
}

// randomDataSrc is an endless source of random data.
type randomDataSrc struct{}

func (randomDataSrc) Read(p []byte) (int, error) {
	var buf [8]byte
	for i := 0; i < len(p); i += len(buf) {
		binary.LittleEndian.PutUint64(buf[:], rand.Uint64())
		copy(p[i:], buf[:])
	}
	return len(p), nil
}

// newFSStorage returns the filesystem storage within dir.
func newFSStorage(tb testing.TB, dir string) storage.Storage {
	tb.Helper()

	stg, err := fs.New(&fsconfig.Config{Path: dir})
	if err != nil {
		tb.Fatalf("create storage: %v", err)
	}
	return stg
}

// saveFile compresses data and stores it as the named file on the storage.
func saveFile(tb testing.TB, stg storage.Storage, name string, data io.Reader, cmpr compress.CompressionType) {
	tb.Helper()

	pr, pw := io.Pipe()
	go func() {
		w, err := compress.Compress(pw, cmpr, nil)
		if err == nil {
			_, err = io.Copy(w, data)
			err = errors.Join(err, w.Close())
		}
		pw.CloseWithError(err)
	}()

	err := stg.Save(name, pr)
	pr.CloseWithError(err) // stop compressing if saving fails
	if err != nil {
		tb.Fatalf("save %s: %v", name, err)
	}
}

// unchanged is a file with no data in an incremental backup.
func unchanged(name string) backup.File {
	return backup.File{Name: name, Off: -1, Len: -1}
}

// mongoRS is a replica set with each member running in its own container.
type mongoRS struct {
	ctrs  []*mongodb.MongoDBContainer
	nodes []*mongo.Client // direct connection for each member
}

// startMongoRS starts replica set with auth and the given number of members.
// Members are advertised under the container IPs, so they reach each other,
// while the test connects directly to the mapped ports.
func startMongoRS(t *testing.T, size int) *mongoRS {
	t.Helper()

	const (
		rsName = "rs0"
		// key file must belong to the mongod user, which isn't possible with copied files
		entrypoint = `echo testkey > /tmp/key && chmod 400 /tmp/key && exec /entrypoint.sh "$@"`
	)
	ctx := t.Context()

	rs := &mongoRS{}
	var members bson.A
	for i := range size {
		opts := []testcontainers.ContainerCustomizer{
			testcontainers.WithEntrypoint("bash", "-c", entrypoint, "--"),
			testcontainers.WithCmdArgs("--replSet", rsName, "--keyFile", "/tmp/key"),
		}
		// Only the first member has the user, others get it with the initial
		// sync: replica set can't be initiated if they already have data.
		if i == 0 {
			opts = append(opts,
				mongodb.WithUsername("pbm"),
				mongodb.WithPassword("pbm"),
				// mongod is restarted after the user is created
				testcontainers.WithWaitStrategyAndDeadline(2*time.Minute,
					wait.ForLog("Waiting for connections").WithOccurrence(2),
					wait.ForListeningPort(mongoPort),
				),
			)
		}
		ctr, err := mongodb.Run(ctx, mongoImage, opts...)
		testcontainers.CleanupContainer(t, ctr, testcontainers.StopTimeout(0))
		if err != nil {
			t.Fatalf("start mongod %d: %v", i, err)
		}
		ip, err := ctr.ContainerIP(ctx)
		if err != nil {
			t.Fatalf("get IP of mongod %d: %v", i, err)
		}

		// Only the first member can become primary. Without an electable secondary,
		// mongod refuses to shut down the primary unless it is forced.
		priority := 0
		if i == 0 {
			priority = 1
		}
		rs.ctrs = append(rs.ctrs, ctr)
		members = append(members, bson.M{"_id": i, "host": ip + ":27017", "priority": priority})
	}

	primary := connectMongo(t, rs.ctrs[0], "pbm:pbm@")
	err := primary.Database("admin").RunCommand(ctx, bson.D{
		{"replSetInitiate", bson.M{
			"_id":      rsName,
			"members":  members,
			"settings": bson.M{"electionTimeoutMillis": 2000}, // for faster start
		}},
	}).Err()
	if err != nil {
		t.Fatalf("initiate replica set: %v", err)
	}
	waitRSReady(t, primary)

	rs.nodes = append(rs.nodes, primary)
	for _, ctr := range rs.ctrs[1:] {
		rs.nodes = append(rs.nodes, connectMongo(t, ctr, "pbm:pbm@"))
	}

	return rs
}

// waitRSReady waits until the replica set has the primary, and all other
// members are secondaries.
func waitRSReady(t *testing.T, m *mongo.Client) {
	t.Helper()

	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	for {
		var status struct {
			Members []struct {
				State string `bson:"stateStr"`
			} `bson:"members"`
		}
		err := m.Database("admin").RunCommand(ctx, bson.D{{"replSetGetStatus", 1}}).Decode(&status)
		if err != nil {
			t.Fatalf("get replica set status: %v", err)
		}

		numMembers := make(map[string]int)
		for _, member := range status.Members {
			numMembers[member.State]++
		}
		if numMembers["PRIMARY"] == 1 && numMembers["SECONDARY"] == len(status.Members)-1 {
			return
		}
		time.Sleep(100 * time.Millisecond)
	}
}

// connectMongo connects directly to mongod in the container.
// userInfo is the "user:password@" part of the URI, empty without auth.
func connectMongo(t *testing.T, ctr testcontainers.Container, userInfo string) *mongo.Client {
	t.Helper()

	endpoint, err := ctr.PortEndpoint(t.Context(), mongoPort, "")
	if err != nil {
		t.Fatalf("get endpoint: %v", err)
	}
	node, err := connect.MongoConnect(t.Context(), "mongodb://"+userInfo+endpoint, connect.Direct(true), connect.NoRS())
	if err != nil {
		t.Fatalf("connect to %s: %v", endpoint, err)
	}
	t.Cleanup(func() { _ = node.Disconnect(context.Background()) })

	return node
}

// waitDown waits until mongod of the i-th member exits, which stops its container.
func (rs *mongoRS) waitDown(ctx context.Context, i int) error {
	for {
		state, err := rs.ctrs[i].State(ctx)
		if err != nil {
			return errors.Wrap(err, "get container state")
		}
		if !state.Running {
			return nil
		}
		time.Sleep(100 * time.Millisecond)
	}
}

// startMongoWithHostDBpath starts a standalone mongod with its dbpath mounted
// from the host, so that the lock file can be checked by the test.
// It returns mongod's dbpath and port on the host, and a connection to it.
func startMongoWithHostDBpath(t *testing.T) (*mongoCfg, *mongo.Client) {
	t.Helper()

	const port = "27017/tcp"
	ctx := t.Context()
	dbpath := t.TempDir()

	ctr, err := mongodb.Run(ctx, mongoImage,
		// without auth, mongod accepts shutdown only from localhost
		mongodb.WithUsername("pbm"),
		mongodb.WithPassword("pbm"),
		testcontainers.WithHostConfigModifier(func(hc *container.HostConfig) {
			hc.Binds = append(hc.Binds, dbpath+":/data/db")
		}),
		// files within dbpath must be accessible to the test
		testcontainers.WithConfigModifier(func(c *container.Config) {
			c.User = fmt.Sprintf("%d:%d", os.Getuid(), os.Getgid())
		}),
		// mongod is restarted after the user is created
		testcontainers.WithWaitStrategyAndDeadline(2*time.Minute,
			wait.ForLog("Waiting for connections").WithOccurrence(2),
			wait.ForListeningPort(port),
		),
	)
	testcontainers.CleanupContainer(t, ctr, testcontainers.StopTimeout(0))
	if err != nil {
		t.Fatalf("start mongod: %v", err)
	}

	endpoint, err := ctr.PortEndpoint(ctx, port, "")
	if err != nil {
		t.Fatalf("get endpoint: %v", err)
	}
	node, err := connect.MongoConnect(ctx, "mongodb://pbm:pbm@"+endpoint, connect.Direct(true), connect.NoRS())
	if err != nil {
		t.Fatalf("connect to %s: %v", endpoint, err)
	}
	t.Cleanup(func() { _ = node.Disconnect(context.Background()) })

	_, hostPort, err := net.SplitHostPort(endpoint)
	if err != nil {
		t.Fatalf("split endpoint %s: %v", endpoint, err)
	}
	tmpPort, err := strconv.Atoi(hostPort)
	if err != nil {
		t.Fatalf("parse port %s: %v", hostPort, err)
	}
	if lockFileSize(t, dbpath) == 0 {
		t.Fatal("lock file of the running mongod is empty")
	}

	return &mongoCfg{dbpath: dbpath, tmpPort: tmpPort}, node
}

// lockFileSize returns size of the mongod lock file within dbpath.
func lockFileSize(t *testing.T, dbpath string) int64 {
	t.Helper()

	f, err := os.Stat(filepath.Join(dbpath, mongofslock))
	if err != nil {
		t.Fatalf("stat lock file: %v", err)
	}
	return f.Size()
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

func TestWaitMgoFreePort(t *testing.T) {
	t.Run("wait for the port a bit", func(t *testing.T) {
		ln, err := net.Listen("tcp", ":0")
		if err != nil {
			t.Fatalf("failed to bind port: %v", err)
		}
		port := ln.Addr().(*net.TCPAddr).Port

		portUsed := 5 * time.Second
		go func() {
			time.Sleep(portUsed)
			ln.Close()
		}()

		start := time.Now()
		err = waitMgoFreePort(port)
		duration := time.Since(start)

		if err != nil {
			t.Fatalf("error while waiting for the free port: %v", err)
		}
		if duration < portUsed-time.Second ||
			duration > portUsed+2*time.Second {
			t.Fatalf("wrong duration time, want~=%v, got=%v", portUsed, duration)
		}
	})

	t.Run("sequential check", func(t *testing.T) {
		var err error
		for i := range 10 {
			start := time.Now()
			err = waitMgoFreePort(8088)
			if err != nil {
				t.Fatalf("free port err: %v", err)
			}
			t.Logf("finish %d round, with duration %s", i+1, time.Since(start))
		}
	})
}
