package restore

import (
	"bytes"
	"encoding/json"
	"os"
	"path"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"go.uber.org/zap"

	"github.com/percona/percona-backup-mongodb/x/pbm/backup"
	"github.com/percona/percona-backup-mongodb/x/pbm/compress"
	"github.com/percona/percona-backup-mongodb/x/pbm/config"
	fsconfig "github.com/percona/percona-backup-mongodb/x/pbm/config/fs"
	"github.com/percona/percona-backup-mongodb/x/pbm/defs"
	"github.com/percona/percona-backup-mongodb/x/pbm/errors"
	"github.com/percona/percona-backup-mongodb/x/pbm/storage"
	"github.com/percona/percona-backup-mongodb/x/pbm/storage/fs"
	"github.com/percona/percona-backup-mongodb/x/pbm/topo"
	"github.com/percona/percona-backup-mongodb/x/pbm/version"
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

func TestResolveBcpFiles(t *testing.T) {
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

			got, size, err := env.svc.resolveBcpFiles(t.Context(), env.stg, mCfg, &restoreCfg{}, bcp)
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

			got, size, err := env.svc.resolveBcpFiles(t.Context(), env.stg, mCfg, &restoreCfg{}, bcp)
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

			got, _, err := env.svc.resolveBcpFiles(t.Context(), env.stg, mCfg, &restoreCfg{}, bcp)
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

			got, size, err := env.svc.resolveBcpFiles(t.Context(), env.stg, mCfg, &restoreCfg{}, target)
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

			_, size, err := env.svc.resolveBcpFiles(t.Context(), env.stg, mCfg, &restoreCfg{}, target)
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

			got, _, err := env.svc.resolveBcpFiles(t.Context(), env.stg, mCfg, &restoreCfg{}, target)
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

			_, _, err := env.svc.resolveBcpFiles(t.Context(), env.stg, mCfg, &restoreCfg{}, target)
			if !errors.Is(err, backup.ErrNotFound) {
				t.Errorf("err = %v, want %v", err, backup.ErrNotFound)
			}
		})
	})

	t.Run("replica set", func(t *testing.T) {
		t.Run("name is mapped to the one in the backup", func(t *testing.T) {
			env := newBcpEnv(t)
			list := backup.Filelist{{Name: "a.wt", Size: 50}}
			bcp := env.addBackup(t, "bcp", "", "source", 50, list)
			rCfg := &restoreCfg{rsMap: map[string]string{"source": rsName}}

			got, _, err := env.svc.resolveBcpFiles(t.Context(), env.stg, mCfg, rCfg, bcp)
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

			_, _, err := env.svc.resolveBcpFiles(t.Context(), env.stg, mCfg, &restoreCfg{}, bcp)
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

		_, _, err := env.svc.resolveBcpFiles(t.Context(), env.stg, mCfg, &restoreCfg{}, bcp)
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

				bcpFiles, size, err := env.svc.resolveBcpFiles(t.Context(), env.stg, mCfg, &restoreCfg{}, bcp)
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
		rsMap := map[string]string{"target": "source"}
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

	return &bcpEnv{svc: &PhysSvc{lg: zap.NewNop(), bcpRepo: bcpRepo}, stg: stg}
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
