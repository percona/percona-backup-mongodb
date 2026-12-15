package resync

import (
	"context"
	"runtime"
	"strings"
	"sync"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"

	"github.com/percona/percona-backup-mongodb/pbm/backup"
	"github.com/percona/percona-backup-mongodb/pbm/config"
	"github.com/percona/percona-backup-mongodb/pbm/connect"
	"github.com/percona/percona-backup-mongodb/pbm/defs"
	"github.com/percona/percona-backup-mongodb/pbm/errors"
	"github.com/percona/percona-backup-mongodb/pbm/log"
	"github.com/percona/percona-backup-mongodb/pbm/oplog"
	"github.com/percona/percona-backup-mongodb/pbm/restore"
	"github.com/percona/percona-backup-mongodb/pbm/storage"
	"github.com/percona/percona-backup-mongodb/pbm/util"
)

// Resync sync oplog, backup, and restore meta from provided storage.
//
// It checks for read and write permissions, drops all meta from the database
// and populate it again by reading meta from the storage.
func Resync(
	ctx context.Context,
	conn connect.Client,
	cfg *config.StorageConf,
	node string,
	includeRestores bool,
) error {
	l := log.LogEventFromContext(ctx)

	stg, err := util.StorageFromConfig(cfg, node, l)
	if err != nil {
		return errors.Wrap(err, "unable to get backup store")
	}
	defer storage.Close(stg, l)

	err = storage.HasReadAccess(ctx, stg)
	if err != nil {
		if !errors.Is(err, storage.ErrUninitialized) {
			return errors.Wrap(err, "check read access")
		}

		err = util.Initialize(ctx, stg)
		if err != nil {
			return errors.Wrap(err, "init storage")
		}
	} else {
		// check write permission and update PBM version
		err = util.Reinitialize(ctx, stg)
		if err != nil {
			return errors.Wrap(err, "reinit storage")
		}
	}

	err = SyncBackupList(ctx, conn, cfg, "", node)
	if err != nil {
		l.Error("failed sync backup metadata: %v", err)
	}

	err = resyncOplogRange(ctx, conn, stg)
	if err != nil {
		l.Error("failed sync oplog range: %v", err)
	}

	err = resyncPhysicalRestores(ctx, conn, stg, includeRestores)
	if err != nil {
		l.Error("failed sync physical restore metadata: %v", err)
	}

	return nil
}

func ClearBackupList(ctx context.Context, conn connect.Client, profile string) error {
	var filter bson.D
	if profile == "" {
		// from main storage
		filter = bson.D{
			{"store.profile", nil},
		}
	} else {
		filter = bson.D{
			{"store.profile", true},
			{"store.name", profile},
		}
	}

	_, err := conn.BcpCollection().DeleteMany(ctx, filter)
	if err != nil {
		return errors.Wrapf(err, "delete all backup meta from db")
	}

	return nil
}

func SyncBackupList(
	ctx context.Context,
	conn connect.Client,
	cfg *config.StorageConf,
	profile string,
	node string,
) error {
	l := log.LogEventFromContext(ctx)
	if profile == "" {
		l.Info("syncing backup list for main storage")
	} else {
		l.Info("syncing backup list for profile %q", profile)
	}

	stg, err := util.StorageFromConfig(cfg, node, l)
	if err != nil {
		return errors.Wrap(err, "storage from config")
	}
	defer storage.Close(stg, l)

	err = ClearBackupList(ctx, conn, profile)
	if err != nil {
		return errors.Wrapf(err, "clear backup list")
	}

	backupList, err := getAllBackupMetaFromStorage(ctx, stg)
	if err != nil {
		return errors.Wrap(err, "get all backups meta from the storage")
	}

	l.Debug("got backups list: %v", len(backupList))

	if len(backupList) == 0 {
		return nil
	}

	backupStore := backup.Storage{
		Name:        profile,
		IsProfile:   profile != "",
		StorageConf: *cfg,
	}

	for i := range backupList {
		// overwriting config allows PBM to download files from the current deployment
		backupList[i].Store = backupStore
	}

	return insertBackupList(ctx, conn, backupList)
}

func insertBackupList(
	ctx context.Context,
	conn connect.Client,
	backups []*backup.BackupMeta,
) error {
	concurrencyNumber := runtime.NumCPU()

	inC := make(chan *backup.BackupMeta)
	errC := make(chan error, concurrencyNumber)

	wg := &sync.WaitGroup{}
	wg.Add(concurrencyNumber)
	for range concurrencyNumber {
		go func() {
			defer wg.Done()
			l := log.LogEventFromContext(ctx)

			var err error
			for bcp := range inC {
				l.Debug("bcp: %v", bcp.Name)

				if bcp.Store.IsProfile {
					_, err = conn.BcpCollection().InsertOne(ctx, bcp)
					if mongo.IsDuplicateKeyError(err) {
						continue
					}
				} else {
					_, err = conn.BcpCollection().ReplaceOne(ctx,
						bson.D{{"name", bcp.Name}},
						bcp,
						options.Replace().SetUpsert(true))
				}
				if err != nil {
					errC <- errors.Wrapf(err, "backup %q", bcp.Name)
				}
			}
		}()
	}

	go func() {
		for _, bcp := range backups {
			inC <- bcp
		}

		close(inC)
		wg.Wait()
		close(errC)
	}()

	var errs []error
	for err := range errC {
		errs = append(errs, err)
	}
	if len(errs) != 0 {
		return errors.Errorf("write backup meta:\n%v", errors.Join(errs...))
	}

	return nil
}

func resyncOplogRange(
	ctx context.Context,
	conn connect.Client,
	stg storage.Storage,
) error {
	l := log.LogEventFromContext(ctx)

	_, err := conn.PITRChunksCollection().DeleteMany(ctx, bson.M{})
	if err != nil {
		return errors.Wrapf(err, "clean up %s", defs.PITRChunksCollection)
	}

	chunkFiles, stg, err := listChunks(stg)
	if err != nil {
		return errors.Wrap(err, "get list of pitr chunks")
	}

	chunks := make([]any, 0, len(chunkFiles))
	for _, file := range chunkFiles {
		info, err := statChunk(stg, file)
		if err != nil {
			l.Warning("skip pitr chunk %s/%s because of %v", defs.PITRfsPrefix, file.Name, err)
			continue
		}

		chunk := oplog.MakeChunkMetaFromFilepath(file.Name)
		if chunk != nil {
			chunk.Size = info.Size
			chunks = append(chunks, chunk)
		}
	}

	if len(chunks) == 0 {
		return nil
	}

	_, err = conn.PITRChunksCollection().InsertMany(ctx, chunks)
	if err != nil {
		return errors.Wrap(err, "insert retrieved pitr meta")
	}

	return nil
}

func resyncPhysicalRestores(
	ctx context.Context,
	conn connect.Client,
	stg storage.Storage,
	includeRestores bool,
) error {
	_, err := conn.RestoresCollection().DeleteMany(ctx, bson.D{})
	if err != nil {
		return errors.Wrap(err, "delete all documents")
	}

	restoreFiles, stg, err := listResyncFiles(stg, defs.PhysRestoresDir, ".json")
	if err != nil {
		return errors.Wrap(err, "get physical restores list from the storage")
	}

	log.LogEventFromContext(ctx).
		Debug("got physical restores list: %v", len(restoreFiles))

	if len(restoreFiles) == 0 {
		return nil
	}

	restoreMeta := readRestoreMetadata(ctx, stg, restoreFiles, includeRestores)
	if len(restoreMeta) == 0 {
		return nil
	}

	docs := make([]any, len(restoreMeta))
	for i, m := range restoreMeta {
		docs[i] = m
	}

	_, err = conn.RestoresCollection().InsertMany(ctx, docs)
	if err != nil {
		return errors.Wrap(err, "insert restore meta into db")
	}

	return nil
}

func statChunk(stg storage.Storage, file storage.FileInfo) (storage.FileInfo, error) {
	if file.NeedsStat {
		return stg.FileStat(defs.PITRfsPrefix + "/" + file.Name)
	}
	if file.Size == 0 {
		return file, storage.ErrEmpty
	}
	return file, nil
}

func listChunks(stg storage.Storage) ([]storage.FileInfo, storage.Storage, error) {
	if split, ok := stg.(*storage.SplitMergeMiddleware); ok {
		return split.ListForScan(defs.PITRfsPrefix)
	}

	files, err := stg.List(defs.PITRfsPrefix, "")
	for i := range files {
		files[i].NeedsStat = true
	}
	return files, stg, err
}

func listResyncFiles(stg storage.Storage, prefix, suffix string) ([]storage.FileInfo, storage.Storage, error) {
	if split, ok := stg.(*storage.SplitMergeMiddleware); ok {
		return split.ListWithFileStats(prefix, suffix)
	}

	files, err := stg.List(prefix, suffix)
	return files, stg, err
}

func getAllBackupMetaFromStorage(
	ctx context.Context,
	stg storage.Storage,
) ([]*backup.BackupMeta, error) {
	l := log.LogEventFromContext(ctx)

	backupFiles, stg, err := listResyncFiles(stg, "", defs.MetadataFileSuffix)
	if err != nil {
		return nil, errors.Wrap(err, "get a backups list from the storage")
	}

	backupMeta := make([]*backup.BackupMeta, 0, len(backupFiles))
	for _, b := range backupFiles {
		meta, err := backup.ReadMetadata(stg, b.Name)
		if err != nil {
			l.Error("read metadata of backup %s: %v", b.Name, err)
			continue
		}

		err = backup.CheckBackupDataFiles(ctx, stg, meta)
		if err != nil {
			l.Warning("skip snapshot %s: %v", meta.Name, err)
			meta.Status = defs.StatusError
			meta.Err = err.Error()
		}

		backupMeta = append(backupMeta, meta)
	}

	return backupMeta, nil
}

func readRestoreMetadata(
	ctx context.Context,
	stg storage.Storage,
	restoreFiles []storage.FileInfo,
	includeRestores bool,
) []*restore.RestoreMeta {
	l := log.LogEventFromContext(ctx)

	targets := restoreFiles
	if !includeRestores && len(restoreFiles) > 0 {
		l.Debug("only processing last restore")
		latest := restoreFiles[0]
		for _, f := range restoreFiles {
			if f.Name > latest.Name {
				latest = f
			}
		}
		targets = []storage.FileInfo{latest}
	}

	rv := make([]*restore.RestoreMeta, 0, len(targets))
	for _, file := range targets {
		filename := strings.TrimSuffix(file.Name, ".json")
		meta, err := restore.GetPhysRestoreMeta(filename, stg, l)
		if err != nil {
			l.Error("get restore meta from storage: %s: %v", file.Name, err)
			if meta == nil {
				continue
			}
		}

		rv = append(rv, meta)
	}

	return rv
}
