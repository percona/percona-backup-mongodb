package resync

import (
	"encoding/json"
	"io"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/percona/percona-backup-mongodb/pbm/backup"
	"github.com/percona/percona-backup-mongodb/pbm/defs"
	"github.com/percona/percona-backup-mongodb/pbm/storage"
)

type resyncTestStorage struct {
	storage.Storage
	stgType   storage.Type
	objects   []storage.FileInfo
	bodies    map[string]string
	liveStats map[string]storage.FileInfo
	lists     int
}

func (s *resyncTestStorage) Type() storage.Type { return s.stgType }

func (s *resyncTestStorage) List(prefix, suffix string) ([]storage.FileInfo, error) {
	s.lists++
	if prefix != "" {
		prefix += "/"
	}

	var files []storage.FileInfo
	for _, obj := range s.objects {
		name, ok := strings.CutPrefix(obj.Name, prefix)
		if ok && strings.HasSuffix(name, suffix) {
			obj.Name = name
			files = append(files, obj)
		}
	}
	return files, nil
}

func (s *resyncTestStorage) FileStat(name string) (storage.FileInfo, error) {
	if info, ok := s.liveStats[name]; ok {
		if info.Name == "" {
			return info, storage.ErrNotExist
		}
		return info, nil
	}
	panic("resync should use listed file stats")
}

func (s *resyncTestStorage) SourceReader(name string) (io.ReadCloser, error) {
	body, ok := s.bodies[name]
	if !ok {
		return nil, storage.ErrNotExist
	}
	return io.NopCloser(strings.NewReader(body)), nil
}

func TestResyncChecksBackupFilesFromS3Listing(t *testing.T) {
	const name = "2025-10-17T17:13:31"
	const metadata = name + defs.MetadataFileSuffix
	const filelist = name + "/rs/" + backup.FilelistName
	const data = name + "/rs/collection.wt"

	meta, err := json.Marshal(backup.BackupMeta{
		Name:       name,
		Type:       defs.PhysicalBackup,
		PBMVersion: "2.17.0",
		Status:     defs.StatusDone,
		Replsets:   []backup.BackupReplset{{Name: "rs"}},
	})
	require.NoError(t, err)

	var filelistBody strings.Builder
	filelistSize, err := (backup.Filelist{{Name: "collection.wt"}}).WriteTo(&filelistBody)
	require.NoError(t, err)

	for _, tc := range []struct {
		name   string
		files  []storage.FileInfo
		status defs.Status
		err    error
	}{
		{"complete", []storage.FileInfo{{Name: data, Size: 20}}, defs.StatusDone, nil},
		{"missing", nil, defs.StatusError, storage.ErrNotExist},
		{"empty", []storage.FileInfo{{Name: data, Size: 0}}, defs.StatusError, storage.ErrEmpty},
	} {
		t.Run(tc.name, func(t *testing.T) {
			raw := &resyncTestStorage{
				objects: append([]storage.FileInfo{
					{Name: metadata, Size: int64(len(meta))},
					{Name: filelist, Size: filelistSize},
				}, tc.files...),
				bodies: map[string]string{metadata: string(meta), filelist: filelistBody.String()},
			}
			if tc.err == storage.ErrNotExist {
				raw.liveStats = map[string]storage.FileInfo{data: {}}
			}
			stg := storage.NewSplitMergeMW(raw, 1)

			backups, err := getAllBackupMetaFromStorage(t.Context(), stg)
			require.NoError(t, err)
			require.Len(t, backups, 1)
			require.Equal(t, tc.status, backups[0].Status)
			if tc.err != nil {
				require.Contains(t, backups[0].Err, tc.err.Error())
			}
			require.Equal(t, 1, raw.lists)
		})
	}
}

func TestResyncUsesListedSizesForSplitChunks(t *testing.T) {
	const name = defs.PITRfsPrefix + "/rs/chunk"
	const outside = defs.PITRfsPrefix + "-other/object"
	const unknown = defs.PITRfsPrefix + "/rs/unknown-size"
	for _, backend := range []storage.Type{
		storage.S3, storage.Minio, storage.Filesystem, storage.Azure, storage.GCS, storage.OCI, storage.OSS,
	} {
		t.Run(string(backend), func(t *testing.T) {
			raw := &resyncTestStorage{
				stgType: backend,
				objects: []storage.FileInfo{
					{Name: name, Size: storage.GiB},
					{Name: name + ".pbmpart.1", Size: 20},
					{Name: name + "-orphan.pbmpart.1", Size: 20},
					{Name: unknown, NeedsStat: true},
				},
				liveStats: map[string]storage.FileInfo{
					name + "-orphan": {},
					outside:          {Name: outside, Size: 10},
					unknown:          {Name: unknown, Size: 30},
				},
			}
			stg := storage.NewSplitMergeMW(raw, 1)

			files, listed, err := listResyncFiles(stg, defs.PITRfsPrefix, "")
			require.NoError(t, err)
			require.Len(t, files, 3)
			info, err := listed.FileStat(name)
			require.NoError(t, err)
			require.Equal(t, storage.GiB+20, info.Size)
			_, err = listed.FileStat(name + "-orphan")
			require.ErrorIs(t, err, storage.ErrNotExist)
			for _, key := range []string{outside, unknown} {
				info, err = listed.FileStat(key)
				require.NoError(t, err)
				require.Equal(t, raw.liveStats[key], info)
			}
			require.Equal(t, 1, raw.lists)
		})
	}
}

func TestResyncReadsRestoreMetadataFromS3Listing(t *testing.T) {
	const name = "2025-10-17T17:13:31"
	const metadata = defs.PhysRestoresDir + "/" + name + ".json"
	const meta = `{"name":"` + name + `","status":"done"}`
	raw := &resyncTestStorage{
		objects: []storage.FileInfo{
			{Name: metadata, Size: int64(len(meta))},
		},
		bodies: map[string]string{metadata: meta},
	}
	stg := storage.NewSplitMergeMW(raw, 1)

	files, listed, err := listResyncFiles(stg, defs.PhysRestoresDir, ".json")
	require.NoError(t, err)
	restores := readRestoreMetadata(t.Context(), listed, files, false)
	require.Len(t, restores, 1)
	require.Equal(t, name, restores[0].Name)
	require.Equal(t, defs.StatusDone, restores[0].Status)
	require.Equal(t, 2, raw.lists)
}
