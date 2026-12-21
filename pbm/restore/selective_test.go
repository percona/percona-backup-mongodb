package restore

import (
	"bytes"
	"testing"

	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"

	"github.com/percona/percona-backup-mongodb/pbm/backup"
	"github.com/percona/percona-backup-mongodb/pbm/defs"
	"github.com/percona/percona-backup-mongodb/pbm/oplog"
	"github.com/percona/percona-backup-mongodb/pbm/storage/fs"
	"github.com/percona/percona-backup-mongodb/pbm/topo"
)

func TestFetchAvailability(t *testing.T) {
	isConfigSrv := true
	bcp := &backup.BackupMeta{
		Replsets: []backup.BackupReplset{
			{Name: "cfg", IsConfigSvr: &isConfigSrv, DumpName: "backup/cfg/metadata.json"},
		},
	}
	tests := []struct {
		name       string
		configSize int64
		userSize   int64
		want       bool
	}{
		{
			name:       "empty user collections do not hide nonempty routing collections",
			configSize: 100,
			userSize:   0,
			want:       true,
		},
		{
			name:       "nonempty user collections do not mark empty routing collections available",
			configSize: 0,
			userSize:   100,
			want:       false,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			// User entries follow config entries to expose collection-name-only
			// matching that would overwrite the routing availability flags.
			var namespaces []bson.M
			for _, db := range []string{defs.ConfigDB, "test"} {
				size := tt.configSize
				if db != defs.ConfigDB {
					size = tt.userSize
				}
				for _, coll := range []string{databasesNS, collectionsNS, chunksNS} {
					namespaces = append(namespaces, bson.M{"db": db, "collection": coll, "size": size})
				}
			}
			data, err := bson.MarshalExtJSON(bson.M{"namespaces": namespaces}, true, false)
			require.NoError(t, err)

			got, err := fetchAvailability(bcp, newTestStorage(bytes.NewBuffer(data)))
			require.NoError(t, err)
			require.Equal(t, map[string]bool{
				databasesNS:   tt.want,
				collectionsNS: tt.want,
				chunksNS:      tt.want,
			}, got)
		})
	}
}

func TestReadCatalogCollections(t *testing.T) {
	stg, err := fs.New(&fs.Config{Path: t.TempDir()})
	require.NoError(t, err)

	const dumpName = "backup/cfg/metadata.json"
	isConfigSrv := true
	bcp := &backup.BackupMeta{
		Name: "backup",
		Replsets: []backup.BackupReplset{
			{Name: "cfg", IsConfigSvr: &isConfigSrv, DumpName: dumpName},
		},
	}
	manifest := `{"namespaces":[{"db":"config","collection":"collections","size":100}]}`
	require.NoError(t, stg.Save(dumpName, bytes.NewBufferString(manifest)))

	orders := bson.Binary{Subtype: bson.TypeBinaryUUID, Data: []byte("orders0000000000")}
	items := bson.Binary{Subtype: bson.TypeBinaryUUID, Data: []byte("items00000000000")}
	var dump []byte
	for _, doc := range []bson.D{
		{{"_id", "sales.orders"}, {"uuid", orders}},
		{{"_id", "sales.items"}, {"uuid", items}},
	} {
		raw, err := bson.Marshal(doc)
		require.NoError(t, err)
		dump = append(dump, raw...)
	}
	require.NoError(t, stg.Save("backup/cfg/"+defs.ConfigCollectionsNS, bytes.NewReader(dump)))

	r := &Restore{
		brief:  topo.NodeBrief{SetName: "restored-cfg"},
		rsMap:  map[string]string{"cfg": "restored-cfg"},
		bcpStg: stg,
	}
	catalog, err := r.readCatalogCollections(bcp)
	require.NoError(t, err)
	require.ElementsMatch(t, []oplog.CatalogCollection{
		{Namespace: "sales.orders", UUID: [16]byte(orders.Data)},
		{Namespace: "sales.items", UUID: [16]byte(items.Data)},
	}, catalog)
}
