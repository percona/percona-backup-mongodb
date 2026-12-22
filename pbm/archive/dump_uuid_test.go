package archive

import (
	"bytes"
	"context"
	"io"
	"testing"

	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/event"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"go.mongodb.org/mongo-driver/v2/mongo/readconcern"
)

// Collections are read by the UUID they had when listed. DDL between
// listing and reading must not put one collection's documents under
// another collection's UUID.
func TestDumpCollectionsByListedUUID(t *testing.T) {
	ctx := t.Context()
	database := mClient.Database("dump_by_uuid")
	t.Cleanup(func() { require.NoError(t, database.Drop(context.Background())) })
	insert := func(coll string, docs ...bson.D) {
		_, err := database.Collection(coll).InsertMany(ctx, docs)
		require.NoError(t, err)
	}
	insert("X", bson.D{{"_id", int32(1)}, {"v", "old"}})
	insert("X_temp", bson.D{{"_id", int32(1)}, {"v", "new"}}, bson.D{{"_id", int32(2)}, {"v", "new"}})
	insert("R", bson.D{{"_id", int32(1)}})
	insert("D", bson.D{{"_id", int32(1)}})
	insert("Plain", bson.D{{"_id", int32(1)}}, bson.D{{"_id", int32(2)}}, bson.D{{"_id", int32(3)}})

	bcp, err := NewBackup(ctx, BackupOptions{Client: mClient})
	require.NoError(t, err)
	nss, err := bcp.listDBNamespaces(ctx, database.Name())
	require.NoError(t, err)
	require.Len(t, nss, 5)

	// After listing: swap X, rename R, drop D.
	admin := mClient.Database("admin")
	require.NoError(t, database.Collection("X").Drop(ctx))
	require.NoError(t, admin.RunCommand(ctx, bson.D{
		{"renameCollection", "dump_by_uuid.X_temp"}, {"to", "dump_by_uuid.X"},
	}).Err())
	require.NoError(t, admin.RunCommand(ctx, bson.D{
		{"renameCollection", "dump_by_uuid.R"}, {"to", "dump_by_uuid.R_new"},
	}).Err())
	require.NoError(t, database.Collection("D").Drop(ctx))

	files := map[string]*bytes.Buffer{}
	bcp.newFile = func(ns string) (io.WriteCloser, error) {
		buf := &bytes.Buffer{}
		files[ns] = buf
		return &metadataBuffer{buf}, nil
	}
	for _, ns := range nss {
		require.NoError(t, bcp.dumpCollection(ctx, ns), ns.NS())
	}

	got := map[string][]bson.D{}
	for ns, buf := range files {
		got[ns] = readDocs(t, buf.Bytes())
	}
	require.Equal(t, map[string][]bson.D{
		// X's UUID was dropped: nothing to dump, the replayed drop removes it.
		// X_temp's UUID is now named X: its documents stay under X_temp's UUID.
		"dump_by_uuid.X_temp": {{{"_id", int32(1)}, {"v", "new"}}, {{"_id", int32(2)}, {"v", "new"}}},
		"dump_by_uuid.R":      {{{"_id", int32(1)}}},
		"dump_by_uuid.Plain":  {{{"_id", int32(1)}}, {{"_id", int32(2)}}, {{"_id", int32(3)}}},
	}, got)
}

// find and count are sent as commands, which don't get the client's read
// concern. They must still use the read concern that PBM is configured with.
func TestDumpReadConcern(t *testing.T) {
	ctx := t.Context()
	database := mClient.Database("dump_read_concern")
	t.Cleanup(func() { require.NoError(t, database.Drop(context.Background())) })
	_, err := database.Collection("c").InsertOne(ctx, bson.D{{"_id", int32(1)}})
	require.NoError(t, err)

	for _, tc := range []struct {
		name string
		rc   *readconcern.ReadConcern
		want string
	}{
		{"default", nil, "majority"},
		{"majority", readconcern.Majority(), "majority"},
		{"local", readconcern.Local(), "local"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			sent := map[string]string{}
			monitor := &event.CommandMonitor{Started: func(_ context.Context, e *event.CommandStartedEvent) {
				if e.CommandName == "find" || e.CommandName == "count" {
					sent[e.CommandName], _ = e.Command.Lookup("readConcern", "level").StringValueOK()
				}
			}}
			client, err := mongo.Connect(options.Client().ApplyURI(mURI).SetMonitor(monitor))
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, client.Disconnect(context.Background())) })

			bcp, err := NewBackup(ctx, BackupOptions{Client: client, ReadConcern: tc.rc})
			require.NoError(t, err)
			nss, err := bcp.listDBNamespaces(ctx, database.Name())
			require.NoError(t, err)
			require.Len(t, nss, 1)
			bcp.newFile = func(string) (io.WriteCloser, error) { return &metadataBuffer{&bytes.Buffer{}}, nil }

			require.NoError(t, bcp.dumpCollection(ctx, nss[0]))
			require.Equal(t, map[string]string{"count": tc.want, "find": tc.want}, sent)
		})
	}
}

func TestCollectionRef(t *testing.T) {
	uuid := bson.Binary{Subtype: bson.TypeBinaryUUID, Data: []byte{
		0x00, 0x11, 0x22, 0x33, 0x44, 0x55, 0x66, 0x77, 0x88, 0x99, 0xaa, 0xbb, 0xcc, 0xdd, 0xee, 0xff,
	}}
	require.Equal(t, uuid, collectionRef(&NamespaceV2{Name: "c", UUID: "00112233445566778899aabbccddeeff"}))
	require.Equal(t, "c", collectionRef(&NamespaceV2{Name: "c"}))
	require.Equal(t, "c", collectionRef(&NamespaceV2{Name: "c", UUID: "not-hex"}))
}

func readDocs(t *testing.T, data []byte) []bson.D {
	t.Helper()
	var docs []bson.D
	for len(data) > 0 {
		raw, err := bson.ReadDocument(bytes.NewReader(data))
		require.NoError(t, err)
		var doc bson.D
		require.NoError(t, bson.Unmarshal(raw, &doc))
		docs = append(docs, doc)
		data = data[len(raw):]
	}
	return docs
}
