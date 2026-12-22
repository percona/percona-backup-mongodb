package oplog

import (
	"bytes"
	"context"
	"encoding/hex"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/mongodb/mongo-tools/common/bsonutil"
	"github.com/mongodb/mongo-tools/common/db"
	"github.com/mongodb/mongo-tools/common/idx"
	"github.com/mongodb/mongo-tools/mongorestore/ns"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"

	"github.com/percona/percona-backup-mongodb/pbm/defs"
	"github.com/percona/percona-backup-mongodb/pbm/errors"
	pbmidx "github.com/percona/percona-backup-mongodb/pbm/idx"
	"github.com/percona/percona-backup-mongodb/pbm/log"
	"github.com/percona/percona-backup-mongodb/pbm/snapshot"
	"github.com/percona/percona-backup-mongodb/pbm/topo"
	"github.com/percona/percona-backup-mongodb/pbm/version"
)

func newOplogRestoreTest(mdb mDBCl) *OplogRestore {
	noUUID, _ := ns.NewMatcher(dontPreserveUUID)
	matcher, _ := ns.NewMatcher(append(snapshot.ExcludeFromRestore, excludeFromOplog...))
	return &OplogRestore{
		mdb:          mdb,
		ver:          &db.Version{7, 0, 0},
		excludeNS:    matcher,
		noUUIDns:     noUUID,
		preserveUUID: true,
		indexCatalog: pbmidx.NewCatalog(&version.MongoVersion{Version: []int{7, 0, 0}}),
		nodeInfo:     &topo.NodeInfo{},
		log:          log.DiscardEvent,
	}
}

type mdbTestClient struct {
	applyOpsInv []map[string]string
	appliedOps  []db.Oplog
	applyErr    error
	// uuids, if set, has the collections' UUIDs by namespace, for lookups.
	uuids map[string]bson.Binary
}

func newMDBTestClient() *mdbTestClient {
	return &mdbTestClient{applyOpsInv: []map[string]string{}}
}

func (d *mdbTestClient) getUUIDForNS(_ context.Context, ns string) (bson.Binary, error) {
	if d.uuids != nil {
		return d.uuids[ns], nil
	}
	return bson.Binary{Subtype: 0x00, Data: []byte{0x01, 0x02, 0x03}}, nil
}

func (d *mdbTestClient) getChunkUUID(_ context.Context, _ bson.ObjectID) (bson.Binary, error) {
	return bson.Binary{}, errors.New("unexpected chunk UUID lookup")
}

func (d *mdbTestClient) ensureCollExists(_ string) error {
	return nil
}

func (d *mdbTestClient) documentExists(_ context.Context, _ string, _ any) (bool, error) {
	return false, errors.New("unexpected documentExists call")
}

func (d *mdbTestClient) collectionName(_ context.Context, dbName string, uuid bson.Binary) (string, error) {
	if d.uuids == nil {
		return "", errors.New("unexpected collectionName call")
	}
	for ns, u := range d.uuids {
		if coll, ok := strings.CutPrefix(ns, dbName+"."); ok && bytes.Equal(u.Data, uuid.Data) {
			return coll, nil
		}
	}
	return "", nil
}

func (d *mdbTestClient) applyOps(entries []interface{}) error {
	if len(entries) != 1 {
		return errors.New("applyOps without single oplog entry")
	}

	oe := entries[0].(db.Oplog)
	invParams := map[string]string{
		"op": oe.Operation,
		"ns": oe.Namespace,
	}
	if oe.Operation == "c" && oe.Object != nil && len(oe.Object) > 0 {
		invParams["cmd"] = oe.Object[0].Key
		invParams["coll"] = oe.Object[0].Value.(string)
	}
	if len(oe.Query) > 0 {
		invParams["o2"] = "1"
	}
	d.applyOpsInv = append(d.applyOpsInv, invParams)
	d.appliedOps = append(d.appliedOps, oe)

	return d.applyErr
}

// failingApplyMDB returns a chosen apply error while retaining real database lookups.
type failingApplyMDB struct {
	mDBCl
	applyErr error
}

func (d *failingApplyMDB) applyOps(_ []interface{}) error { return d.applyErr }

func TestHandleNonTxnOpCreateStripsO2(t *testing.T) {
	db := newMDBTestClient()
	oRestore := newOplogRestoreTest(db)

	uuid := bson.Binary{Subtype: 0x04, Data: []byte{1, 2, 3, 4}}
	op := dbOplogCreateWithO2(uuid)

	err := oRestore.handleNonTxnOp(op)
	require.NoError(t, err)
	require.Len(t, db.applyOpsInv, 1)
	require.Equal(t, "create", db.applyOpsInv[0]["cmd"])
	require.Empty(t, db.applyOpsInv[0]["o2"])
}

func TestCloneEntryRemappedCreateStripsO2(t *testing.T) {
	oRestore := newOplogRestoreTest(newMDBTestClient())
	err := oRestore.SetCloneNS(context.Background(), snapshot.CloneNS{
		FromNS: "mydb.c1",
		ToNS:   "restored.c1_clone",
	})
	require.NoError(t, err)

	uuid := bson.Binary{Subtype: 0x04, Data: []byte{1, 2, 3, 4}}
	op := dbOplogCreateWithO2(uuid)

	oRestore.cloneEntry(&op)

	require.Equal(t, "restored.$cmd", op.Namespace)
	require.Equal(t, "c1_clone", op.Object[0].Value)
	require.Nil(t, op.UI)
	require.Empty(t, op.Query)
}

func TestCloneEntryDoesNotStripCreateO2WithoutCloneNS(t *testing.T) {
	oRestore := newOplogRestoreTest(newMDBTestClient())

	uuid := bson.Binary{Subtype: 0x04, Data: []byte{1, 2, 3, 4}}
	op := dbOplogCreateWithO2(uuid)

	oRestore.cloneEntry(&op)

	require.Equal(t, "mydb.$cmd", op.Namespace)
	require.Equal(t, "c1", op.Object[0].Value)
	require.NotNil(t, op.UI)
	require.NotEmpty(t, op.Query)
}

func TestCloneEntryPreservesO2ForClonedUpdate(t *testing.T) {
	oRestore := newOplogRestoreTest(newMDBTestClient())
	err := oRestore.SetCloneNS(context.Background(), snapshot.CloneNS{
		FromNS: "mydb.c1",
		ToNS:   "restored.c1_clone",
	})
	require.NoError(t, err)

	op := *createUpdateOp(t, "mydb.c1")

	oRestore.cloneEntry(&op)

	require.Equal(t, "restored.c1_clone", op.Namespace)
	require.Nil(t, op.UI)
	require.NotEmpty(t, op.Query)
}

func dbOplogCreateWithO2(uuid bson.Binary) db.Oplog {
	return db.Oplog{
		Operation: "c",
		Namespace: "mydb.$cmd",
		UI:        &uuid,
		Object: bson.D{
			{"create", "c1"},
			{"idIndex", bson.D{
				{"v", int32(2)},
				{"key", bson.D{{"_id", int32(1)}}},
				{"name", "_id_"},
			}},
		},
		Query: bson.D{
			{"catalogId", int64(1)},
			{"ident", "collection-ident"},
			{"idIndexIdent", "index-ident"},
		},
	}
}

func TestIsOpForCloning(t *testing.T) {
	oRestore := newOplogRestoreTest(&mdbTestClient{})
	_ = oRestore.SetCloneNS(context.Background(), snapshot.CloneNS{FromNS: "mydb.cloningFrom", ToNS: "mydb.cloningTo"})

	testCases := []struct {
		desc         string
		entry        *db.Oplog
		isForCloning bool
	}{
		// i op
		{
			desc:         "insert op for cloning ",
			entry:        createInsertOp(t, "mydb.cloningFrom"),
			isForCloning: true,
		},
		{
			desc:         "insert op, collection not for cloning",
			entry:        createInsertOp(t, "mydb.x"),
			isForCloning: false,
		},
		{
			desc:         "insert op, db not for cloning",
			entry:        createInsertOp(t, "x.cloningFrom"),
			isForCloning: false,
		},

		// u op
		{
			desc:         "update op for cloning ",
			entry:        createUpdateOp(t, "mydb.cloningFrom"),
			isForCloning: true,
		},
		{
			desc:         "update op, collection not for cloning",
			entry:        createUpdateOp(t, "mydb.x"),
			isForCloning: false,
		},
		{
			desc:         "update op, db not for cloning",
			entry:        createUpdateOp(t, "x.cloningFrom"),
			isForCloning: false,
		},

		// d op
		{
			desc:         "delete op for cloning ",
			entry:        createDeleteOp(t, "mydb.cloningFrom"),
			isForCloning: true,
		},
		{
			desc:         "delete op, collection not for cloning",
			entry:        createDeleteOp(t, "mydb.x"),
			isForCloning: false,
		},
		{
			desc:         "delete op, db not for cloning",
			entry:        createDeleteOp(t, "x.cloningFrom"),
			isForCloning: false,
		},
	}

	for _, tC := range testCases {
		t.Run(tC.desc, func(t *testing.T) {
			res := oRestore.isOpForCloning(tC.entry)
			if res != tC.isForCloning {
				t.Errorf("%s: for entry: %+v isOpForCloning is: %t, but it should be opposite",
					tC.desc, tC.entry, tC.isForCloning)
			}
		})
	}
}

func TestIsOpAllowed(t *testing.T) {
	testCases := []struct {
		desc      string
		entry     *db.Oplog
		opAllowed bool
	}{
		{
			desc:      "any other than config",
			entry:     createInsertOp(t, "db1.c1"),
			opAllowed: true,
		},
		{
			desc:      "config.chunks",
			entry:     createInsertOp(t, "config.chunks"),
			opAllowed: true,
		},
		{
			desc:      "config.collections",
			entry:     createInsertOp(t, "config.collections"),
			opAllowed: true,
		},
		{
			desc:      "config.databases",
			entry:     createInsertOp(t, "config.databases"),
			opAllowed: true,
		},
		{
			desc:      "config.shards",
			entry:     createInsertOp(t, "config.shards"),
			opAllowed: true,
		},
		{
			desc:      "config.tags",
			entry:     createUpdateOp(t, "config.tags"),
			opAllowed: true,
		},
		{
			desc:      "config.version",
			entry:     createDeleteOp(t, "config.version"),
			opAllowed: true,
		},
		{
			desc:      "dissalowed config collection",
			entry:     createInsertOp(t, "config.mongos"),
			opAllowed: false,
		},
		{
			desc:      "wrong config.settings doc will not break",
			entry:     createDeleteOp(t, "config.settings"),
			opAllowed: true,
		},
		{
			desc:      "settings doc for balancer",
			entry:     configSettingsBalancerEntry(),
			opAllowed: false,
		},
		{
			desc:      "settings doc for automerge",
			entry:     configSettingsAutomergeEntry(),
			opAllowed: false,
		},
		{
			desc:      "allowed settings doc",
			entry:     configSettingsAnyOtherEntry(),
			opAllowed: true,
		},
	}

	for _, tC := range testCases {
		t.Run(tC.desc, func(t *testing.T) {
			res := isOpAllowed(tC.entry)
			if res != tC.opAllowed {
				t.Errorf("%s: for entry: %+v isOpAllowed is: %t, but it should be opposite",
					tC.desc, tC.entry, tC.opAllowed)
			}
		})
	}
}

func TestIsConfigCollectionsDocAllowed(t *testing.T) {
	tUUID := "06f587d338174590ad1cadd65bf9ee4f"
	tUUID2 := "06f587d338174590ad1cadd65bf9ee4a"
	testCases := []struct {
		desc         string
		entry        *db.Oplog
		sessUUID     string
		wantSessUUID string
		opAllowed    bool
	}{
		{
			desc:         "not config db entry, sess uuid specified",
			entry:        createInsertOp(t, "a.b"),
			sessUUID:     tUUID,
			wantSessUUID: tUUID,
			opAllowed:    true,
		},
		{
			desc:         "not config db entry, sess uuid unspecified",
			entry:        createInsertOp(t, "a.b"),
			sessUUID:     "",
			wantSessUUID: "",
			opAllowed:    true,
		},
		{
			desc:         "not config.collections entry",
			entry:        createConfigChunksEntry("abc"),
			sessUUID:     tUUID,
			wantSessUUID: tUUID,
			opAllowed:    true,
		},
		{
			desc:         "config.collections entry for sessions with empty uuid",
			entry:        createConfigCollectionsEntry("config.system.sessions", ""),
			sessUUID:     tUUID,
			wantSessUUID: tUUID,
			opAllowed:    false,
		},
		{
			desc:         "config.collections entry for sessions that should not be allowed",
			entry:        createConfigCollectionsEntry("config.system.sessions", tUUID),
			sessUUID:     tUUID,
			wantSessUUID: tUUID,
			opAllowed:    false,
		},
		{
			desc:         "config.collections entry for session that doesn't match uuid",
			entry:        createConfigCollectionsEntry("config.system.sessions", tUUID),
			sessUUID:     tUUID2,
			wantSessUUID: tUUID2,
			opAllowed:    false,
		},
		{
			desc:         "insert config.collections entry for session and sessUUID is not specified",
			entry:        createConfigCollectionsEntry("config.system.sessions", tUUID),
			sessUUID:     "",
			wantSessUUID: tUUID,
			opAllowed:    false,
		},
	}

	for _, tC := range testCases {
		t.Run(tC.desc, func(t *testing.T) {
			sessUUID := tC.sessUUID
			res := isConfigCollectionsDocAllowed(tC.entry, &sessUUID)

			if res != tC.opAllowed {
				t.Errorf("%s: for entry: %+v isConfigCollectionsDocAllowed is: %t, but it should be opposite",
					tC.desc, tC.entry, res)
			}

			if tC.wantSessUUID != sessUUID {
				t.Errorf("%s: wrong sessUUID, want=%s, got=%s",
					tC.desc, tC.wantSessUUID, sessUUID)
			}
		})
	}
}

func TestIsConfigChunksDocAllowed(t *testing.T) {
	testCases := []struct {
		desc      string
		entry     *db.Oplog
		uuid      string
		opAllowed bool
	}{
		{
			desc:      "not config db entry",
			entry:     createInsertOp(t, "a.b"),
			opAllowed: true,
		},
		{
			desc:      "not config.chunks entry",
			entry:     createConfigCollectionsEntry("abc", "06f587d338174590ad1cadd65bf9ee5a"),
			uuid:      "06f587d338174590ad1cadd65bf9ee5a",
			opAllowed: true,
		},
		{
			desc:      "empty uuid",
			entry:     createConfigChunksEntry(""),
			uuid:      "06f587d338174590ad1cadd65bf9ee4f",
			opAllowed: true,
		},
		{
			desc:      "config.chunks entry for sessions that should not be allowed",
			entry:     createConfigChunksEntry("06f587d338174590ad1cadd65bf9ee4f"),
			uuid:      "06f587d338174590ad1cadd65bf9ee4f",
			opAllowed: false,
		},
		{
			desc:      "config.chunks entry for session that doesn't match uuid",
			entry:     createConfigChunksEntry("06f587d338174590ad1cadd65bf9ee5a"),
			uuid:      "06f587d338174590ad1cadd65bf9ee4f",
			opAllowed: true,
		},
	}

	for _, tC := range testCases {
		t.Run(tC.desc, func(t *testing.T) {
			res := isConfigChunksDocAllowed(tC.entry, tC.uuid)
			if res != tC.opAllowed {
				t.Errorf("%s: for entry: %+v isConfigChunksDocAllowed is: %t, but it should be opposite",
					tC.desc, tC.entry, res)
			}
		})
	}
}

func TestIsRoutingDocExcluded(t *testing.T) {
	tUUID := "06f587d338174590ad1cadd65bf9ee4f"
	tUUID2 := "06f587d338174590ad1cadd65bf9ee4a"
	testCases := []struct {
		desc         string
		entry        *db.Oplog
		sessUUID     string
		wantSessUUID string
		excluded     bool
	}{
		{
			desc:         "different ns, op should be included",
			entry:        createInsertOp(t, "a.b"),
			sessUUID:     tUUID,
			wantSessUUID: tUUID,
			excluded:     false,
		},
		{
			desc:         "config.collections should be included, sessUUID specified",
			entry:        createConfigCollectionsEntry("a.b", tUUID),
			sessUUID:     tUUID2,
			wantSessUUID: tUUID2,
			excluded:     false,
		},
		{
			desc:         "config.collections should be included, sessUUID not specified",
			entry:        createConfigCollectionsEntry("a.b", tUUID),
			sessUUID:     "",
			wantSessUUID: "",
			excluded:     false,
		},
		{
			desc:         "config.collections should be excluded, sessUUID specified",
			entry:        createConfigCollectionsEntry("config.system.sessions", tUUID),
			sessUUID:     tUUID2,
			wantSessUUID: tUUID2,
			excluded:     true,
		},
		{
			desc:         "config.collections should be excluded, sessUUID not specified, sessUUID updated",
			entry:        createConfigCollectionsEntry("config.system.sessions", tUUID),
			sessUUID:     "",
			wantSessUUID: tUUID,
			excluded:     true,
		},
		{
			desc:         "config.chunks should be included",
			entry:        createConfigChunksEntry(tUUID),
			sessUUID:     tUUID2,
			wantSessUUID: tUUID2,
			excluded:     false,
		},
		{
			desc:         "config.chunks should be excluded",
			entry:        createConfigChunksEntry(tUUID),
			sessUUID:     tUUID,
			wantSessUUID: tUUID,
			excluded:     true,
		},
	}

	for _, tC := range testCases {
		t.Run(tC.desc, func(t *testing.T) {
			sessUUID := tC.sessUUID
			res := isRoutingDocExcluded(tC.entry, &sessUUID)

			if res != tC.excluded {
				t.Errorf("%s: isRoutingDocExcluded for entry: %+v  is: %t, but it should be opposite",
					tC.desc, tC.entry, res)
			}

			if tC.wantSessUUID != sessUUID {
				t.Errorf("%s: wrong sessUUID, want=%s, got=%s",
					tC.desc, tC.wantSessUUID, sessUUID)
			}
		})
	}
}

func TestIsMissingBucketUpdate(t *testing.T) {
	ctx := t.Context()
	database := mClient.Database("missing_bucket_error")
	t.Cleanup(func() { require.NoError(t, database.Drop(context.Background())) })
	require.NoError(t, database.CreateCollection(ctx, "ts1", options.CreateCollection().
		SetTimeSeriesOptions(options.TimeSeries().SetTimeField("timestamp"))))
	_, err := database.Collection("ts1").InsertOne(ctx, bson.D{{"timestamp", time.Now()}})
	require.NoError(t, err)
	var existing struct {
		ID bson.ObjectID `bson:"_id"`
	}
	require.NoError(t, database.Collection("system.buckets.ts1").FindOne(ctx, bson.D{}).Decode(&existing))
	for _, tc := range []struct {
		name     string
		changeOp func(*db.Oplog)
		missing  bool
	}{
		{name: "missing bucket", missing: true},
		{name: "existing bucket", changeOp: func(op *db.Oplog) { op.Query = bson.D{{"_id", existing.ID}} }},
		{name: "missing collection", changeOp: func(op *db.Oplog) {
			op.Namespace = database.Name() + ".system.buckets.absent"
		}},
		{name: "ordinary collection", changeOp: func(op *db.Oplog) { op.Namespace = database.Name() + ".c1" }},
		{name: "insert", changeOp: func(op *db.Oplog) { op.Operation = "i" }},
		{name: "replacement update", changeOp: func(op *db.Oplog) { op.Object = bson.D{{"control", bson.D{}}} }},
		{name: "invalid diff", changeOp: func(op *db.Oplog) { op.Object = bson.D{{"$v", 2}, {"diff", "invalid"}} }},
		{name: "missing id", changeOp: func(op *db.Oplog) { op.Query = nil }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			op := db.Oplog{
				Operation: "u", Namespace: database.Name() + ".system.buckets.ts1",
				Query: bson.D{{"_id", bson.NewObjectID()}},
				Object: bson.D{{"$v", 2}, {"diff", bson.D{
					{"scontrol", bson.D{{"u", bson.D{{"closed", true}}}}},
				}}},
			}
			if tc.changeOp != nil {
				tc.changeOp(&op)
			}
			missing, err := newOplogRestoreTest(newMDB(mClient)).isMissingBucketUpdate(op)
			require.NoError(t, err)
			require.Equal(t, tc.missing, missing)
		})
	}
}

func TestIsMissingBucketUpdateLookupFailure(t *testing.T) {
	client, err := mongo.Connect(options.Client().ApplyURI("mongodb://localhost:27017"))
	require.NoError(t, err)
	require.NoError(t, client.Disconnect(t.Context()))
	op := db.Oplog{
		Operation: "u", Namespace: "test.system.buckets.ts1", Query: bson.D{{"_id", bson.NewObjectID()}},
		Object: bson.D{{"$v", 2}, {"diff", bson.D{{"scontrol", bson.D{{"u", bson.D{{"closed", true}}}}}}}},
	}
	missing, err := newOplogRestoreTest(newMDB(client)).isMissingBucketUpdate(op)
	require.ErrorIs(t, err, mongo.ErrClientDisconnected)
	require.False(t, missing)
}

func TestApplyMissingBucketUpdate(t *testing.T) {
	ctx := t.Context()
	database := mClient.Database("replay_missing_bucket")
	t.Cleanup(func() { require.NoError(t, database.Drop(context.Background())) })
	require.NoError(t, database.CreateCollection(ctx, "ts1", options.CreateCollection().
		SetTimeSeriesOptions(options.TimeSeries().SetTimeField("timestamp"))))
	wantMeasurement := bson.M{"_id": bson.NewObjectID(), "timestamp": bson.NewDateTimeFromTime(time.Now()), "x": int32(1)}
	_, err := database.Collection("ts1").InsertOne(ctx, wantMeasurement)
	require.NoError(t, err)
	buckets := database.Collection("system.buckets.ts1")
	var existing struct {
		ID bson.ObjectID `bson:"_id"`
	}
	require.NoError(t, buckets.FindOne(ctx, bson.D{}).Decode(&existing))
	missingID := bson.NewObjectID()
	update := db.Oplog{
		Timestamp: bson.Timestamp{T: 100, I: 1}, Version: 2,
		Operation: "u", Namespace: database.Name() + ".system.buckets.ts1",
		Query: bson.D{{"_id", missingID}},
		Object: bson.D{{"$v", 2}, {"diff", bson.D{
			{"scontrol", bson.D{{"u", bson.D{{"closed", true}}}}},
		}}},
	}
	restore := newOplogRestoreTest(newMDB(mClient))
	// MongoDB access returns the original failure; replay alone decides to skip it.
	require.Error(t, restore.mdb.applyOps([]any{update}))
	existingUpdate := update
	existingUpdate.Timestamp.I = 2
	existingUpdate.Query = bson.D{{"_id", existing.ID}}
	for _, applyErr := range []error{
		&mongo.CommandError{Code: 8, Message: "applyOps had one or more errors applying ops"},
		errors.New("unrelated application failure"),
	} {
		failing := newOplogRestoreTest(&failingApplyMDB{mDBCl: newMDB(mClient), applyErr: applyErr})
		require.NoError(t, failing.handleNonTxnOp(update))
		require.ErrorIs(t, failing.handleNonTxnOp(existingUpdate), applyErr)
	}
	deleteOp := db.Oplog{
		Timestamp: bson.Timestamp{T: 100, I: 3}, Version: 2,
		Operation: "d", Namespace: update.Namespace, Object: bson.D{{"_id", missingID}},
	}
	var stream []byte
	for _, op := range []db.Oplog{update, existingUpdate, deleteOp} {
		raw, err := bson.Marshal(op)
		require.NoError(t, err)
		stream = append(stream, raw...)
	}
	last, err := restore.Apply(io.NopCloser(bytes.NewReader(stream)))
	require.NoError(t, err)
	require.Equal(t, deleteOp.Timestamp, last)
	require.ErrorIs(t, buckets.FindOne(ctx, bson.D{{"_id", missingID}}).Err(), mongo.ErrNoDocuments)
	var restored struct {
		Control struct {
			Closed bool `bson:"closed"`
		} `bson:"control"`
	}
	require.NoError(t, buckets.FindOne(ctx, bson.D{{"_id", existing.ID}}).Decode(&restored))
	require.True(t, restored.Control.Closed, "existing bucket update must be replayed")
	var measurement bson.M
	require.NoError(t, database.Collection("ts1").FindOne(ctx, bson.D{}).Decode(&measurement))
	require.Equal(t, wantMeasurement, measurement)
	count, err := database.Collection("ts1").CountDocuments(ctx, bson.D{})
	require.NoError(t, err)
	require.Equal(t, int64(1), count)
	// A missing collection must not be mistaken for a missing bucket document.
	update.Namespace = database.Name() + ".system.buckets.absent"
	var cmdErr mongo.CommandError
	require.ErrorAs(t, restore.handleNonTxnOp(update), &cmdErr)
	require.Equal(t, int32(26), cmdErr.Code) // NamespaceNotFound
}

func TestApply(t *testing.T) {
	t.Run("collection restore", func(t *testing.T) {
		testCases := []struct {
			desc      string
			oplogFile string
			resOps    []string
			resNS     []string
			resCmd    []string
			resColl   []string
		}{
			{
				desc:      "collection: create-drop-create",
				oplogFile: "ops_cmd_create_drop",
				resOps:    []string{"c", "c", "c"},
				resNS:     []string{"mydb.$cmd", "mydb.$cmd", "mydb.$cmd"},
				resCmd:    []string{"create", "drop", "create"},
				resColl:   []string{"c1", "c1", "c2"},
			},
			// todo: add more cases
		}
		for _, tC := range testCases {
			t.Run(tC.desc, func(t *testing.T) {
				db := newMDBTestClient()
				oRestore := newOplogRestoreTest(db)

				fr := useTestFile(t, tC.oplogFile)

				_, err := oRestore.Apply(fr)
				if err != nil {
					t.Fatalf("error while applying oplog: %v", err)
				}

				if len(tC.resOps) != len(db.applyOpsInv) {
					t.Errorf("wrong number of applyOps invocation, want=%d, got=%d", len(tC.resOps), len(db.applyOpsInv))
				}
				for i, wantOp := range tC.resOps {
					gotOp := db.applyOpsInv[i]["op"]
					if wantOp != gotOp {
						t.Errorf("wrong #%d. operation: want=%s, got=%s", i, wantOp, gotOp)
					}
				}
				for i, wantNS := range tC.resNS {
					gotNS := db.applyOpsInv[i]["ns"]
					if wantNS != gotNS {
						t.Errorf("wrong #%d. namespace: want=%s, got=%s", i, wantNS, gotNS)
					}
				}
				for i, wantCmd := range tC.resCmd {
					gotCmd := db.applyOpsInv[i]["cmd"]
					if wantCmd != gotCmd {
						t.Errorf("wrong #%d. command: want=%s, got=%s", i, wantCmd, gotCmd)
					}
				}
				for i, wantColl := range tC.resColl {
					gotColl := db.applyOpsInv[i]["coll"]
					if wantColl != gotColl {
						t.Errorf("wrong #%d. collection: want=%s, got=%s", i, wantColl, gotColl)
					}
				}
			})
		}
	})

	t.Run("selective restore", func(t *testing.T) {
		testCases := []struct {
			desc          string
			oplogFile     string
			csvr          bool     // is running on config server
			usersAndRoles bool     // restore users and roles
			nsFilter      []string // namespaces to restore
			resOps        []string // expected operations
			resNS         []string // expected namespaces
		}{
			{
				desc:          "user/role ops should be replayed for selective restore",
				oplogFile:     "ops_admin_users_roles",
				csvr:          false,
				usersAndRoles: true,
				nsFilter:      []string{"mydb.*"},
				resOps:        []string{"i", "i", "u", "i", "i", "u", "d", "d"},
				resNS: []string{
					"admin.system.users",
					"mydb.collection1",
					"admin.system.users",
					"admin.system.roles",
					"mydb.collection1",
					"admin.system.roles",
					"admin.system.roles",
					"admin.system.users",
				},
			},
			{
				desc:          "user/role ops should not be replayed for selective restore",
				oplogFile:     "ops_admin_users_roles",
				csvr:          false,
				usersAndRoles: false,
				nsFilter:      []string{"mydb.*"},
				resOps:        []string{"i", "i"},
				resNS: []string{
					"mydb.collection1",
					"mydb.collection1",
				},
			},
			{
				desc:          "user/role ops should be replayed for selective restore on CfgSvr",
				oplogFile:     "ops_admin_users_roles",
				csvr:          true,
				usersAndRoles: true,
				nsFilter:      []string{"mydb.*"},
				resOps:        []string{"i", "i", "u", "i", "i", "u", "d", "d"},
				resNS: []string{
					"admin.system.users",
					"mydb.collection1",
					"admin.system.users",
					"admin.system.roles",
					"mydb.collection1",
					"admin.system.roles",
					"admin.system.roles",
					"admin.system.users",
				},
			},
			{
				desc:          "user/role ops should not be replayed for selective restore on CfgSvr",
				oplogFile:     "ops_admin_users_roles",
				csvr:          true,
				usersAndRoles: false,
				nsFilter:      []string{"mydb.*"},
				resOps:        []string{"i", "i"},
				resNS: []string{
					"mydb.collection1",
					"mydb.collection1",
				},
			},
			{
				desc:          "config.databases ops should be processed on config server",
				oplogFile:     "ops_admin_databases",
				csvr:          true,
				usersAndRoles: false,
				nsFilter:      []string{"mydb.*"},
				resOps:        []string{"i", "i", "u", "d"},
				resNS: []string{
					"config.databases",
					"mydb.collection1",
					"config.databases",
					"config.databases",
				},
			},
			{
				desc:          "config.databases ops should be ignored on regular shards",
				oplogFile:     "ops_admin_databases",
				csvr:          false,
				usersAndRoles: false,
				nsFilter:      []string{"mydb.*"},
				resOps:        []string{"i"},
				resNS: []string{
					"mydb.collection1",
				},
			},
		}

		for _, tC := range testCases {
			t.Run(tC.desc, func(t *testing.T) {
				db := newMDBTestClient()
				oRestore := newOplogRestoreTest(db)
				oRestore.SetSelectiveUsersAndRolesRestore(tC.usersAndRoles)

				if tC.csvr {
					oRestore.nodeInfo = &topo.NodeInfo{
						SetName:   "rs1",
						ConfigSvr: 2,
					}
				}

				// Set up selective restore filter if needed
				if len(tC.nsFilter) > 0 {
					oRestore.SetIncludeNS(tC.nsFilter)
				}

				fr := useTestFile(t, tC.oplogFile)

				_, err := oRestore.Apply(fr)
				if err != nil {
					t.Fatalf("error while applying oplog: %v", err)
				}

				if len(tC.resOps) != len(db.applyOpsInv) {
					t.Errorf("wrong number of applyOps invocation, want=%d, got=%d", len(tC.resOps), len(db.applyOpsInv))
				}
				for i, wantOp := range tC.resOps {
					gotOp := db.applyOpsInv[i]["op"]
					if wantOp != gotOp {
						t.Errorf("wrong #%d. operation: want=%s, got=%s", i, wantOp, gotOp)
					}
				}
				for i, wantNS := range tC.resNS {
					gotNS := db.applyOpsInv[i]["ns"]
					if wantNS != gotNS {
						t.Errorf("wrong #%d. namespace: want=%s, got=%s", i, wantNS, gotNS)
					}
				}
			})
		}
	})

	t.Run("index restore", func(t *testing.T) {
		testCases := []struct {
			desc      string
			oplogFile string
			db        string
			coll      string
			idxs      bson.M
		}{
			{
				desc:      "index: dropIndexes-createIndexes",
				oplogFile: "ops_cmd_createIndexes_dropIndexes",
				db:        "mydb",
				coll:      "c1",
				idxs:      bson.M{"fieldX": -1, "fieldZ": -1},
			},
			// todo: add more cases
		}
		for _, tC := range testCases {
			t.Run(tC.desc, func(t *testing.T) {
				db := newMDBTestClient()
				oRestore := newOplogRestoreTest(db)

				fr := useTestFile(t, tC.oplogFile)

				_, err := oRestore.Apply(fr)
				if err != nil {
					t.Fatalf("error while applying oplog: %v", err)
				}

				idxDocs := oRestore.indexCatalog.GetIndexes(tC.db, tC.coll)
				if len(idxDocs) != len(tC.idxs) {
					t.Errorf("wrong number of indexes: want=%d, got=%d", len(tC.idxs), len(idxDocs))
				}
				for _, idxDoc := range idxDocs {
					if _, ok := tC.idxs[idxDoc.Key[0].Key]; !ok {
						t.Errorf("wrong key: %v", idxDoc.Key[0])
					}
				}
			})
		}
	})

	t.Run("cloning namespace", func(t *testing.T) {
		testCases := []struct {
			desc      string
			oplogFile string
			nsFrom    string
			nsTo      string
			resOps    []string
			resNS     []string
		}{
			{
				desc:      "clone: insert, update, delete ops",
				oplogFile: "ops_i_u_d",
				nsFrom:    "mydb.c1",
				nsTo:      "mydb.c1_clone",
				resOps:    []string{"i", "u", "d"},
				resNS:     []string{"mydb.c1_clone", "mydb.c1_clone", "mydb.c1_clone"},
			},
			{
				desc:      "ignore namespaces not relevant for cloning",
				oplogFile: "ops_i_u_d",
				nsFrom:    "mydb.xyz",
				nsTo:      "mydb.xyz_clone",
				resOps:    []string{},
				resNS:     []string{},
			},
			{
				desc:      "ignore noop op",
				oplogFile: "ops_n",
				nsFrom:    "mydb.xyz",
				nsTo:      "mydb.xyz_clone",
				resOps:    []string{},
				resNS:     []string{},
			},
			// add index creation
		}
		for _, tC := range testCases {
			t.Run(tC.desc, func(t *testing.T) {
				db := newMDBTestClient()
				oRestore := newOplogRestoreTest(db)
				_ = oRestore.SetCloneNS(context.Background(), snapshot.CloneNS{FromNS: tC.nsFrom, ToNS: tC.nsTo})

				fr := useTestFile(t, tC.oplogFile)

				_, err := oRestore.Apply(fr)
				if err != nil {
					t.Fatalf("error while applying oplog: %v", err)
				}

				if len(tC.resOps) != len(db.applyOpsInv) {
					t.Errorf("wrong number of applyOps invocation, want=%d, got=%d", len(tC.resOps), len(db.applyOpsInv))
				}
				for i, wantOp := range tC.resOps {
					gotOp := db.applyOpsInv[i]["op"]
					if wantOp != gotOp {
						t.Errorf("wrong #%d. operation: want=%s, got=%s", i, wantOp, gotOp)
					}
				}
				for i, wantNS := range tC.resNS {
					gotNS := db.applyOpsInv[i]["ns"]
					if wantNS != gotNS {
						t.Errorf("wrong #%d. namespace: want=%s, got=%s", i, wantNS, gotNS)
					}
				}
			})
		}
	})
}

func useTestFile(t *testing.T, testFileName string) io.ReadCloser {
	t.Helper()

	f := fmt.Sprintf("%s.json", testFileName)
	jsonData, err := os.ReadFile(filepath.Join("./testdata", f))
	if err != nil {
		t.Fatalf("failed to read test json file: filename=%s, err=%v", f, err)
	}

	var jsonDocs []db.Oplog
	err = bson.UnmarshalExtJSON(jsonData, false, &jsonDocs)
	if err != nil {
		t.Fatalf("failed to parse test json array: filename=%s, err=%v", f, err)
	}

	b := &bytes.Buffer{}
	for _, jsonDoc := range jsonDocs {
		bsonDoc, err := bson.Marshal(jsonDoc)
		if err != nil {
			t.Fatalf("failed to marshal json to bson: %v", err)
		}
		_, err = b.Write(bsonDoc)
		if err != nil {
			t.Fatalf("Failed to write BSON: %v", err)
		}
	}

	return io.NopCloser(b)
}

func createInsertOp(t *testing.T, ns string) *db.Oplog {
	t.Helper()
	iOpJSON := `
		{
		  "lsid": {
			"id": {
			  "$binary": {
				"base64": "YYbkO7kpRt6xFqJqIh+h9g==",
				"subType": "04"
			  }
			},
			"uid": {
			  "$binary": {
				"base64": "8L/kOoqHkvDRIRJTrmrrO3wwOr+ToO8WLvmn15Ql7G0=",
				"subType": "00"
			  }
			}
		  },
		  "txnNumber": {
			"$numberLong": "9"
		  },
		  "op": "i",
		  "ns": "db.coll",
		  "ui": {
			"$binary": {
			  "base64": "v+mHa8niRBKG7Z+uqJGARQ==",
			  "subType": "04"
			}
		  },
		  "o": {
			"_id": {
			  "$oid": "6747008178d82a2b1134a2b8"
			},
			"d": {
			  "$numberInt": "6"
			},
			"desc": "doc-6"
		  },
		  "o2": {
			"_id": {
			  "$oid": "6747008178d82a2b1134a2b8"
			}
		  },
		  "stmtId": {
			"$numberInt": "0"
		  },
		  "ts": {
			"$timestamp": {
			  "t": 1732706433,
			  "i": 1
			}
		  },
		  "t": {
			"$numberLong": "2"
		  },
		  "v": {
			"$numberLong": "2"
		  },
		  "wall": {
			"$date": {
			  "$numberLong": "1732706433987"
			}
		  },
		  "prevOpTime": {
			"ts": {
			  "$timestamp": {
				"t": 0,
				"i": 0
			  }
			},
			"t": {
			  "$numberLong": "-1"
			}
		  }
		}`

	return replaceNsWithinOpEntry(t, iOpJSON, ns)
}

func createInsertSimpleOp(t *testing.T, ns string) *db.Oplog {
	t.Helper()
	iOpJSON := `
		{
		  "op": "i",
		  "ns": "db.coll",
		  "o": {
			"_id": {
			  "$oid": "6747008178d82a2b1134a2b8"
			},
			"d": {
			  "$numberInt": "6"
			},
			"desc": "doc-6"
		  },
		  "o2": {
			"_id": {
			  "$oid": "6747008178d82a2b1134a2b8"
			}
		  },
		  "stmtId": {
			"$numberInt": "0"
		  },
		  "ts": {
			"$timestamp": {
			  "t": 1732706433,
			  "i": 1
			}
		  },
		  "t": {
			"$numberLong": "2"
		  },
		  "v": {
			"$numberLong": "2"
		  },
		  "wall": {
			"$date": {
			  "$numberLong": "1732706433987"
			}
		  },
		  "prevOpTime": {
			"ts": {
			  "$timestamp": {
				"t": 0,
				"i": 0
			  }
			},
			"t": {
			  "$numberLong": "-1"
			}
		  }
		}`

	return replaceNsWithinOpEntry(t, iOpJSON, ns)
}

func createUpdateOp(t *testing.T, ns string) *db.Oplog {
	t.Helper()

	uOpJSON := `
		{
		  "lsid": {
			"id": {
			  "$binary": {
				"base64": "HxXre7SSRxe8eq+OjOQOhw==",
				"subType": "04"
			  }
			},
			"uid": {
			  "$binary": {
				"base64": "Bh/Anp+//gSHltMgOtOX+7sunrF/VwW+VDdA3fRANl0=",
				"subType": "00"
			  }
			}
		  },
		  "txnNumber": {
			"$numberLong": "5"
		  },
		  "op": "u",
		  "ns": "db.coll",
		  "ui": {
			"$binary": {
			  "base64": "f774YvKERIKXSJVH+xCtPw==",
			  "subType": "04"
			}
		  },
		  "o": {
			"$v": 2,
			"diff": {
			  "i": {
				"city": "split"
			  }
			}
		  },
		  "o2": {
			"_id": {
			  "$oid": "6728e3fcedfb509c06f01307"
			}
		  },
		  "stmtId": 0,
		  "ts": {
			"$timestamp": {
			  "t": 1730733212,
			  "i": 1
			}
		  },
		  "t": {
			"$numberLong": "7"
		  },
		  "v": {
			"$numberLong": "2"
		  },
		  "wall": {
			"$date": "2024-11-04T15:13:32.123Z"
		  },
		  "prevOpTime": {
			"ts": {
			  "$timestamp": {
				"t": 0,
				"i": 0
			  }
			},
			"t": {
			  "$numberLong": "-1"
			}
		  }
		}`
	return replaceNsWithinOpEntry(t, uOpJSON, ns)
}

func createDeleteOp(t *testing.T, ns string) *db.Oplog {
	t.Helper()

	dOpJSON := `
		{
		  "lsid": {
			"id": {
			  "$binary": {
				"base64": "HxXre7SSRxe8eq+OjOQOhw==",
				"subType": "04"
			  }
			},
			"uid": {
			  "$binary": {
				"base64": "Bh/Anp+//gSHltMgOtOX+7sunrF/VwW+VDdA3fRANl0=",
				"subType": "00"
			  }
			}
		  },
		  "txnNumber": {
			"$numberLong": "6"
		  },
		  "op": "d",
		  "ns": "db.coll",
		  "ui": {
			"$binary": {
			  "base64": "f774YvKERIKXSJVH+xCtPw==",
			  "subType": "04"
			}
		  },
		  "o": {
			"_id": {
			  "$oid": "6728e3fcedfb509c06f01307"
			}
		  },
		  "stmtId": 0,
		  "ts": {
			"$timestamp": {
			  "t": 1730733256,
			  "i": 1
			}
		  },
		  "t": {
			"$numberLong": "7"
		  },
		  "v": {
			"$numberLong": "2"
		  },
		  "wall": {
			"$date": "2024-11-04T15:14:16.626Z"
		  },
		  "prevOpTime": {
			"ts": {
			  "$timestamp": {
				"t": 0,
				"i": 0
			  }
			},
			"t": {
			  "$numberLong": "-1"
			}
		  }
		}`

	return replaceNsWithinOpEntry(t, dOpJSON, ns)
}

func replaceNsWithinOpEntry(t *testing.T, jsonEntry, ns string) *db.Oplog {
	t.Helper()

	oe := db.Oplog{}
	err := bson.UnmarshalExtJSON([]byte(jsonEntry), false, &oe)
	if err != nil {
		t.Errorf("err while unmarshal from json: %v", err)
	}

	if ns != "" {
		oe.Namespace = ns
	}
	return &oe
}

func configSettingsBalancerEntry() *db.Oplog {
	return &db.Oplog{
		Operation: "i",
		Namespace: "config.settings",
		Object:    bson.D{{"_id", "balancer"}, {"mode", "off"}, {"stopped", true}},
		Query:     bson.D{{"_id", "balancer"}},
	}
}

func configSettingsAutomergeEntry() *db.Oplog {
	return &db.Oplog{
		Operation: "u",
		Namespace: "config.settings",
		Query:     bson.D{{"_id", "automerge"}},
	}
}

func configSettingsAnyOtherEntry() *db.Oplog {
	return &db.Oplog{
		Operation: "i",
		Namespace: "config.settings",
		Object:    bson.D{{"_id", "chunksize"}, {"value", 128}},
		Query:     bson.D{{"_id", "chunksize"}},
	}
}

func createConfigCollectionsEntry(shardedColl, collUUID string) *db.Oplog {
	uuid, _ := hex.DecodeString(collUUID)
	return &db.Oplog{
		Operation: "i",
		Namespace: "config.collections",
		Object: bson.D{
			{"_id", shardedColl},
			{"uuid", bson.Binary{Subtype: bson.TypeBinaryUUID, Data: uuid}},
		},
	}
}

func createConfigChunksEntry(uuid string) *db.Oplog {
	uuidDecoded, _ := hex.DecodeString(uuid)
	id, _ := hex.DecodeString("some id")
	return &db.Oplog{
		Operation: "i",
		Namespace: "config.chunks",
		Object: bson.D{
			{"_id", id},
			{"uuid", bson.Binary{Subtype: bson.TypeBinaryUUID, Data: uuidDecoded}},
			{"shard", "rsX"},
		},
	}
}

func TestHandleNonTxnOp(t *testing.T) {
	t.Run("collMod cmd", func(t *testing.T) {
		const (
			tDB      = "mydb"
			tColl    = "c1"
			tIdxName = "ttl_1"
		)

		t.Run("physical: index missing in catalog is applied on the node", func(t *testing.T) {
			mdb := newMDBTestClient()
			oRestore := newOplogRestoreTest(mdb)
			oRestore.backupType = defs.PhysicalBackup

			err := oRestore.handleNonTxnOp(collModTTLOplog(tDB, tColl, tIdxName, 200))
			if err != nil {
				t.Fatalf("collMod should be applied on the node, got err=%v", err)
			}

			if len(mdb.appliedOps) != 1 {
				t.Fatalf("wrong number of applied ops: want=1, got=%d", len(mdb.appliedOps))
			}
			// the applied command has to keep its index modifier
			idxMod, err := bsonutil.FindValueByKey("index", &mdb.appliedOps[0].Object)
			if err != nil {
				t.Fatalf("applied collMod has no index modifier: %v", mdb.appliedOps[0].Object)
			}
			idxModDoc, ok := idxMod.(bson.D)
			if !ok {
				t.Fatalf("index modifier is not a document: %v", idxMod)
			}
			name, err := bsonutil.FindStringValueByKey("name", &idxModDoc)
			if err != nil || name != tIdxName {
				t.Errorf("wrong index within applied collMod: want=%s, got=%v (err=%v)", tIdxName, name, err)
			}
		})

		t.Run("logical: index missing in catalog returns error", func(t *testing.T) {
			mdb := newMDBTestClient()
			oRestore := newOplogRestoreTest(mdb)
			oRestore.backupType = defs.LogicalBackup

			err := oRestore.handleNonTxnOp(collModTTLOplog(tDB, tColl, tIdxName, 200))
			if err == nil {
				t.Fatal("expected error for the index missing in the catalog")
			}

			if len(mdb.appliedOps) != 0 {
				t.Errorf("collMod should not be applied on the node, got=%d ops", len(mdb.appliedOps))
			}
		})

		t.Run("physical: index in catalog is not applied on the node", func(t *testing.T) {
			mdb := newMDBTestClient()
			oRestore := newOplogRestoreTest(mdb)
			oRestore.backupType = defs.PhysicalBackup
			oRestore.indexCatalog.AddIndex(tDB, tColl, &idx.IndexDocument{
				Key:     bson.D{{"createdAt", 1}},
				Options: bson.M{"name": tIdxName, "expireAfterSeconds": 100},
			})

			err := oRestore.handleNonTxnOp(collModTTLOplog(tDB, tColl, tIdxName, 200))
			if err != nil {
				t.Fatalf("got err=%v", err)
			}

			if len(mdb.appliedOps) != 0 {
				t.Errorf("collMod should be done on the catalog only, got=%d applied ops", len(mdb.appliedOps))
			}
			modified := oRestore.indexCatalog.GetIndex(tDB, tColl, tIdxName)
			if modified == nil {
				t.Fatal("index is gone from the catalog")
			}
			if modified.Options["expireAfterSeconds"] != 200 {
				t.Errorf("catalog index is not modified: want=200, got=%v", modified.Options["expireAfterSeconds"])
			}
		})

		t.Run("physical: unrelated catalog error is reported", func(t *testing.T) {
			mdb := newMDBTestClient()
			oRestore := newOplogRestoreTest(mdb)
			oRestore.backupType = defs.PhysicalBackup

			op := collModTTLOplog(tDB, tColl, tIdxName, 200)
			op.Object = bson.D{
				{"collMod", tColl},
				{"index", bson.D{{"expireAfterSeconds", 200}}},
			}

			if err := oRestore.handleNonTxnOp(op); err == nil {
				t.Fatal("expected error for the index modifier without name and keyPattern")
			}
			if len(mdb.appliedOps) != 0 {
				t.Errorf("collMod should not be applied on the node, got=%d ops", len(mdb.appliedOps))
			}
		})
	})
}

// collModTTLOplog creates collMod oplog entry which changes TTL of the index.
func collModTTLOplog(dbName, collName, idxName string, expireAfterSeconds int) db.Oplog {
	return db.Oplog{
		Timestamp: bson.Timestamp{T: 100, I: 1},
		Version:   2,
		Operation: "c",
		Namespace: dbName + ".$cmd",
		Object: bson.D{
			{"collMod", collName},
			{"index", bson.D{
				{"name", idxName},
				{"expireAfterSeconds", expireAfterSeconds},
			}},
		},
	}
}

func TestHandleRenameCollection(t *testing.T) {
	mdb := newMDBTestClient()
	r := newOplogRestoreTest(mdb)
	r.indexCatalog.AddOplogIndex("db", "metrics", &idx.IndexDocument{
		Key: bson.D{{"value", 1}}, Options: bson.M{"name": "source_idx"},
	})
	r.indexCatalog.AddIndex("other", "stats", &idx.IndexDocument{
		Key: bson.D{{"old", 1}}, Options: bson.M{"name": "obsolete"},
	})
	op := renameOplog("db.metrics", "other.stats")
	mdb.uuids = map[string]bson.Binary{"db.metrics": *op.UI}

	require.NoError(t, r.handleNonTxnOp(op))

	require.Equal(t, []db.Oplog{op}, mdb.appliedOps)
	require.Empty(t, r.indexCatalog.GetIndexes("db", "metrics"))
	require.NotNil(t, r.indexCatalog.GetIndex("other", "stats", "source_idx"))
	require.Nil(t, r.indexCatalog.GetIndex("other", "stats", "obsolete"))
}

func TestFailedRenamePreservesCatalog(t *testing.T) {
	mdb := newMDBTestClient()
	mdb.applyErr = errors.New("rename rejected")
	r := newOplogRestoreTest(mdb)
	for _, collection := range []string{"metrics", "stats"} {
		r.indexCatalog.AddIndex("db", collection, &idx.IndexDocument{
			Key: bson.D{{"value", 1}}, Options: bson.M{"name": collection + "_idx"},
		})
	}

	op := renameOplog("db.metrics", "db.stats")
	mdb.uuids = map[string]bson.Binary{"db.metrics": *op.UI, "db.stats": {Subtype: bson.TypeBinaryUUID, Data: []byte{2}}}

	err := r.handleNonTxnOp(op)

	require.ErrorIs(t, err, mdb.applyErr)
	require.NotNil(t, r.indexCatalog.GetIndex("db", "metrics", "metrics_idx"))
	require.NotNil(t, r.indexCatalog.GetIndex("db", "stats", "stats_idx"))
}

func TestExcludedRenamePreservesCatalog(t *testing.T) {
	mdb := newMDBTestClient()
	r := newOplogRestoreTest(mdb)
	var err error
	r.excludeNS, err = ns.NewMatcher([]string{"db.stats"})
	require.NoError(t, err)
	r.indexCatalog.AddIndex("db", "metrics", &idx.IndexDocument{
		Key: bson.D{{"value", 1}}, Options: bson.M{"name": "source_idx"},
	})
	op := renameOplog("db.metrics", "db.stats")

	require.NoError(t, r.handleNonTxnOp(op))
	require.Empty(t, mdb.appliedOps)
	require.NotNil(t, r.indexCatalog.GetIndex("db", "metrics", "source_idx"))
}

func TestTimeSeriesRenameThenDrop(t *testing.T) {
	const (
		database = "test125_fsmdb0"
		temp     = "system.buckets.tmp.agg_out.9c79fa0c-4512-42ae-97bf-50d958271143"
		output   = "system.buckets.interrupt_temp_out"
	)
	mdb := newMDBTestClient()
	r := newOplogRestoreTest(mdb)
	r.ver = &db.Version{8, 0, 17}
	r.indexCatalog = pbmidx.NewCatalog(&version.MongoVersion{Version: []int{8, 0, 17}})

	// Index-lifecycle commands from PBM-1762's 08:18:30–08:18:36 chunk.
	commands := []struct {
		increment uint32
		command   bson.D
	}{
		{10, bson.D{
			{"create", temp}, {"temp", true}, {"clusteredIndex", true},
			{"timeseries", bson.D{{"timeField", "time"}, {"metaField", "tag"}, {"granularity", "seconds"}}},
		}},
		{15, bson.D{
			{"createIndexes", temp}, {"v", int32(2)}, {"name", "tag_1_time_1"},
			{"key", bson.D{{"meta", int32(1)}, {"control.min.time", int32(1)}, {"control.max.time", int32(1)}}},
		}},
		{21, bson.D{
			{"renameCollection", database + "." + temp}, {"to", database + "." + output}, {"stayTemp", false},
		}},
	}
	for _, command := range commands {
		require.NoError(t, r.handleNonTxnOp(db.Oplog{
			Timestamp: bson.Timestamp{T: 1778141913, I: command.increment},
			Operation: "c", Namespace: database + ".$cmd", Object: command.command,
		}))
	}
	groups := r.indexCatalog.BuildGroups(database, "interrupt_temp_out")
	require.Len(t, groups, 1)
	require.Equal(t, output, groups[0].Collection)
	require.Len(t, groups[0].Indexes, 1)
	require.Equal(t, "tag_1_time_1", groups[0].Indexes[0].Options["name"])
	require.Empty(t, r.indexCatalog.BuildGroups(database, temp))

	require.NoError(t, r.handleNonTxnOp(db.Oplog{
		Timestamp: bson.Timestamp{T: 1778141913, I: 32},
		Operation: "c", Namespace: database + ".$cmd", Object: bson.D{{"drop", output}},
	}))
	require.Empty(t, r.indexCatalog.BuildGroups(database, temp))
	require.Empty(t, r.indexCatalog.BuildGroups(database, output))
	require.Empty(t, r.indexCatalog.Namespaces())
}

func TestTimeSeriesBucketDropByName(t *testing.T) {
	// A restore gives time-series buckets new UUIDs, so the drop's UUID doesn't match.
	const database = "tsdb"
	mdb := newMDBTestClient()
	mdb.uuids = map[string]bson.Binary{
		database + ".system.buckets.ts": {Subtype: bson.TypeBinaryUUID, Data: []byte{9}},
	}
	r := newOplogRestoreTest(mdb)
	r.ver = &db.Version{8, 0, 17}
	r.indexCatalog = pbmidx.NewCatalog(&version.MongoVersion{Version: []int{8, 0, 17}})
	r.indexCatalog.AddIndex(database, "system.buckets.ts", &idx.IndexDocument{
		Key: bson.D{{"meta", int32(1)}}, Options: bson.M{"name": "meta_1"},
	})
	require.NotEmpty(t, r.indexCatalog.BuildGroups(database, "ts"))

	sourceUUID := bson.Binary{Subtype: bson.TypeBinaryUUID, Data: []byte{1}}
	require.NoError(t, r.handleNonTxnOp(db.Oplog{
		Operation: "c", Namespace: database + ".$cmd", UI: &sourceUUID,
		Object: bson.D{{"drop", "system.buckets.ts"}},
	}))
	require.Empty(t, r.indexCatalog.BuildGroups(database, "ts"))
}

func renameOplog(from, to string) db.Oplog {
	sourceUUID := bson.Binary{Subtype: bson.TypeBinaryUUID, Data: make([]byte, 16)}
	targetUUID := bson.Binary{Subtype: bson.TypeBinaryUUID, Data: make([]byte, 16)}
	sourceUUID.Data[0] = 1
	targetUUID.Data[0] = 2
	return db.Oplog{
		Operation: "c",
		Namespace: "admin.$cmd",
		UI:        &sourceUUID,
		Object: bson.D{
			{"renameCollection", from}, {"to", to}, {"dropTarget", targetUUID},
		},
		Query: bson.D{{"numRecords", int64(1)}},
	}
}
