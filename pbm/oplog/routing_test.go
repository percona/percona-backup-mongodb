package oplog

import (
	"bytes"
	"context"
	"io"
	"testing"

	"github.com/mongodb/mongo-tools/common/bsonutil"
	"github.com/mongodb/mongo-tools/common/db"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"

	"github.com/percona/percona-backup-mongodb/pbm/defs"
	"github.com/percona/percona-backup-mongodb/pbm/errors"
)

type routingTestMDB struct {
	*mdbTestClient
	chunks    map[bson.ObjectID]bson.Binary
	lookups   []bson.ObjectID
	lookupErr error
}

func (d *routingTestMDB) getChunkUUID(_ context.Context, id bson.ObjectID) (bson.Binary, error) {
	d.lookups = append(d.lookups, id)
	return d.chunks[id], d.lookupErr
}

func (d *routingTestMDB) applyOps(entries []interface{}) error {
	if err := d.mdbTestClient.applyOps(entries); err != nil {
		return err
	}
	op := entries[0].(db.Oplog)
	if op.Namespace == defs.ConfigChunksNS && (op.Operation == "i" || op.Operation == "d") {
		id, _ := bsonutil.FindValueByKey("_id", &op.Object)
		chunkID := id.(bson.ObjectID)
		switch op.Operation {
		case "i":
			uuid, _ := bsonutil.FindValueByKey("uuid", &op.Object)
			d.chunks[chunkID] = uuid.(bson.Binary)
		case "d":
			delete(d.chunks, chunkID)
		}
	}
	return nil
}

func TestConfigCollectionsOpSelectedRequiresNamespaceID(t *testing.T) {
	op := Record{Operation: "u", Namespace: defs.ConfigCollectionsNS}
	_, err := isConfigCollectionsOpSelected(&op, nil)
	require.ErrorContains(t, err, "invalid or missing namespace _id")

	op.Query = bson.D{{"_id", "invalid"}}
	_, err = isConfigCollectionsOpSelected(&op, nil)
	require.ErrorContains(t, err, "invalid or missing namespace _id")

	op.Query = bson.D{{"_id", "test.unselected"}}
	selected, err := isConfigCollectionsOpSelected(&op, nil)
	require.NoError(t, err)
	require.False(t, selected)
}

func TestConfigChunksOpSelectedRequiresChunkID(t *testing.T) {
	mdb := &routingTestMDB{}

	missingID := Record{Operation: "d", Namespace: defs.ConfigChunksNS}
	_, err := isConfigChunksOpSelected(&missingID, nil, mdb)
	require.ErrorContains(t, err, "invalid or missing chunk _id")

	wrongIDType := Record{
		Operation: "u",
		Namespace: defs.ConfigChunksNS,
		Query:     bson.D{{"_id", "not-an-object-id"}},
	}
	_, err = isConfigChunksOpSelected(&wrongIDType, nil, mdb)
	require.ErrorContains(t, err, "invalid or missing chunk _id")
	require.Empty(t, mdb.lookups)
}

func TestSelectiveRoutingReplayWithEmptyCatalog(t *testing.T) {
	replay := newOplogRestoreTest(nil)
	replay.nodeInfo.SetName = "cfg"
	replay.nodeInfo.ConfigSvr = 2
	replay.SetIncludeNS([]string{"test.selected"})
	op := Record{
		Operation: "i",
		Namespace: defs.ConfigCollectionsNS,
		Object:    bson.D{{"_id", "test.selected"}},
	}

	selected, err := replay.isOpSelected(&op)
	require.NoError(t, err)
	require.False(t, selected)

	replay.SetRoutingUUIDs(RoutingUUIDSelection{})
	selected, err = replay.isOpSelected(&op)
	require.NoError(t, err)
	require.True(t, selected)
}

func TestSelectiveRoutingReplaySplitMerge(t *testing.T) {
	selected := bson.Binary{Subtype: bson.TypeBinaryUUID, Data: []byte("selected00000000")}
	unselected := bson.Binary{Subtype: bson.TypeBinaryUUID, Data: []byte("excluded00000000")}
	first := bson.NewObjectID()
	second := bson.NewObjectID()
	other := bson.NewObjectID()

	mdb := &routingTestMDB{
		mdbTestClient: newMDBTestClient(),
		chunks:        map[bson.ObjectID]bson.Binary{first: selected, other: unselected},
	}
	replay := newOplogRestoreTest(mdb)
	replay.nodeInfo.SetName = "cfg"
	replay.nodeInfo.ConfigSvr = 2
	replay.SetIncludeNS([]string{"test.selected"})
	replay.txnData = make(map[string]Txn)
	replay.txnCommit = newCQueue(saveLastDistTxns)

	routingUUIDs := make(RoutingUUIDSelection)
	routingUUIDs.Set(selected.Data, true)
	routingUUIDs.Set(unselected.Data, false)
	replay.SetRoutingUUIDs(routingUUIDs)

	session, err := bson.Marshal(bson.D{{"id", selected}})
	require.NoError(t, err)
	splitTxn, mergeTxn := int64(1), int64(2)
	apply := func(entries ...db.Oplog) error {
		t.Helper()
		var stream bytes.Buffer
		for _, entry := range entries {
			data, err := bson.Marshal(entry)
			require.NoError(t, err)
			_, err = stream.Write(data)
			require.NoError(t, err)
		}
		_, err := replay.Apply(io.NopCloser(&stream))
		return err
	}

	split := db.Oplog{
		Timestamp: bson.Timestamp{T: 1},
		Operation: "c",
		Namespace: "admin.$cmd",
		LSID:      session,
		TxnNumber: &splitTxn,
		Object: bson.D{{"applyOps", []db.Oplog{
			{
				Operation: "u",
				Namespace: defs.ConfigChunksNS,
				Object:    bson.D{{"_id", first}, {"uuid", selected}, {"shard", "rs1"}},
				Query:     bson.D{{"_id", first}},
			},
			{Operation: "i", Namespace: defs.ConfigChunksNS, Object: bson.D{{"_id", second}, {"uuid", selected}}},
			{Operation: "i", Namespace: defs.ConfigChunksNS, Object: bson.D{{"_id", other}, {"uuid", unselected}}},
		}}},
	}
	require.NoError(t, apply(split))
	require.Len(t, mdb.appliedOps, 2)
	require.Empty(t, mdb.lookups)
	require.Equal(t, selected, mdb.chunks[second])

	merge := db.Oplog{
		Timestamp: bson.Timestamp{T: 2},
		Operation: "c",
		Namespace: "admin.$cmd",
		LSID:      session,
		TxnNumber: &mergeTxn,
		Object: bson.D{
			{"applyOps", []db.Oplog{
				{
					Operation: "u",
					Namespace: defs.ConfigChunksNS,
					Object:    bson.D{{"$v", 2}, {"diff", bson.D{{"u", bson.D{{"shard", "rs2"}}}}}},
					Query:     bson.D{{"_id", first}},
				},
				{Operation: "d", Namespace: defs.ConfigChunksNS, Object: bson.D{{"_id", second}}},
				{Operation: "d", Namespace: defs.ConfigChunksNS, Object: bson.D{{"_id", other}}},
			}},
			{"prepare", true},
		},
	}
	require.NoError(t, apply(merge))
	require.Len(t, mdb.appliedOps, 2)
	require.Empty(t, mdb.lookups)

	commit := db.Oplog{
		Timestamp: bson.Timestamp{T: 3},
		Operation: "c",
		Namespace: "admin.$cmd",
		LSID:      session,
		TxnNumber: &mergeTxn,
		Object: bson.D{
			{"commitTransaction", 1},
			{"commitTimestamp", merge.Timestamp},
		},
	}
	require.NoError(t, apply(commit))
	require.Len(t, mdb.appliedOps, 4)
	require.Equal(t, "u", mdb.appliedOps[2].Operation)
	require.Equal(t, bson.D{{"_id", first}}, mdb.appliedOps[2].Query)
	require.Equal(t, "d", mdb.appliedOps[3].Operation)
	require.Equal(t, bson.D{{"_id", second}}, mdb.appliedOps[3].Object)
	require.Equal(t, []bson.ObjectID{first, second, other}, mdb.lookups)
	require.Equal(t, unselected, mdb.chunks[other])

	repeatedDelete := db.Oplog{
		Timestamp: bson.Timestamp{T: 4},
		Operation: "d",
		Namespace: defs.ConfigChunksNS,
		Object:    bson.D{{"_id", second}},
	}
	require.NoError(t, apply(repeatedDelete))
	require.Len(t, mdb.appliedOps, 4)
	require.Equal(t, []bson.ObjectID{first, second, other, second}, mdb.lookups)

	unselectedDelete := repeatedDelete
	unselectedDelete.Object = bson.D{{"_id", other}}
	isSelected, err := replay.isOpSelected(&unselectedDelete)
	require.NoError(t, err)
	require.False(t, isSelected)

	mdb.lookupErr = errors.New("lookup failed")
	require.ErrorIs(t, apply(repeatedDelete), mdb.lookupErr)

	failedTxn := int64(3)
	merge.TxnNumber = &failedTxn
	merge.Timestamp = bson.Timestamp{T: 5}
	require.NoError(t, apply(merge))

	commit.TxnNumber = &failedTxn
	commit.Timestamp = bson.Timestamp{T: 6}
	commit.Object = bson.D{{"commitTransaction", 1}, {"commitTimestamp", merge.Timestamp}}
	err = apply(commit)
	require.ErrorIs(t, err, mdb.lookupErr)
	require.ErrorContains(t, err, "applying transaction op")
	require.Len(t, mdb.appliedOps, 4)
}
