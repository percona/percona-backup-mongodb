package oplog

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"testing"

	"github.com/mongodb/mongo-tools/common/db"
	"github.com/mongodb/mongo-tools/common/idx"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"

	"github.com/percona/percona-backup-mongodb/pbm/errors"
)

// The backup's oplog has document ops for collections that the backup has
// under a later name, or not at all: they were renamed, dropped, or replaced
// by a rename, before the backup listed them.
func TestReplayOpsByUUID(t *testing.T) {
	ctx := t.Context()
	database := mClient.Database("replay_by_uuid")
	t.Cleanup(func() { require.NoError(t, database.Drop(context.Background())) })
	dbName := database.Name()

	// droppedUUID returns the UUID of a collection that no longer exists.
	droppedUUID := func(t *testing.T, name string) bson.Binary {
		t.Helper()
		uuid := createColl(t, database, name)
		require.NoError(t, database.Collection(name).Drop(ctx))
		return uuid
	}
	ts := uint32(100)
	op := func(o db.Oplog) db.Oplog {
		ts++
		o.Timestamp = bson.Timestamp{T: ts, I: 1}
		o.Version = 2
		return o
	}
	insert := func(coll string, uuid bson.Binary, id int) db.Oplog {
		return op(db.Oplog{Operation: "i", Namespace: dbName + "." + coll, UI: &uuid, Object: bson.D{{"_id", id}}})
	}
	update := func(coll string, uuid bson.Binary, id int) db.Oplog {
		return op(db.Oplog{
			Operation: "u", Namespace: dbName + "." + coll, UI: &uuid,
			Query: bson.D{{"_id", id}}, Object: bson.D{{"$v", 2}, {"diff", bson.D{{"u", bson.D{{"x", 1}}}}}},
		})
	}
	remove := func(coll string, uuid bson.Binary, id int) db.Oplog {
		return op(db.Oplog{Operation: "d", Namespace: dbName + "." + coll, UI: &uuid, Object: bson.D{{"_id", id}}})
	}
	drop := func(coll string, uuid bson.Binary) db.Oplog {
		return op(db.Oplog{Operation: "c", Namespace: dbName + ".$cmd", UI: &uuid, Object: bson.D{{"drop", coll}}})
	}
	rename := func(from string, fromUUID bson.Binary, to string) db.Oplog {
		return op(db.Oplog{Operation: "c", Namespace: dbName + ".$cmd", UI: &fromUUID, Object: bson.D{
			{"renameCollection", dbName + "." + from},
			{"to", dbName + "." + to},
			{"stayTemp", false},
		}})
	}
	renameOver := func(from string, fromUUID bson.Binary, to string, toUUID bson.Binary) db.Oplog {
		o := rename(from, fromUUID, to)
		o.Object = append(o.Object, bson.E{"dropTarget", toUUID})
		return o
	}
	createIndex := func(coll string, uuid bson.Binary, field string) db.Oplog {
		return op(db.Oplog{Operation: "c", Namespace: dbName + ".$cmd", UI: &uuid, Object: bson.D{
			{"createIndexes", coll}, {"v", int32(2)}, {"key", bson.D{{field, int32(1)}}}, {"name", field + "_1"},
		}})
	}
	replay := func(t *testing.T, r *OplogRestore, ops ...db.Oplog) error {
		t.Helper()
		_, err := r.Apply(io.NopCloser(bytes.NewReader(oplogStream(t, ops...))))
		require.NoError(t, err)
		return r.MissingCollectionsErr()
	}
	// backupIndex adds an index that the backup has, as the restore does before replay.
	backupIndex := func(r *OplogRestore, coll, field string) {
		r.indexCatalog.AddIndex(dbName, coll, &idx.IndexDocument{
			Key: bson.D{{field, int32(1)}}, Options: bson.M{"name": field + "_1"},
		})
	}
	// requireIndexes checks the indexes that the restore builds after replay.
	requireIndexes := func(t *testing.T, r *OplogRestore, coll string, names ...string) {
		t.Helper()
		var got []string
		for _, group := range r.indexCatalog.BuildGroups(dbName, coll) {
			for _, index := range group.Indexes {
				got = append(got, fmt.Sprint(index.Options["name"]))
			}
		}
		require.ElementsMatch(t, names, got, coll)
	}

	t.Run("renamed before listing", func(t *testing.T) {
		// The backup has the collection under its new name, with its indexes.
		uuid := createColl(t, database, "ren_new")
		r := newOplogRestoreTest(newMDB(mClient))
		backupIndex(r, "ren_new", "email")
		backupIndex(r, "ren_new", "x")

		err := replay(t, r,
			insert("ren_old", uuid, 1), insert("ren_old", uuid, 2), update("ren_old", uuid, 1),
			createIndex("ren_old", uuid, "x"), rename("ren_old", uuid, "ren_new"), insert("ren_new", uuid, 3))
		require.NoError(t, err)
		requireDocs(t, database.Collection("ren_new"), 3)
		require.Empty(t, r.uuidColls.missing)
		requireIndexes(t, r, "ren_new", "email_1", "x_1")
		requireIndexes(t, r, "ren_old")
	})

	t.Run("renamed over the target before listing", func(t *testing.T) {
		// rename src to tgt with dropTarget: the backup has src as tgt, and not the old tgt.
		oldTgt := droppedUUID(t, "tgt")
		src := createColl(t, database, "tgt")
		r := newOplogRestoreTest(newMDB(mClient))
		backupIndex(r, "tgt", "code")

		err := replay(t, r,
			insert("tgt", oldTgt, 1), insert("src", src, 1), renameOver("src", src, "tgt", oldTgt), insert("tgt", src, 2))
		require.NoError(t, err)
		requireDocs(t, database.Collection("tgt"), 2)
		requireIndexes(t, r, "tgt", "code_1")
	})

	t.Run("swapped in before listing", func(t *testing.T) {
		// drop X, rename X_tmp X: the backup has X_tmp as X, and not the old X.
		oldX := droppedUUID(t, "swap")
		tmp := createColl(t, database, "swap")
		r := newOplogRestoreTest(newMDB(mClient))
		backupIndex(r, "swap", "code")

		err := replay(t, r,
			insert("swap", oldX, 1), insert("swap_tmp", tmp, 1), insert("swap_tmp", tmp, 2),
			drop("swap", oldX), rename("swap_tmp", tmp, "swap"))
		require.NoError(t, err)
		requireDocs(t, database.Collection("swap"), 2)
		requireIndexes(t, r, "swap", "code_1")
	})

	t.Run("renamed twice before listing", func(t *testing.T) {
		// Replaying the first rename renames the collection that the backup has under the last name.
		uuid := createColl(t, database, "twice_c")
		r := newOplogRestoreTest(newMDB(mClient))
		backupIndex(r, "twice_c", "code")

		err := replay(t, r,
			insert("twice_a", uuid, 1), rename("twice_a", uuid, "twice_b"), rename("twice_b", uuid, "twice_c"))
		require.NoError(t, err)
		requireDocs(t, database.Collection("twice_c"), 1)
		requireIndexes(t, r, "twice_c", "code_1")
	})

	t.Run("renamed back after listing", func(t *testing.T) {
		// rename A B before listing, rename B A after: the backup has the collection as B.
		uuid := createColl(t, database, "undo_b")
		mdb := &countingLookupMDB{mDBCl: newMDB(mClient)}
		r := newOplogRestoreTest(mdb)
		backupIndex(r, "undo_b", "code")

		err := replay(t, r,
			insert("undo_a", uuid, 1), insert("undo_a", uuid, 2), rename("undo_a", uuid, "undo_b"),
			rename("undo_b", uuid, "undo_a"), insert("undo_a", uuid, 3), update("undo_a", uuid, 3))
		require.NoError(t, err)
		requireDocs(t, database.Collection("undo_a"), 3)
		requireDocs(t, database.Collection("undo_b"), 0)
		requireIndexes(t, r, "undo_a", "code_1")
		// Only the first op is looked up. The ops after the rename back go
		// to the collection directly, not to its name from before.
		require.Equal(t, 1, mdb.lookups)
	})

	t.Run("target name reused before listing", func(t *testing.T) {
		// rename A B, drop B, rename C B: the backup has C as B.
		gone := droppedUUID(t, "reuse_a")
		reused := createColl(t, database, "reuse_b")
		r := newOplogRestoreTest(newMDB(mClient))
		backupIndex(r, "reuse_b", "code")

		err := replay(t, r,
			insert("reuse_a", gone, 1), rename("reuse_a", gone, "reuse_b"), insert("reuse_b", gone, 2),
			drop("reuse_b", gone), insert("reuse_c", reused, 1), rename("reuse_c", reused, "reuse_b"))
		require.NoError(t, err)
		requireDocs(t, database.Collection("reuse_b"), 1)
		requireIndexes(t, r, "reuse_b", "code_1")
	})

	t.Run("source name reused before listing", func(t *testing.T) {
		// rename A B, drop B, rename C A: the backup has C as A. No collection has
		// the first rename's UUID, so applyOps renames C by the name.
		gone := droppedUUID(t, "back_a")
		reused := createColl(t, database, "back_a")
		r := newOplogRestoreTest(newMDB(mClient))
		backupIndex(r, "back_a", "code")

		err := replay(t, r,
			rename("back_a", gone, "back_b"), drop("back_b", gone),
			insert("back_c", reused, 1), rename("back_c", reused, "back_a"))
		require.NoError(t, err)
		requireDocs(t, database.Collection("back_a"), 1)
		requireIndexes(t, r, "back_a", "code_1")
		requireIndexes(t, r, "back_b")
	})

	t.Run("dropped later", func(t *testing.T) {
		gone := droppedUUID(t, "gone")
		kept := createColl(t, database, "kept")
		r := newOplogRestoreTest(newMDB(mClient))

		err := replay(t, r,
			insert("gone", gone, 1), insert("kept", kept, 1), update("gone", gone, 1),
			remove("gone", gone, 1), drop("gone", gone))
		require.NoError(t, err)
		requireDocs(t, database.Collection("kept"), 1)
		require.Equal(t, 3, r.uuidColls.missing[string(gone.Data)].skipped)
	})

	t.Run("replaced by a rename later", func(t *testing.T) {
		old := droppedUUID(t, "old")
		src := createColl(t, database, "src2")
		r := newOplogRestoreTest(newMDB(mClient))

		err := replay(t, r, insert("old", old, 1), insert("src2", src, 7), renameOver("src2", src, "old", old))
		require.NoError(t, err)
		requireDocs(t, database.Collection("old"), 1)
		uuid, err := newMDB(mClient).getUUIDForNS(ctx, dbName+".old")
		require.NoError(t, err)
		require.Equal(t, src, uuid)
	})

	t.Run("database dropped later", func(t *testing.T) {
		other := mClient.Database("replay_by_uuid_db")
		t.Cleanup(func() { require.NoError(t, other.Drop(context.Background())) })
		uuid := createColl(t, other, "gone")
		require.NoError(t, other.Collection("gone").Drop(ctx))
		r := newOplogRestoreTest(newMDB(mClient))

		goneInsert := op(db.Oplog{Operation: "i", Namespace: other.Name() + ".gone", UI: &uuid, Object: bson.D{{"_id", 1}}})
		// Without a drop of the collection before it, which the server logs.
		dropDB := op(db.Oplog{Operation: "c", Namespace: other.Name() + ".$cmd", Object: bson.D{{"dropDatabase", 1}}})
		require.NoError(t, replay(t, r, goneInsert, dropDB))
	})

	t.Run("ops nested in applyOps", func(t *testing.T) {
		// MongoDB 8.0 logs a multi-document insert as one applyOps entry, whose ops have no timestamp.
		gone := droppedUUID(t, "nested")
		r := newOplogRestoreTest(newMDB(mClient))
		nested := func(id int) bson.D {
			return bson.D{{"op", "i"}, {"ns", dbName + ".nested"}, {"ui", gone}, {"o", bson.D{{"_id", id}}}}
		}
		batch := op(db.Oplog{
			Operation: "c", Namespace: "admin.$cmd",
			Object: bson.D{{"applyOps", bson.A{nested(1), nested(2)}}},
		})

		require.ErrorContains(t, replay(t, r, batch), dbName+".nested (UUID "+uuidString(gone.Data)+")")
		mc := r.uuidColls.missing[string(gone.Data)]
		require.Equal(t, 2, mc.skipped)
		require.Equal(t, batch.Timestamp, mc.firstTS, "the applyOps entry's timestamp")
	})

	t.Run("transaction committed on another shard", func(t *testing.T) {
		// HandleUncommittedTxn applies it after the replay, and can skip its ops too.
		gone := droppedUUID(t, "txn")
		r := newOplogRestoreTest(newMDB(mClient))
		r.txnData = make(map[string]Txn)
		lsid, err := bson.Marshal(bson.D{{"id", bson.Binary{Subtype: bson.TypeBinaryUUID, Data: make([]byte, 16)}}})
		require.NoError(t, err)
		txnNumber := int64(1)
		prepared := op(db.Oplog{
			Operation: "c", Namespace: "admin.$cmd", LSID: lsid, TxnNumber: &txnNumber,
			Object: bson.D{
				{"applyOps", bson.A{bson.D{{"op", "i"}, {"ns", dbName + ".txn"}, {"ui", gone}, {"o", bson.D{{"_id", 1}}}}}},
				{"prepare", true},
			},
		})
		require.NoError(t, replay(t, r, prepared), "nothing is applied before the commit")

		require.Len(t, r.txnData, 1)
		commitTS := bson.Timestamp{T: ts + 1, I: 1}
		commits := make(map[string]bson.Timestamp)
		for id := range r.txnData {
			commits[id] = commitTS
		}
		_, _, err = r.HandleUncommittedTxn(commits)
		require.NoError(t, err)
		require.ErrorContains(t, r.MissingCollectionsErr(), dbName+".txn (UUID "+uuidString(gone.Data)+")")
		require.Equal(t, commitTS, r.uuidColls.missing[string(gone.Data)].firstTS, "the commit's timestamp")
	})

	t.Run("selective restore sees a filtered rename", func(t *testing.T) {
		// Selective restores of single collections don't replay renames.
		old := droppedUUID(t, "sel_old")
		src := droppedUUID(t, "sel_src")
		r := newOplogRestoreTest(newMDB(mClient))
		r.SetIncludeNS([]string{dbName + ".sel_old"})

		require.NoError(t, replay(t, r, insert("sel_old", old, 1), renameOver("sel_src", src, "sel_old", old)))
	})

	t.Run("selective restore of a renamed collection that is live", func(t *testing.T) {
		// --ns sel_x, renamed to sel_y before listing, and sel_y is live in the target.
		uuid := createColl(t, database, "sel_y")
		_, err := database.Collection("sel_y").InsertOne(ctx, bson.D{{"_id", 1}, {"x", "live"}})
		require.NoError(t, err)
		r := newOplogRestoreTest(newMDB(mClient))
		r.SetIncludeNS([]string{dbName + ".sel_x"})

		err = replay(t, r, insert("sel_x", uuid, 2), update("sel_x", uuid, 1), rename("sel_x", uuid, "sel_y"))
		require.NoError(t, err)
		requireDocs(t, database.Collection("sel_y"), 1)
		var doc bson.M
		require.NoError(t, database.Collection("sel_y").FindOne(ctx, bson.D{{"_id", 1}}).Decode(&doc))
		require.Equal(t, "live", doc["x"], "the unselected live collection is left alone")
	})

	t.Run("selective restore of a renamed collection that is gone", func(t *testing.T) {
		// --ns selb_x, renamed to selb_y before listing, and the target has no selb_y.
		gone := droppedUUID(t, "selb_x")
		ops := func() []db.Oplog { return []db.Oplog{insert("selb_x", gone, 1), rename("selb_x", gone, "selb_y")} }
		r := newOplogRestoreTest(newMDB(mClient))
		r.SetIncludeNS([]string{dbName + ".selb_x"})
		require.NoError(t, replay(t, r, ops()...))

		// A full restore includes selb_y, so the backup must have it.
		full := newOplogRestoreTest(newMDB(mClient))
		require.ErrorContains(t, replay(t, full, ops()...), "isn't dropped later in the oplog")
	})

	t.Run("never dropped fails the restore", func(t *testing.T) {
		first := droppedUUID(t, "lost1")
		second := droppedUUID(t, "lost2")
		kept := createColl(t, database, "kept2")
		r := newOplogRestoreTest(newMDB(mClient))

		err := replay(t, r, insert("lost1", first, 1), insert("kept2", kept, 1), insert("lost2", second, 1))
		require.ErrorContains(t, err, dbName+".lost1 (UUID "+uuidString(first.Data)+")")
		require.ErrorContains(t, err, "doesn't exist and isn't dropped later in the oplog")
		var cmdErr mongo.CommandError
		require.ErrorAs(t, err, &cmdErr, "the original applyOps error is kept")
		// Replay went on, so the rest of the oplog was applied.
		requireDocs(t, database.Collection("kept2"), 1)
	})

	t.Run("failure on an existing collection is returned", func(t *testing.T) {
		kept := createColl(t, database, "kept3")
		applyErr := &mongo.CommandError{Code: 8, Message: "applyOps had one or more errors applying ops"}
		r := newOplogRestoreTest(&failingApplyMDB{mDBCl: newMDB(mClient), applyErr: applyErr})

		require.ErrorIs(t, r.handleNonTxnOp(insert("kept3", kept, 1)), applyErr)
		require.Empty(t, r.uuidColls.missing)
		require.Empty(t, r.uuidColls.renamed)
	})

	t.Run("lookup failure is returned", func(t *testing.T) {
		gone := droppedUUID(t, "gone4")
		lookupErr := errors.New("lookup failed")
		r := newOplogRestoreTest(&failingLookupMDB{mDBCl: newMDB(mClient), lookupErr: lookupErr})

		require.ErrorIs(t, r.handleNonTxnOp(insert("gone4", gone, 1)), lookupErr)
	})
}

func TestUUIDString(t *testing.T) {
	b := []byte{0x23, 0x68, 0x35, 0x54, 0x66, 0xdd, 0x42, 0x7d, 0x99, 0xae, 0xbf, 0xc2, 0x56, 0xd2, 0x3a, 0x2b}
	require.Equal(t, "23683554-66dd-427d-99ae-bfc256d23a2b", uuidString(b))
	require.Equal(t, "0102", uuidString([]byte{1, 2}))
}

type failingLookupMDB struct {
	mDBCl
	lookupErr error
}

func (d *failingLookupMDB) collectionName(context.Context, string, bson.Binary) (string, error) {
	return "", d.lookupErr
}

type countingLookupMDB struct {
	mDBCl
	lookups int
}

func (d *countingLookupMDB) collectionName(ctx context.Context, dbName string, uuid bson.Binary) (string, error) {
	d.lookups++
	return d.mDBCl.collectionName(ctx, dbName, uuid)
}

func createColl(t *testing.T, database *mongo.Database, name string) bson.Binary {
	t.Helper()
	require.NoError(t, database.CreateCollection(t.Context(), name))
	uuid, err := newMDB(mClient).getUUIDForNS(t.Context(), database.Name()+"."+name)
	require.NoError(t, err)
	require.False(t, uuid.IsZero())
	return uuid
}

func oplogStream(t *testing.T, ops ...db.Oplog) []byte {
	t.Helper()
	var stream []byte
	for _, op := range ops {
		raw, err := bson.Marshal(op)
		require.NoError(t, err)
		stream = append(stream, raw...)
	}
	return stream
}

func requireDocs(t *testing.T, coll *mongo.Collection, want int64) {
	t.Helper()
	n, err := coll.CountDocuments(t.Context(), bson.D{})
	require.NoError(t, err)
	require.Equal(t, want, n, coll.Name())
}
