package archive

import (
	"bytes"
	"context"
	"io"
	"log"
	"os"
	"reflect"
	"slices"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/modules/mongodb"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

var (
	mClient *mongo.Client
	mURI    string
)

func TestMain(m *testing.M) {
	ctx := context.Background()
	mongodbContainer, err := mongodb.Run(ctx, "perconalab/percona-server-mongodb:8.0.4-multi")
	if err != nil {
		log.Fatalf("error while creating mongo test container: %v", err)
	}
	mURI, err = mongodbContainer.ConnectionString(ctx)
	if err != nil {
		log.Fatalf("conn string error: %v", err)
	}
	mClient, err = mongo.Connect(options.Client().ApplyURI(mURI))
	if err != nil {
		log.Fatalf("mongo client connect error: %v", err)
	}

	code := m.Run()

	err = mClient.Disconnect(ctx)
	if err != nil {
		log.Fatalf("mongo client disconnect error: %v", err)
	}
	if err := testcontainers.TerminateContainer(mongodbContainer); err != nil {
		log.Fatalf("failed to terminate container: %s", err)
	}

	os.Exit(code)
}

func TestListIndexes(t *testing.T) {
	db, coll := "testdb", "testcoll"
	ctx := context.Background()

	_, err := mClient.Database(db).Collection(coll).InsertOne(ctx, bson.M{
		"num":   101,
		"email": "abc@def.com",
	})
	if err != nil {
		t.Fatalf("creating test db: %v", err)
	}
	defer func() { _ = mClient.Database(db).Drop(ctx) }()

	bcp, err := NewBackup(ctx, BackupOptions{
		Client: mClient,
	})
	if err != nil {
		t.Fatal(err)
	}

	t.Run("single field index", func(t *testing.T) {
		coll := "simple"
		_, err := mClient.Database(db).Collection(coll).InsertOne(ctx, bson.M{
			"num":   101,
			"email": "abc@def.com",
		})
		if err != nil {
			t.Fatalf("creating test collection %s: %v", coll, err)
		}

		expectedKey := bson.D{{"num", int32(1)}}
		idxName, err := mClient.Database(db).Collection(coll).Indexes().CreateOne(ctx, mongo.IndexModel{
			Keys: expectedKey,
		})
		if err != nil {
			t.Fatal(err)
		}

		idxs, err := bcp.listIndexes(ctx, db, coll)
		if err != nil {
			t.Fatalf("error within listIndexes: %v", err)
		}

		assertIdxKey(t, idxs, idxName, expectedKey)
	})

	t.Run("compound index", func(t *testing.T) {
		coll := "compound"

		_, err := mClient.Database(db).Collection(coll).InsertOne(ctx, bson.M{
			"num":   101,
			"email": "abc@def.com",
			"name":  "test",
		})
		if err != nil {
			t.Fatalf("creating test collection %s: %v", coll, err)
		}

		expectedKey := bson.D{{"num", int32(1)}, {"email", int32(-1)}}
		idxName, err := mClient.Database(db).Collection(coll).Indexes().CreateOne(ctx, mongo.IndexModel{
			Keys: expectedKey,
		})
		if err != nil {
			t.Fatal(err)
		}

		idxs, err := bcp.listIndexes(ctx, db, coll)
		if err != nil {
			t.Fatalf("error within listIndexes: %v", err)
		}

		assertIdxKey(t, idxs, idxName, expectedKey)
	})

	t.Run("geospatial index", func(t *testing.T) {
		coll := "geospatial"

		_, err := mClient.Database(db).Collection(coll).InsertOne(ctx, bson.M{
			"num": 101,
			"location": bson.M{
				"type":        "Point",
				"coordinates": []float64{-73.856077, 40.848447},
			},
		})
		if err != nil {
			t.Fatalf("creating test collection %s: %v", coll, err)
		}

		expectedKey := bson.D{{"location", "2dsphere"}}
		idxName, err := mClient.Database(db).Collection(coll).Indexes().CreateOne(ctx, mongo.IndexModel{
			Keys: expectedKey,
		})
		if err != nil {
			t.Fatal(err)
		}

		idxs, err := bcp.listIndexes(ctx, db, coll)
		if err != nil {
			t.Fatalf("error within listIndexes: %v", err)
		}

		assertIdxKey(t, idxs, idxName, expectedKey)
		assertIdxOpt(t, idxs, idxName, "2dsphereIndexVersion", int32(3), "{Key:2dsphereIndexVersion Value:3}")
	})

	t.Run("text index", func(t *testing.T) {
		coll := "text"

		_, err := mClient.Database(db).Collection(coll).InsertOne(ctx, bson.M{
			"num":  101,
			"desc": "Some test document for text search",
		})
		if err != nil {
			t.Fatalf("creating test collection %s: %v", coll, err)
		}

		expectedKeyRaw := bson.D{{"_fts", "text"}, {"_ftsx", int32(1)}}
		idxName, err := mClient.Database(db).Collection(coll).Indexes().CreateOne(ctx, mongo.IndexModel{
			Keys: bson.D{{"desc", "text"}},
		})
		if err != nil {
			t.Fatal(err)
		}

		idxs, err := bcp.listIndexes(ctx, db, coll)
		if err != nil {
			t.Fatalf("error within listIndexes: %v", err)
		}

		assertIdxKey(t, idxs, idxName, expectedKeyRaw)
		assertIdxOpt(t, idxs, idxName, "weights", bson.D{{"desc", int32(1)}}, "{Key:weights Value:[{Key:desc Value:1}]}")
		assertIdxOpt(t, idxs, idxName, "default_language", "english", "{Key:default_language Value:english}")
		assertIdxOpt(t, idxs, idxName, "language_override", "language", "{Key:language_override Value:language}")
	})

	t.Run("hashed index", func(t *testing.T) {
		coll := "hashed"

		_, err := mClient.Database(db).Collection(coll).InsertOne(ctx, bson.M{
			"num":   101,
			"email": "abc@def.com",
		})
		if err != nil {
			t.Fatalf("creating test collection %s: %v", coll, err)
		}

		expectedKey := bson.D{{"email", "hashed"}}
		idxName, err := mClient.Database(db).Collection(coll).Indexes().CreateOne(ctx, mongo.IndexModel{
			Keys: expectedKey,
		})
		if err != nil {
			t.Fatal(err)
		}

		idxs, err := bcp.listIndexes(ctx, db, coll)
		if err != nil {
			t.Fatalf("error within listIndexes: %v", err)
		}

		assertIdxKey(t, idxs, idxName, expectedKey)
	})

	t.Run("sparse index", func(t *testing.T) {
		coll := "sparse"

		_, err := mClient.Database(db).Collection(coll).InsertOne(ctx, bson.M{
			"num":            101,
			"email":          "abc@def.com",
			"optional_field": "test",
		})
		if err != nil {
			t.Fatalf("creating test collection %s: %v", coll, err)
		}

		expectedKey := bson.D{{"optional_field", int32(1)}}
		idxName, err := mClient.Database(db).Collection(coll).Indexes().CreateOne(ctx, mongo.IndexModel{
			Keys:    expectedKey,
			Options: options.Index().SetSparse(true),
		})
		if err != nil {
			t.Fatal(err)
		}

		idxs, err := bcp.listIndexes(ctx, db, coll)
		if err != nil {
			t.Fatalf("error within listIndexes: %v", err)
		}

		assertIdxKey(t, idxs, idxName, expectedKey)
		assertIdxOpt(t, idxs, idxName, "sparse", true, "{Key:sparse Value:true}")
	})

	t.Run("partial index", func(t *testing.T) {
		coll := "partial"

		_, err := mClient.Database(db).Collection(coll).InsertOne(ctx, bson.M{
			"num":    101,
			"email":  "abc@def.com",
			"status": "active",
		})
		if err != nil {
			t.Fatalf("creating test collection %s: %v", coll, err)
		}

		expectedKey := bson.D{{"email", int32(1)}}
		partialFilter := bson.D{{"status", "active"}}
		idxName, err := mClient.Database(db).Collection(coll).Indexes().CreateOne(ctx, mongo.IndexModel{
			Keys:    expectedKey,
			Options: options.Index().SetPartialFilterExpression(partialFilter),
		})
		if err != nil {
			t.Fatal(err)
		}

		idxs, err := bcp.listIndexes(ctx, db, coll)
		if err != nil {
			t.Fatalf("error within listIndexes: %v", err)
		}

		assertIdxKey(t, idxs, idxName, expectedKey)
		assertIdxOpt(t, idxs, idxName, "partialFilterExpression",
			partialFilter, "{Key:partialFilterExpression Value:[{Key:status Value:active}]}")
	})

	t.Run("ttl index", func(t *testing.T) {
		coll := "ttl"

		_, err := mClient.Database(db).Collection(coll).InsertOne(ctx, bson.M{
			"num":       101,
			"email":     "abc@def.com",
			"createdAt": time.Now(),
		})
		if err != nil {
			t.Fatalf("creating test collection %s: %v", coll, err)
		}

		expectedKey := bson.D{{"createdAt", int32(1)}}
		idxName, err := mClient.Database(db).Collection(coll).Indexes().CreateOne(ctx, mongo.IndexModel{
			Keys:    expectedKey,
			Options: options.Index().SetExpireAfterSeconds(60),
		})
		if err != nil {
			t.Fatal(err)
		}

		idxs, err := bcp.listIndexes(ctx, db, coll)
		if err != nil {
			t.Fatalf("error within listIndexes: %v", err)
		}

		assertIdxKey(t, idxs, idxName, expectedKey)
		assertIdxOpt(t, idxs, idxName, "expireAfterSeconds", int32(60), "{Key:expireAfterSeconds Value:60}")
	})

	t.Run("unique index", func(t *testing.T) {
		coll := "unique"

		_, err := mClient.Database(db).Collection(coll).InsertOne(ctx, bson.M{
			"num":   101,
			"email": "abc@def.com",
		})
		if err != nil {
			t.Fatalf("creating test collection %s: %v", coll, err)
		}

		expectedKey := bson.D{{"email", int32(1)}}
		idxName, err := mClient.Database(db).Collection(coll).Indexes().CreateOne(ctx, mongo.IndexModel{
			Keys:    expectedKey,
			Options: options.Index().SetUnique(true),
		})
		if err != nil {
			t.Fatal(err)
		}

		idxs, err := bcp.listIndexes(ctx, db, coll)
		if err != nil {
			t.Fatalf("error within listIndexes: %v", err)
		}

		assertIdxKey(t, idxs, idxName, expectedKey)
		assertIdxOpt(t, idxs, idxName, "unique", true, "{Key:unique Value:true}")
	})

	t.Run("only default", func(t *testing.T) {
		coll := "default"

		_, err := mClient.Database(db).Collection(coll).InsertOne(ctx, bson.M{
			"num":   101,
			"email": "abc@def.com",
		})
		if err != nil {
			t.Fatalf("creating test collection %s: %v", coll, err)
		}

		idxs, err := bcp.listIndexes(ctx, db, coll)
		if err != nil {
			t.Fatalf("error within listIndexes: %v", err)
		}

		if len(idxs) != 1 {
			t.Fatal("collection should have just default index")
		}
	})

	t.Run("few indexes on the same collection", func(t *testing.T) {
		coll := "more_than_one"

		_, err := mClient.Database(db).Collection(coll).InsertOne(ctx, bson.M{
			"num":   101,
			"email": "abc@def.com",
		})
		if err != nil {
			t.Fatalf("creating test collection %s: %v", coll, err)
		}

		expectedKey1 := bson.D{{"email", int32(1)}}
		idxName1, err := mClient.Database(db).Collection(coll).Indexes().CreateOne(ctx, mongo.IndexModel{
			Keys:    expectedKey1,
			Options: options.Index().SetUnique(true),
		})
		if err != nil {
			t.Fatal(err)
		}
		expectedKey2 := bson.D{{"num", int32(-1)}}
		idxName2, err := mClient.Database(db).Collection(coll).Indexes().CreateOne(ctx, mongo.IndexModel{
			Keys: expectedKey2,
		})
		if err != nil {
			t.Fatal(err)
		}
		idxs, err := bcp.listIndexes(ctx, db, coll)
		if err != nil {
			t.Fatalf("error within listIndexes: %v", err)
		}

		if len(idxs) != 3 {
			t.Fatalf("expected 3 indexes, got=%d", len(idxs))
		}
		assertIdxKey(t, idxs, idxName1, expectedKey1)
		assertIdxOpt(t, idxs, idxName1, "unique", true, "{Key:unique Value:true}")
		assertIdxKey(t, idxs, idxName2, expectedKey2)
	})
}

func findIdx(idxs []IndexSpec, idxName string) (IndexSpec, bool) {
	var res IndexSpec
	for _, idx := range idxs {
		for _, idxProps := range idx {
			if idxProps.Key == "name" && idxProps.Value.(string) == idxName {
				return idx, true
			}
		}
	}
	return res, false
}

func findIdxKey(idx IndexSpec) (bson.D, bool) {
	for _, idxProps := range idx {
		if idxProps.Key == "key" {
			return idxProps.Value.(bson.D), true
		}
	}
	return bson.D{}, false
}

func assertIdxKey(t *testing.T, idxs []IndexSpec, idxName string, expectedKey bson.D) {
	t.Helper()
	idx, found := findIdx(idxs, idxName)
	if !found {
		t.Fatalf("cannot find index: %s", idxName)
	}
	idxKey, found := findIdxKey(idx)
	if !found {
		t.Fatalf("cannot find index key for index: %s", idxName)
	}
	if !reflect.DeepEqual(expectedKey, idxKey) {
		t.Fatalf("index key is wrong: want:%v, got:%v", expectedKey, idxKey)
	}
}

func assertIdxOpt(t *testing.T, idxs []IndexSpec, idxName string,
	optKey string, optVal any, optDesc string,
) {
	t.Helper()

	idx, found := findIdx(idxs, idxName)
	if !found {
		t.Fatalf("cannot find index: %s", idxName)
	}
	for _, idxProps := range idx {
		if idxProps.Key == optKey {
			if !reflect.DeepEqual(idxProps.Value, optVal) {
				t.Fatalf("wrong option for index: %+v, want option: %s", idx, optDesc)
			}
		}
	}
}

func TestNormalizeIDIndexCollation(t *testing.T) {
	tests := []struct {
		name      string
		indexName string
		version   int32
		collation any
		remove    bool
	}{
		{
			name: "v2 id index with simple collation", indexName: "_id_", version: 2,
			collation: bson.D{{"locale", "simple"}}, remove: true,
		},
		{
			name: "v1 id index with simple collation", indexName: "_id_", version: 1,
			collation: bson.D{{"locale", "simple"}}, remove: true,
		},
		{
			name: "legacy id index without collation", indexName: "_id_", version: 2,
		},
		{
			name: "id index with non-simple collation", indexName: "_id_", version: 2,
			collation: bson.D{{"locale", "en"}, {"strength", int32(2)}},
		},
		{
			name: "secondary index with simple collation", indexName: "name_1", version: 2,
			collation: bson.D{{"locale", "simple"}},
		},
		{
			name: "secondary index without collation", indexName: "name_1", version: 2,
		},
		{
			name: "id index with additional collation fields", indexName: "_id_", version: 2,
			collation: bson.D{{"locale", "simple"}, {"strength", int32(2)}},
		},
		{
			name: "id index with unexpected collation type", indexName: "_id_", version: 2,
			collation: "simple",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			key := bson.D{{"_id", int32(1)}}
			if tt.indexName != "_id_" {
				key = bson.D{{"name", int32(1)}, {"createdAt", int32(-1)}}
			}
			index := bson.D{
				{"v", tt.version},
				{"key", key},
				{"name", tt.indexName},
			}
			want := slices.Clone(index)
			if tt.collation != nil {
				index = append(index, bson.E{"collation", tt.collation})
				if !tt.remove {
					want = append(want, bson.E{"collation", tt.collation})
				}
			}
			// Keep an option after collation to verify that removal preserves it.
			index = append(index, bson.E{"ns", "test.col1"})
			want = append(want, bson.E{"ns", "test.col1"})

			require.Equal(t, want, normalizeIDIndexCollation(index))
		})
	}
}

func TestNormalizeIDIndexCollationMetadata(t *testing.T) {
	var buf bytes.Buffer
	bcp := &backupImpl{
		serverVersion: "9.0.0",
		fcv:           "9.0",
		newFile: func(name string) (io.WriteCloser, error) {
			require.Equal(t, MetaFileV2, name)
			return &metadataBuffer{&buf}, nil
		},
	}

	idIndex := bson.D{
		{"v", int32(2)},
		{"key", bson.D{{"_id", int32(1)}}},
		{"name", "_id_"},
		{"collation", bson.D{{"locale", "simple"}}},
	}
	secondaryIndex := IndexSpec{
		{"v", int32(2)},
		{"key", bson.D{{"name", int32(1)}, {"createdAt", int32(-1)}}},
		{"name", "name_1_createdAt_-1"},
		{"collation", bson.D{{"locale", "simple"}}},
	}
	wantIndexes := []IndexSpec{
		{
			{"v", int32(2)},
			{"key", bson.D{{"_id", int32(1)}}},
			{"name", "_id_"},
		},
		secondaryIndex,
	}
	ns := &NamespaceV2{
		DB: "test", Name: "col1", Type: "collection",
		UUID: "00112233445566778899aabbccddeeff",
		Indexes: []IndexSpec{
			IndexSpec(normalizeIDIndexCollation(idIndex)),
			secondaryIndex,
		},
	}
	require.NoError(t, bcp.writeMeta([]*NamespaceV2{ns}))

	var meta ArchiveMetaV2
	require.NoError(t, bson.Unmarshal(buf.Bytes(), &meta))
	require.Len(t, meta.Namespaces, 1)
	require.Equal(t, wantIndexes, meta.Namespaces[0].Indexes)

	converted, err := convertMetaToV1(&meta)
	require.NoError(t, err)
	require.Len(t, converted.Namespaces, 1)
	var restoreMetadata struct {
		Indexes []IndexSpec `bson:"indexes"`
		UUID    string      `bson:"uuid"`
	}
	err = bson.UnmarshalExtJSON([]byte(converted.Namespaces[0].Metadata), true, &restoreMetadata)
	require.NoError(t, err)
	require.Equal(t, wantIndexes, restoreMetadata.Indexes)
	require.Equal(t, ns.UUID, restoreMetadata.UUID)
}

type metadataBuffer struct{ *bytes.Buffer }

func (*metadataBuffer) Close() error { return nil }
