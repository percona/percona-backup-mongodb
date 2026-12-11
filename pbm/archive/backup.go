package archive

import (
	"context"
	"encoding/hex"
	"hash/crc64"
	"io"
	"runtime"
	"slices"
	"strings"
	"sync"

	"github.com/mongodb/mongo-tools/common/bsonutil"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/readconcern"
	"golang.org/x/sync/errgroup"

	"github.com/percona/percona-backup-mongodb/pbm/errors"
	"github.com/percona/percona-backup-mongodb/pbm/log"
	"github.com/percona/percona-backup-mongodb/pbm/version"
)

var RouterConfigCollections = []string{
	"chunks",
	"collections",
	"databases",
	"settings",
	"shards",
	"tags",
	"version",
}

const MetaFileV2 = "meta.pbm"

var validIndexOptions = map[string]bool{
	"2dsphereIndexVersion":    true,
	"background":              true,
	"bits":                    true,
	"bucketSize":              true,
	"coarsestIndexedLevel":    true,
	"collation":               true,
	"default_language":        true,
	"expireAfterSeconds":      true,
	"finestIndexedLevel":      true,
	"key":                     true,
	"language_override":       true,
	"max":                     true,
	"min":                     true,
	"name":                    true,
	"ns":                      true,
	"partialFilterExpression": true,
	"sparse":                  true,
	"storageEngine":           true,
	"textIndexVersion":        true,
	"unique":                  true,
	"v":                       true,
	"weights":                 true,
	"wildcardProjection":      true,
}

type ArchiveMetaV2 struct {
	Version       string `bson:"version"`
	ServerVersion string `bson:"serverVersion"`
	FCV           string `bson:"fcv"`

	Namespaces []*NamespaceV2 `bson:"specifications"`
}

type NamespaceV2 struct {
	DB      string `bson:"db"`
	Name    string `bson:"name"`
	Type    string `bson:"type"`
	UUID    string `bson:"uuid,omitempty"`
	Options bson.D `bson:"options,omitempty"`

	Indexes []IndexSpec `bson:"indexes"`

	CRC  int64 `bson:"crc"`
	Size int64 `bson:"size"`
}

func (s *NamespaceV2) NS() string {
	return s.DB + "." + strings.TrimPrefix(s.Name, "system.buckets.")
}

func (s *NamespaceV2) IsCollection() bool { return s.Type == "collection" }
func (s *NamespaceV2) IsView() bool       { return s.Type == "view" }
func (s *NamespaceV2) IsTimeseries() bool { return s.Type == "timeseries" }

func (s *NamespaceV2) IsSystemCollection() bool { return strings.HasPrefix(s.Name, "system.") }
func (s *NamespaceV2) IsBucketCollection() bool { return strings.HasPrefix(s.Name, "system.buckets") }

type IndexSpec bson.D

type BackupOptions struct {
	Client  *mongo.Client
	NewFile NewWriter

	NSFilter  NSFilterFn
	DocFilter DocFilterFn

	ParallelColls int

	// ReadConcern is the read concern that PBM is configured with, for reading
	// the collections. Without one, they're read with majority, PBM's default.
	ReadConcern *readconcern.ReadConcern
}

type backupImpl struct {
	conn    *mongo.Client
	newFile NewWriter

	nsFilter  NSFilterFn
	docFilter DocFilterFn

	serverVersion string
	fcv           string

	concurrency int

	readConcernLevel string
}

func NewBackup(ctx context.Context, options BackupOptions) (*backupImpl, error) {
	bcp := &backupImpl{
		conn:        options.Client,
		newFile:     options.NewFile,
		nsFilter:    DefaultNSFilter,
		docFilter:   DefaultDocFilter,
		concurrency: max(runtime.NumCPU()/2, 1),
	}

	if options.NSFilter != nil {
		bcp.nsFilter = options.NSFilter
	}
	if options.DocFilter != nil {
		bcp.docFilter = options.DocFilter
	}
	if options.ReadConcern != nil {
		bcp.readConcernLevel = options.ReadConcern.Level
	}
	if options.ParallelColls > 0 {
		bcp.concurrency = options.ParallelColls
	}

	serverVersion, err := version.GetMongoVersion(ctx, bcp.conn)
	if err != nil {
		return nil, errors.Wrap(err, "get server version")
	}
	bcp.serverVersion = serverVersion.String()

	featureCompatibilityVersion, err := version.GetFCV(ctx, bcp.conn)
	if err != nil {
		return nil, errors.Wrap(err, "get featureCompatibilityVersion")
	}
	bcp.fcv = featureCompatibilityVersion

	return bcp, nil
}

func (bcp *backupImpl) Run(ctx context.Context) error {
	nss, err := bcp.listAllNamespaces(ctx)
	if err != nil {
		return errors.Wrap(err, "list namespaces")
	}

	err = bcp.dumpAllCollections(ctx, nss)
	if err != nil {
		return errors.Wrap(err, "dump namespaces")
	}

	slices.SortFunc(nss, func(a, b *NamespaceV2) int {
		return strings.Compare(a.NS(), b.NS())
	})

	err = bcp.writeMeta(nss)
	if err != nil {
		return errors.Wrap(err, "dump meta")
	}

	return nil
}

func (bcp *backupImpl) listAllNamespaces(ctx context.Context) ([]*NamespaceV2, error) {
	dbs, err := bcp.conn.ListDatabaseNames(ctx, bson.D{{"name", bson.M{"$ne": "local"}}})
	if err != nil {
		return nil, errors.Wrap(err, "list databases")
	}

	namespaces := []*NamespaceV2{}
	mu := &sync.Mutex{}

	eg, grpCtx := errgroup.WithContext(ctx)
	eg.SetLimit(bcp.concurrency)
	for _, db := range dbs {
		eg.Go(func() error {
			nss, err := bcp.listDBNamespaces(grpCtx, db)
			if err != nil {
				return errors.Wrapf(err, "list namespaces for %s", db)
			}

			mu.Lock()
			namespaces = append(namespaces, nss...)
			mu.Unlock()
			return nil
		})
	}

	err = eg.Wait()
	return namespaces, err
}

func (bcp *backupImpl) listDBNamespaces(ctx context.Context, db string) ([]*NamespaceV2, error) {
	filter := bson.D{}
	switch db {
	case "admin":
		filter = bson.D{{"name", bson.M{"$ne": "system.keys"}}}
	case "config":
		filter = bson.D{{"name", bson.M{"$in": RouterConfigCollections}}}
	}

	cur, err := bcp.conn.Database(db).ListCollections(ctx, filter)
	if err != nil {
		return nil, errors.Wrap(err, "list collections")
	}
	defer cur.Close(ctx)

	rv := []*NamespaceV2{}
	for cur.Next(ctx) {
		ns := &NamespaceV2{}
		err = cur.Decode(ns)
		if err != nil {
			return nil, errors.Wrap(err, "decode")
		}

		if !bcp.nsFilter(db + "." + ns.Name) {
			continue
		}

		// allow following namespaces only:
		// - admin.*
		// - config.(chunks|collections|databases|settings|shards|tags|version)
		// - <database>.buckets.*
		// - <database>.system.js
		// but not system collections like <database>.system.views
		if db != "admin" && db != "config" &&
			ns.IsSystemCollection() && !ns.IsBucketCollection() &&
			ns.Name != "system.js" {
			continue
		}

		ns.DB = db

		if _, data, ok := cur.Current.Lookup("info", "uuid").BinaryOK(); ok {
			ns.UUID = hex.EncodeToString(data)
		}

		if ns.Type != "view" {
			ns.Indexes, err = bcp.listIndexes(ctx, db, ns.Name)
			if err != nil {
				return nil, errors.Wrapf(err, "list indexes for %s", ns.Name)
			}
		} else {
			ns.Indexes = []IndexSpec{}
		}

		rv = append(rv, ns)
	}

	return rv, errors.Wrap(cur.Err(), "cursor")
}

// listIndexes fetches index definitions for the specified namespace.
// It returns dynamic bson.D index representation which is filtered by allowed index
// specification keys.
func (bcp *backupImpl) listIndexes(ctx context.Context, db, coll string) ([]IndexSpec, error) {
	cur, err := bcp.conn.Database(db).Collection(coll).Indexes().List(ctx)
	if err != nil {
		return nil, errors.Wrapf(err, "listIndexes cmd for ns: %s.%s", db, coll)
	}

	idxs := []bson.D{}
	err = cur.All(ctx, &idxs)
	if err != nil {
		return nil, errors.Wrapf(err, "decode indexes for ns: %s.%s", db, coll)
	}

	var idxSpecs []IndexSpec
	for i := range idxs {
		idxs[i] = normalizeIDIndexCollation(idxs[i])
		var idxSpec IndexSpec
		for _, opt := range idxs[i] {
			if _, ok := validIndexOptions[opt.Key]; ok {
				idxSpec = append(idxSpec, opt)
			}
		}
		idxSpecs = append(idxSpecs, idxSpec)
	}

	return idxSpecs, nil
}

// MongoDB 9.0 may report explicit simple collation in listIndexes. Omit it on
// the _id index: UUID-preserving restores create it via applyOps, which
// requires simple collation to be implicit. Secondary indexes may need an
// explicit simple collation to override the collection default.
func normalizeIDIndexCollation(index bson.D) bson.D {
	name, err := bsonutil.FindStringValueByKey("name", &index)
	if err != nil || name != "_id_" {
		return index
	}

	return slices.DeleteFunc(index, func(option bson.E) bool {
		if option.Key != "collation" {
			return false
		}
		collation, ok := option.Value.(bson.D)
		return ok && len(collation) == 1 &&
			collation[0].Key == "locale" && collation[0].Value == "simple"
	})
}

func (bcp *backupImpl) dumpAllCollections(ctx context.Context, nss []*NamespaceV2) error {
	l := log.LogEventFromContext(ctx)
	eg, grpCtx := errgroup.WithContext(ctx)
	eg.SetLimit(bcp.concurrency)

	for _, ns := range nss {
		if ns.IsCollection() {
			eg.Go(func() error {
				err := bcp.dumpCollection(grpCtx, ns)
				if err != nil {
					return errors.Wrap(err, ns.NS())
				}

				l.Info("dump collection %q done (size: %d)", ns.NS(), ns.Size)
				return nil
			})
		}
	}

	return eg.Wait()
}

// dumpCollection reads the collection by the UUID it had when it was listed, not by name.
// Replay applies oplog entries by UUID, so the dump must hold that UUID's documents. Between
// listing and reading, the name may already belong to another collection, for example after
// `drop X` and `renameCollection X_temp X`.
func (bcp *backupImpl) dumpCollection(ctx context.Context, ns *NamespaceV2) error {
	db := bcp.conn.Database(ns.DB)
	coll := collectionRef(ns)
	// The driver sends commands as given, without the client's read concern.
	rc := readConcernDoc(bcp.readConcernLevel)

	count, err := countDocuments(ctx, db, coll, rc)
	if err != nil {
		if isNamespaceNotFound(err) {
			// Dropped after it was listed. Replaying the drop removes it again.
			return nil
		}
		return errors.Wrap(err, "count documents")
	}
	if count == 0 {
		return nil
	}

	cur, err := db.RunCommandCursor(ctx, bson.D{{"find", coll}, {"readConcern", rc}})
	if err != nil {
		if isNamespaceNotFound(err) {
			return nil
		}
		return errors.Wrap(err, "find")
	}
	defer cur.Close(ctx)

	file, err := bcp.newFile(ns.NS())
	if err != nil {
		return errors.Wrap(err, "new file")
	}
	defer file.Close()

	crc := crc64.New(crc64.MakeTable(crc64.ECMA))
	size := int64(0)
	for cur.Next(ctx) {
		if !bcp.docFilter(ns.NS(), cur.Current) {
			continue
		}

		crc.Write(cur.Current)

		n, err := file.Write(cur.Current)
		if err != nil {
			return errors.Wrap(err, "write")
		}
		if n != len(cur.Current) {
			return io.ErrShortWrite
		}
		size += int64(n)
	}

	err = cur.Err()
	if err != nil {
		var cmd mongo.CommandError
		if !errors.As(err, &cmd) || !cmd.HasErrorMessage("collection dropped") {
			return errors.Wrap(err, "cursor")
		}
	}

	err = file.Close()
	if err != nil {
		return errors.Wrap(err, "close")
	}

	ns.Size = size
	ns.CRC = int64(crc.Sum64())
	return nil
}

const namespaceNotFound = 26

// readConcernDoc returns the readConcern field of a command, for the given
// level or, without one, majority.
func readConcernDoc(level string) bson.D {
	if level == "" {
		level = readconcern.Majority().Level
	}
	return bson.D{{"level", level}}
}

// collectionRef returns the collection's listed UUID, which commands such as find and count
// accept in place of the collection name. Without a recorded UUID, it returns the name.
func collectionRef(ns *NamespaceV2) any {
	data, err := hex.DecodeString(ns.UUID)
	if err != nil || len(data) != 16 {
		return ns.Name
	}
	return bson.Binary{Subtype: bson.TypeBinaryUUID, Data: data}
}

// countDocuments returns the collection's document count from its metadata,
// like EstimatedDocumentCount. coll is a collection name or UUID.
func countDocuments(ctx context.Context, db *mongo.Database, coll any, readConcern bson.D) (int64, error) {
	var res struct {
		N int64 `bson:"n"`
	}
	err := db.RunCommand(ctx, bson.D{{"count", coll}, {"readConcern", readConcern}}).Decode(&res)
	return res.N, err
}

// isNamespaceNotFound reports whether a command failed because its collection doesn't exist.
// For a command given a UUID, that means no collection has that UUID anymore.
func isNamespaceNotFound(err error) bool {
	var serverErr mongo.ServerError
	return errors.As(err, &serverErr) && serverErr.HasErrorCode(namespaceNotFound)
}

func (bcp *backupImpl) writeMeta(collections []*NamespaceV2) error {
	meta := &ArchiveMetaV2{
		Version:       version.Current().Version,
		ServerVersion: bcp.serverVersion,
		FCV:           bcp.fcv,
		Namespaces:    collections,
	}

	data, err := bson.Marshal(meta)
	if err != nil {
		return errors.Wrap(err, "marshal")
	}

	file, err := bcp.newFile(MetaFileV2)
	if err != nil {
		return errors.Wrap(err, "new file")
	}
	defer func() {
		err1 := errors.Wrap(file.Close(), "close")
		err = errors.Join(err, err1)
	}()

	n, err := file.Write(data)
	if err != nil {
		return errors.Wrap(err, "write")
	}
	if n != len(data) {
		return io.ErrShortWrite
	}

	return nil
}
