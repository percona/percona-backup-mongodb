package oplog

import (
	"bytes"
	"context"
	"encoding/hex"
	"strings"

	"github.com/mongodb/mongo-tools/common/bsonutil"
	"github.com/mongodb/mongo-tools/common/db"
	"github.com/mongodb/mongo-tools/common/options"
	"go.mongodb.org/mongo-driver/v2/bson"

	"github.com/percona/percona-backup-mongodb/pbm/errors"
)

// Replay applies document ops by collection UUID, and restores keep the UUIDs
// from the backup. But a logical backup starts capturing the oplog before it
// lists the collections, so for DDL in between, the backup and its oplog
// disagree:
//   - A renamed collection is listed, and restored, under its new name, while
//     the ops before the rename carry the old one. applyOps rejects an op whose
//     namespace and UUID point to different collections.
//   - A dropped collection, or one replaced by a rename with dropTarget, isn't
//     in the backup, but its earlier ops are in the backup's oplog.
//
// When a document op fails, replay looks its UUID up. If the collection has
// another name, the op is applied there, as replication does. If no collection
// has the UUID, its ops are skipped. That gives the state the restore would
// reach if the backup had the collection, but only if the replayed oplog
// removes it later, so MissingCollectionsErr fails the restore otherwise.
//
// The same DDL leaves the index catalog, which holds the indexes to build after
// replay by collection name, out of step: replaying a rename or a drop that the
// backup already reflects would clear the indexes the backup has under that
// name. applyOps finds the collection to rename or drop by the op's UUID, so
// the catalog follows that collection instead of the op's names.

// missingColl is a collection whose document ops were skipped.
type missingColl struct {
	ns      string
	uuid    string
	firstTS bson.Timestamp
	err     error // the first skipped op's error
	skipped int
	removed bool
}

func isDocOpWithUUID(op *db.Oplog) bool {
	return op.UI != nil && (op.Operation == "i" || op.Operation == "u" || op.Operation == "d")
}

// uuidColls holds, by collection UUID, what replay found out about document
// ops that failed under the namespace they carry. Like collectionUUIDFilter,
// its maps are keyed by the raw UUID.
type uuidColls struct {
	// renamed holds the collection's current namespace, or "" if the restore
	// doesn't include it. Until replay renames the collection, its ops carry
	// one namespace, the older one; after that, they carry the new name.
	renamed map[string]string
	// missing holds the collections whose ops are skipped because no
	// collection has their UUID.
	missing map[string]*missingColl
}

func (c *uuidColls) setRenamed(uuid []byte, ns string) {
	if c.renamed == nil {
		c.renamed = make(map[string]string)
	}
	c.renamed[string(uuid)] = ns
}

func (c *uuidColls) addMissing(uuid []byte, mc *missingColl) {
	if c.missing == nil {
		c.missing = make(map[string]*missingColl)
	}
	c.missing[string(uuid)] = mc
}

// resolveKnownColl prepares a document op whose UUID was already looked up:
// it moves the op to the collection's current name, or reports that the op
// is to be skipped because no collection has the UUID.
func (o *OplogRestore) resolveKnownColl(op *db.Oplog) bool {
	if !isDocOpWithUUID(op) {
		return false
	}
	if mc, ok := o.uuidColls.missing[string(op.UI.Data)]; ok {
		mc.skipped++
		return true
	}
	if ns, ok := o.uuidColls.renamed[string(op.UI.Data)]; ok {
		if ns == "" {
			return true // the collection's later name isn't restored
		}
		op.Namespace = ns
	}
	return false
}

// isNSRestored reports whether the replay includes ops on the collection ns:
// it isn't excluded and, if the restore is selective or clones, is selected.
func (o *OplogRestore) isNSRestored(ns string) (bool, error) {
	op := db.Oplog{Operation: "i", Namespace: ns}
	if o.isOpExcluded(&op) || !o.isOpForCloning(&op) {
		return false, nil
	}
	selected, err := o.isOpSelected(&op)
	if err != nil {
		return false, errors.Wrapf(err, "check whether %s is restored", ns)
	}
	return selected, nil
}

// handleFailedDocOp resolves a document op that failed with applyErr by the
// op's UUID. It reports whether that settled the op: it was applied to the
// collection's current name, or skipped because no collection has the UUID.
// It checks state rather than the error, which differs between versions.
func (o *OplogRestore) handleFailedDocOp(op db.Oplog, applyErr error) (bool, error) {
	if !isDocOpWithUUID(&op) {
		return false, nil
	}

	dbName, collName, _ := strings.Cut(op.Namespace, ".")
	name, err := o.mdb.collectionName(context.TODO(), dbName, *op.UI)
	if err != nil {
		return false, errors.Wrapf(err, "look up collection by UUID after: %v", applyErr)
	}

	switch name {
	case collName:
		return false, nil
	case "":
		o.addMissingColl(op, applyErr)
		return true, nil
	}

	ns := dbName + "." + name
	restored, err := o.isNSRestored(ns)
	if err != nil {
		return false, err
	}
	if !restored {
		// For example, a selective restore of the old name. The collection with
		// the later name can be live in the target: leave it alone.
		o.uuidColls.setRenamed(op.UI.Data, "")
		o.log.Info("skipping ops on %s (UUID %s): the backup has the collection as %s, which isn't restored",
			op.Namespace, uuidString(op.UI.Data), ns)
		return true, nil
	}
	o.uuidColls.setRenamed(op.UI.Data, ns)
	o.log.Info("applying ops on %s (UUID %s) to %s, its later name in the backup",
		op.Namespace, uuidString(op.UI.Data), ns)

	op.Namespace = ns
	if err := o.mdb.applyOps([]any{op}); err != nil {
		return false, errors.Wrapf(err, "%v: retried on %s", applyErr, ns)
	}
	return true, nil
}

func (o *OplogRestore) addMissingColl(op db.Oplog, applyErr error) {
	mc := &missingColl{
		ns:      op.Namespace,
		uuid:    uuidString(op.UI.Data),
		firstTS: o.entryTS,
		err:     applyErr,
		skipped: 1,
	}
	o.uuidColls.addMissing(op.UI.Data, mc)
	o.log.Info("skipping ops on %s (UUID %s) from %v: no collection has this UUID, "+
		"so it must be dropped later in the oplog", mc.ns, mc.uuid, mc.firstTS)
}

// markMissingCollRemoved records that op removes missing collections: it drops
// one, replaces one as the target of a rename, renames one to a collection that
// the restore doesn't include, or drops their database.
func (o *OplogRestore) markMissingCollRemoved(op db.Oplog) error {
	missing := o.uuidColls.missing
	if len(missing) == 0 || op.Operation != "c" || len(op.Object) == 0 {
		return nil
	}

	switch op.Object[0].Key {
	case "drop":
		if op.UI != nil {
			o.markRemoved(missing[string(op.UI.Data)])
		}
	case "renameCollection":
		// dropTarget holds the UUID of the replaced target.
		v, err := bsonutil.FindValueByKey("dropTarget", &op.Object)
		if uuid, ok := v.(bson.Binary); err == nil && ok {
			o.markRemoved(missing[string(uuid.Data)])
		}
		// A selective restore of the old name: the backup has the collection, if
		// at all, under the new name, which isn't restored.
		if op.UI != nil {
			v, _ = bsonutil.FindValueByKey("to", &op.Object)
			if to, ok := v.(string); ok {
				restored, err := o.isNSRestored(to)
				if err != nil {
					return err
				}
				if !restored {
					o.markRemoved(missing[string(op.UI.Data)])
				}
			}
		}
	case "dropDatabase":
		// The oplog has a drop for each collection first. This doesn't rely on it.
		dbName, _, _ := strings.Cut(op.Namespace, ".")
		for _, mc := range missing {
			if collDB, _, _ := strings.Cut(mc.ns, "."); collDB == dbName {
				o.markRemoved(mc)
			}
		}
	}
	return nil
}

func (o *OplogRestore) markRemoved(mc *missingColl) {
	if mc == nil || mc.removed {
		return
	}
	mc.removed = true
	o.log.Info("%s (UUID %s) is removed at %v: skipped %d ops on it", mc.ns, mc.uuid, o.entryTS, mc.skipped)
}

// forgetRenamedColl drops the current namespace recorded for the collection
// that op renames. It's for ops before the rename, and later ops carry the new
// name. If the collection is renamed again, for example back to the old name,
// it would send every later op to a stale name first.
func (o *OplogRestore) forgetRenamedColl(op *db.Oplog) {
	if op.Operation != "c" || op.UI == nil || len(op.Object) == 0 || op.Object[0].Key != "renameCollection" {
		return
	}
	delete(o.uuidColls.renamed, string(op.UI.Data))
}

// renameSource returns the collection that applying a rename op renames, which
// applyOps finds by the op's UUID, or by the source name if no collection has
// the UUID. It's zero if there's neither. fromLive reports whether a collection
// has the op's source name. It must be called before the op is applied.
func (o *OplogRestore) renameSource(op *db.Oplog, from, to options.Namespace) (options.Namespace, bool, error) {
	if op.UI == nil {
		return from, true, nil
	}

	ctx := context.TODO()
	fromUUID, err := o.mdb.getUUIDForNS(ctx, from.DB+"."+from.Collection)
	if err != nil {
		return options.Namespace{}, false, errors.Wrap(err, "look up rename source")
	}
	fromLive := !fromUUID.IsZero()
	if bytes.Equal(fromUUID.Data, op.UI.Data) {
		return from, true, nil
	}

	toUUID, err := o.mdb.getUUIDForNS(ctx, to.DB+"."+to.Collection)
	if err != nil {
		return options.Namespace{}, false, errors.Wrap(err, "look up rename target")
	}
	if bytes.Equal(toUUID.Data, op.UI.Data) {
		o.log.Debug("%s.%s (UUID %s) is already renamed to %s.%s",
			from.DB, from.Collection, uuidString(op.UI.Data), to.DB, to.Collection)
		return to, fromLive, nil
	}

	name, err := o.mdb.collectionName(ctx, from.DB, *op.UI)
	if err != nil {
		return options.Namespace{}, false, errors.Wrap(err, "look up renamed collection by UUID")
	}
	if name != "" {
		return options.Namespace{DB: from.DB, Collection: name}, fromLive, nil
	}
	if fromLive {
		return from, true, nil
	}
	return options.Namespace{}, false, nil
}

// renameInCatalog moves the catalog's indexes from the collection that a rename
// renamed, src, as renameSource found it, to the target.
func (o *OplogRestore) renameInCatalog(from, to, src options.Namespace, fromLive bool) {
	if src != (options.Namespace{}) && src != to {
		o.indexCatalog.RenameCollection(src.DB, src.Collection, to.DB, to.Collection)
	}
	// Indexes under a source name that no collection has were built on the renamed
	// collection before the rename. The backup has them under the collection's
	// later name, or the collection is dropped later.
	if src != from && !fromLive {
		o.indexCatalog.DropCollection(from.DB, from.Collection)
	}
}

// dropsFromCatalog reports whether applying a drop op drops the collection that
// the catalog has under the op's name. applyOps drops by the op's UUID, so a
// drop of a collection that no longer exists leaves another one with the name.
func (o *OplogRestore) dropsFromCatalog(op *db.Oplog, dbName, collName string) (bool, error) {
	// The restore doesn't keep the UUIDs of some collections, such as time-series
	// buckets, so the op's UUID can't identify them.
	if op.UI == nil || o.noUUIDns.Has(dbName+"."+collName) {
		return true, nil
	}

	uuid, err := o.mdb.getUUIDForNS(context.TODO(), dbName+"."+collName)
	if err != nil {
		return false, errors.Wrap(err, "look up dropped collection")
	}
	if uuid.IsZero() || bytes.Equal(uuid.Data, op.UI.Data) {
		return true, nil
	}

	o.log.Debug("keeping indexes of %s.%s: the drop is of UUID %s, which no collection has",
		dbName, collName, uuidString(op.UI.Data))
	return false, nil
}

// MissingCollectionsErr returns an error if ops were skipped for a collection
// that the replayed oplog never removed. That collection still existed at the
// end of the replay, so the backup lacks its data. Call it after the last chunk
// and after HandleUncommittedTxn, which can skip ops too.
func (o *OplogRestore) MissingCollectionsErr() error {
	var first *missingColl
	for _, mc := range o.uuidColls.missing {
		if !mc.removed && (first == nil || mc.firstTS.Before(first.firstTS)) {
			first = mc
		}
	}
	if first == nil {
		return nil
	}

	return errors.Wrapf(first.err, "%s (UUID %s) doesn't exist and isn't dropped later in the oplog",
		first.ns, first.uuid)
}

// uuidString formats a UUID the way mongod logs it.
func uuidString(b []byte) string {
	h := hex.EncodeToString(b)
	if len(h) != 32 {
		return h
	}
	return h[:8] + "-" + h[8:12] + "-" + h[12:16] + "-" + h[16:20] + "-" + h[20:]
}
