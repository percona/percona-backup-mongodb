// Copyright (C) MongoDB, Inc. 2014-present.
// Portions Copyright © 2021 Percona, LLC.
//
// Licensed under the Apache License, Version 2.0 (the "License"); you may
// not use this file except in compliance with the License. You may obtain
// a copy of the License at http://www.apache.org/licenses/LICENSE-2.0

package oplog

import (
	"context"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"reflect"
	"slices"
	"strings"
	"sync/atomic"

	"github.com/mongodb/mongo-tools/common/bsonutil"
	"github.com/mongodb/mongo-tools/common/db"
	"github.com/mongodb/mongo-tools/common/dumprestore"
	"github.com/mongodb/mongo-tools/common/idx"
	"github.com/mongodb/mongo-tools/common/options"
	"github.com/mongodb/mongo-tools/common/txn"
	"github.com/mongodb/mongo-tools/mongorestore/ns"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"

	"github.com/percona/percona-backup-mongodb/pbm/log"
	"github.com/percona/percona-backup-mongodb/pbm/topo"

	"github.com/percona/percona-backup-mongodb/pbm/defs"
	"github.com/percona/percona-backup-mongodb/pbm/errors"
	pbmidx "github.com/percona/percona-backup-mongodb/pbm/idx"
	"github.com/percona/percona-backup-mongodb/pbm/restore/phys"
	"github.com/percona/percona-backup-mongodb/pbm/snapshot"
	"github.com/percona/percona-backup-mongodb/pbm/version"
)

type Record = db.Oplog

var excludeFromOplog = []string{
	"config.rangeDeletions",
	defs.DB + "." + defs.TmpUsersCollection,
	defs.DB + "." + defs.TmpRolesCollection,
}

var knownCommands = map[string]struct{}{
	"renameCollection": {},
	"dropDatabase":     {},
	"applyOps":         {},
	"dbCheck":          {},
	"create":           {},
	"convertToCapped":  {},
	"emptycapped":      {},
	"drop":             {},
	"createIndexes":    {},
	"deleteIndex":      {},
	"deleteIndexes":    {},
	"dropIndex":        {},
	"dropIndexes":      {},
	"collMod":          {},
	"startIndexBuild":  {},
	"abortIndexBuild":  {},
	"commitIndexBuild": {},
}

var selectedNSSupportedCommands = map[string]struct{}{
	"create":           {},
	"drop":             {},
	"createIndexes":    {},
	"deleteIndex":      {},
	"deleteIndexes":    {},
	"dropIndex":        {},
	"dropIndexes":      {},
	"collMod":          {},
	"commitIndexBuild": {},
}

var cloningNSSupportedCommands = map[string]struct{}{
	"create":           {},
	"drop":             {},
	"createIndexes":    {},
	"deleteIndex":      {},
	"deleteIndexes":    {},
	"dropIndex":        {},
	"dropIndexes":      {},
	"commitIndexBuild": {},
}

var dontPreserveUUID = []string{
	"admin.system.users",
	"admin.system.roles",
	"admin.system.keys",
	defs.ConfigDatabasesNS,
	defs.ConfigCollectionsNS,
	defs.ConfigChunksNS,
	"*.system.buckets.*", // timeseries
	"*.system.views",     // timeseries
}

// ConfigCollToKeep defines a list of collections in the `config`
// database that PBM will apply oplog events.
var configCollToKeep = []string{
	"chunks",
	"collections",
	"databases",
	"shards",
	"tags",
	"version",
}

const (
	settingsColl    = "settings"
	collectionsColl = "collections"
	chunksColl      = "chunks"
)

var settingsToSkip = []string{
	"balancer",
	"automerge",
}

var ErrNoCloningNamespace = errors.New("cloning namespace desn't exist")

// cloneNS has all data related to cloning namespace within oplog
type cloneNS struct {
	snapshot.CloneNS
	fromDB   string
	fromColl string
	toDB     string
	toColl   string
	toUUID   bson.Binary
}

func (c *cloneNS) SetNSPair(nsPair snapshot.CloneNS) {
	c.CloneNS = nsPair
	c.fromDB, c.fromColl = nsPair.SplitFromNS()
	c.toDB, c.toColl = nsPair.SplitToNS()
}

// mDBCl represents client interface for MongoDB logic used by OplogRestore
type mDBCl interface {
	getUUIDForNS(ctx context.Context, ns string) (bson.Binary, error)
	getChunkUUID(ctx context.Context, id bson.ObjectID) (bson.Binary, error)
	ensureCollExists(dbName string) error
	applyOps(entries []interface{}) error
	documentExists(ctx context.Context, ns string, id any) (bool, error)
	collectionName(ctx context.Context, dbName string, uuid bson.Binary) (string, error)
}

// OplogRestore is the oplog applyer
type OplogRestore struct {
	mdb               mDBCl
	ver               *db.Version
	backupType        defs.BackupType
	needIdxWorkaround bool
	startTS           bson.Timestamp
	endTS             bson.Timestamp
	indexCatalog      *pbmidx.Catalog
	excludeNS         *ns.Matcher
	includeNS         map[string]map[string]bool
	noUUIDns          *ns.Matcher
	catalogState      *selectiveCatalogState

	// dist txn prepare entities yet to be committed
	txnData map[string]Txn
	// the queue of last N committed transactions
	txnCommit *cqueue

	// The `T` part of the last applied op's Timestamp.
	// Keeping just `T` allows atomic use as we only care
	// if we've moved further in general. No need in
	// `I` precision.
	lastOpT uint32

	preserveUUID bool
	cnamespase   string

	unsafe bool

	cloneNS  cloneNS
	sessUUID string

	// See replay_by_uuid.go. missingColls holds, by UUID, the collections whose
	// document ops are skipped because no collection has the UUID. renamedColls
	// maps an op's namespace and UUID to the collection's current namespace, or
	// to "" if the restore doesn't include that namespace, until the collection
	// is renamed.
	// entryTS is the timestamp of the oplog entry being replayed, which ops
	// nested in an applyOps entry or a transaction don't have themselves.
	missingColls map[string]*missingColl
	renamedColls map[string]string
	entryTS      bson.Timestamp

	usersAndRoles bool
	log           log.LogEvent
	nodeInfo      *topo.NodeInfo
}

const saveLastDistTxns = 100

// NewOplogRestore creates an object for an oplog applying
func NewOplogRestore(
	m *mongo.Client,
	ic *pbmidx.Catalog,
	sv *version.MongoVersion,
	backupType defs.BackupType,
	nodeInfo *topo.NodeInfo,
	log log.LogEvent,
) (*OplogRestore, error) {
	matcher, err := ns.NewMatcher(append(snapshot.ExcludeFromRestore, excludeFromOplog...))
	if err != nil {
		return nil, errors.Wrap(err, "create matcher for the collections exclude")
	}
	noUUID, err := ns.NewMatcher(dontPreserveUUID)
	if err != nil {
		return nil, errors.Wrap(err, "create matcher for the collections exclude")
	}

	v := sv.Version
	if len(v) < 3 {
		for i := 3 - len(v); i > 0; i-- {
			v = append(v, 0)
		}
	}
	if ic == nil {
		ic = pbmidx.NewCatalog(sv)
	}
	ver := &db.Version{v[0], v[1], v[2]}
	return &OplogRestore{
		mdb:               newMDB(m),
		ver:               ver,
		backupType:        backupType,
		preserveUUID:      true,
		needIdxWorkaround: needsCreateIndexWorkaround(ver),
		indexCatalog:      ic,
		excludeNS:         matcher,
		noUUIDns:          noUUID,
		txnData:           make(map[string]Txn),
		txnCommit:         newCQueue(saveLastDistTxns),
		nodeInfo:          nodeInfo,
		log:               log,
	}, nil
}

func (o *OplogRestore) SetUnsafeMode(unsafe bool) {
	o.unsafe = unsafe
}

func (o *OplogRestore) SetSelectiveUsersAndRolesRestore(u bool) {
	o.usersAndRoles = u
}

// SetTimeframe sets boundaries for the replayed operations. All operations
// that happened before `start` and after `end` are going to be discarded.
// Zero `end` (bson.Timestamp{T:0}) means all chunks will be replayed
// utill the end (no tail trim).
func (o *OplogRestore) SetTimeframe(start, end bson.Timestamp) {
	o.startTS = start
	o.endTS = end
}

// Apply applys an oplog from a given source
func (o *OplogRestore) Apply(src io.ReadCloser) (bson.Timestamp, error) {
	bsonSource := db.NewDecodedBSONSource(db.NewBufferlessBSONSource(src))
	defer bsonSource.Close()

	var lts bson.Timestamp

	for {
		rawOplogEntry := bsonSource.LoadNext()
		if rawOplogEntry == nil {
			break
		}
		oe := db.Oplog{}
		err := bson.Unmarshal(rawOplogEntry, &oe)
		if err != nil {
			return lts, errors.Wrap(err, "reading oplog")
		}

		// skip if operation happened before the desired time frame
		if o.startTS.Compare(oe.Timestamp) == 1 {
			continue
		}

		// finish if operation happened after the desired time frame (oe.Timestamp > to)
		if o.endTS.T > 0 && oe.Timestamp.Compare(o.endTS) == 1 {
			return lts, nil
		}

		err = o.handleOp(oe)
		if err != nil {
			return lts, err
		}

		lts = oe.Timestamp
		// keeping track of last applied (observed) clusterTime
		atomic.StoreUint32(&o.lastOpT, oe.Timestamp.T)
	}

	return lts, bsonSource.Err()
}

func (o *OplogRestore) SetIncludeNS(nss []string) {
	if len(nss) == 0 {
		o.includeNS = nil
		return
	}

	dbs := make(map[string]map[string]bool)
	for _, ns := range nss {
		d, c, _ := strings.Cut(ns, ".")
		if d == "*" {
			d = ""
		}
		if c == "*" {
			c = ""
		}

		colls := dbs[d]
		if colls == nil {
			colls = make(map[string]bool)
		}
		colls[c] = true
		dbs[d] = colls
	}

	o.includeNS = dbs
}

// SetCloneNS sets all needed data for cloning namespace:
// collection names and target namespace UUID
func (o *OplogRestore) SetCloneNS(ctx context.Context, ns snapshot.CloneNS) error {
	if !ns.IsSpecified() {
		return nil
	}

	o.cloneNS.SetNSPair(ns)

	var err error
	o.cloneNS.toUUID, err = o.mdb.getUUIDForNS(ctx, o.cloneNS.ToNS)
	if err != nil {
		return errors.Wrap(err, "get to ns uuid")
	}
	if o.cloneNS.toUUID.IsZero() {
		return ErrNoCloningNamespace
	}

	return nil
}

// SetSessionsToExclude sets UUID for the config.system.sessions collection
// that needs to be excluded from when oplog is applied.
func (o *OplogRestore) SetSessionsToExclude(sessUUID string) {
	o.sessUUID = sessUUID
}

// isOpAllowed inspects whether op is allowed from config database point of view.
// It allows/disallows only specific collections for config database.
// It disallows balancer settings that would cause the balancer to work during PITR.
func isOpAllowed(oe *Record) bool {
	coll, ok := strings.CutPrefix(oe.Namespace, "config.")
	if !ok {
		return true // OK: not a "config" database. allow any ops
	}

	if slices.Contains(configCollToKeep, coll) {
		return true // OK: create/update/delete a doc
	}

	if coll == settingsColl {
		return isConfigSettingAllowed(oe)
	}

	if coll != "$cmd" || len(oe.Object) == 0 {
		return false // other collection is not allowed
	}

	op := oe.Object[0].Key
	if op == "applyOps" {
		return true // internal ops of applyOps are checked one by one later
	}
	if _, ok := selectedNSSupportedCommands[op]; ok {
		s, _ := oe.Object[0].Value.(string)
		return slices.Contains(dumprestore.ConfigCollectionsToKeep, s)
	}

	return false
}

// isConfigSettingAllowed filter out entries from config.settings collection
func isConfigSettingAllowed(oe *Record) bool {
	for _, e := range oe.Query {
		if e.Key != "_id" {
			continue
		}
		setting, _ := e.Value.(string)
		if slices.Contains(settingsToSkip, setting) {
			return false
		}
	}
	return true // allow setting from config.settings
}

// isRoutingDocExcluded checks if we need to exclude document from
// CSRS routing tables (collections and chunks).
// It excludes config.system.sessions related documents with specified
// UUID (sessUUID).
// In case whaen sessUUID is not specified, function can set sessUUID
// based on oplog entry (op:"i") for config.system.sessions doc.
func isRoutingDocExcluded(oe *Record, sessUUID *string) bool {
	if !isConfigCollectionsDocAllowed(oe, sessUUID) {
		return true
	}

	if !isConfigChunksDocAllowed(oe, *sessUUID) {
		return true
	}

	return false
}

// isConfigCollectionsDocAllowed returns true if config.collections entry has
// allowed document.
// Disallowed document has:
//   - namespace config.system.sessions,
//   - uuid specified with sessUUID parameter,
//   - when sessUUID is unspecified, function will try to update sessUUID
//     from the oplog entry, and in that case sessUUID will contain updated value.
//
// For disallowed document false will be returned.
func isConfigCollectionsDocAllowed(oe *Record, sessUUID *string) bool {
	coll, ok := strings.CutPrefix(oe.Namespace, "config.")
	if !ok {
		return true // no config db, just skip it
	}

	if coll != collectionsColl {
		return true
	}

	// entry is for config.collection
	for _, e := range oe.Object {
		if e.Key != "_id" {
			continue
		}
		id, _ := e.Value.(string)
		if id != defs.ConfigSystemSessionsNS {
			return true
		} else {
			break
		}
	}

	// try to update system.sessions from the oplog
	for _, e := range oe.Object {
		if e.Key != "uuid" {
			continue
		}

		oeUUID, ok := e.Value.(bson.Binary)
		if !ok {
			return true
		}
		uuid := hex.EncodeToString(oeUUID.Data)

		if len(*sessUUID) == 0 && oe.Operation == "i" {
			// uuid for config.system.sessions collection is created within oplog
			*sessUUID = uuid
			return false
		} else {
			return false
		}
	}

	return true
}

// isConfigChunksDocAllowed returns true if config.chunks entry has
// allowed document. Disallowed document has UUID of disallowed namespace
// specified with sessUUID parameter.
// For all other documents false will be returned.
func isConfigChunksDocAllowed(oe *Record, sessUUID string) bool {
	if len(sessUUID) == 0 {
		// uuid for config.system.sessions is not set, so just allow the entry
		return true
	}

	coll, ok := strings.CutPrefix(oe.Namespace, "config.")
	if !ok {
		return true // no config db, just skip it
	}

	if coll != chunksColl {
		return true
	}

	for _, e := range oe.Object {
		if e.Key != "uuid" {
			continue
		}

		oeUUID, ok := e.Value.(bson.Binary)
		if !ok {
			return true
		}
		uuid := hex.EncodeToString(oeUUID.Data)

		if uuid == sessUUID {
			return false
		} else {
			return true
		}
	}

	return true
}

// isSelective returns true if only entries for selected namespaces should be replayed
func (o *OplogRestore) isSelective() bool {
	return o.includeNS != nil && o.includeNS[""] == nil
}

// isSelectiveUserOrRoleOp returns true if selective replay is enabled, user/roles should be restored,
// and user/role operation relates to one of the included namespaces
func (o *OplogRestore) isSelectiveUserOrRoleOp(oe *Record) bool {
	if !o.usersAndRoles || !o.isSelective() {
		return false
	}

	if oe.Namespace != "admin.system.users" && oe.Namespace != "admin.system.roles" {
		return false
	}

	// there is either o._id (create/drop) or o2._id (update) in the form of <db>.name
	var object bson.D
	switch oe.Operation {
	case "i", "d":
		object = oe.Object
	case "u":
		object = oe.Query
	default:
		return false
	}

	for _, e := range object {
		if e.Key == "_id" {
			ns, _ := e.Value.(string)
			db, _, _ := strings.Cut(ns, ".")

			colls := o.includeNS[db]
			return colls != nil && colls[""]
		}
	}

	return false
}

// isOpSelected will return true if oplog entry passes selection criteria;
// For non-selective replay all entries will pass, otherwise only operations
// in included namespaces and allowed operation will be pass. There are
// exceptions to this rule such as user/rele related operations or
// operations in system collections at config server nodes that are required.
func (o *OplogRestore) isOpSelected(oe *Record) (bool, error) {
	if !o.isSelective() {
		return true, nil
	}

	if o.isSelectiveUserOrRoleOp(oe) {
		return true, nil
	}

	if o.isSelectiveConfigDatabaseOp(oe) || o.isSelectiveCollectionRoutingOp(oe) {
		return o.isCatalogOpSelected(oe)
	}

	d, c, _ := strings.Cut(oe.Namespace, ".")
	colls := o.includeNS[d]
	if colls[""] || colls[c] {
		return true, nil
	}

	if oe.Operation != "c" || c != "$cmd" {
		return false, nil
	}

	cmd := oe.Object[0].Key
	switch cmd {
	case "applyOps":
		return true, nil // internal ops of applyOps are checked one by one later
	case "commitTransaction", "abortTransaction":
		return true, nil // Transaction decisions have no user namespace.
	}
	if _, ok := selectedNSSupportedCommands[cmd]; ok {
		s, _ := oe.Object[0].Value.(string)
		return colls[s], nil
	}

	return false, nil
}

// isOpForCloning returns whether op needs to be processed or not in case of cloning NS.
// In case of non cloning use case, it's always true.
func (o *OplogRestore) isOpForCloning(oe *db.Oplog) bool {
	if !o.cloneNS.IsSpecified() {
		return true
	}

	// i, u, d ops for cloning ns
	if oe.Namespace == o.cloneNS.FromNS {
		return true
	}

	// filter out all other i, u, d ops
	if oe.Operation != "c" {
		return false
	}

	db, coll, _ := strings.Cut(oe.Namespace, ".")
	if coll != "$cmd" {
		return false
	}

	cmd := oe.Object[0].Key
	if cmd == "applyOps" {
		return true // internal ops of applyOps are checked one by one later
	}

	if db != o.cloneNS.fromDB {
		// it's command not relevant for db to clone from
		return false
	}

	if _, ok := cloningNSSupportedCommands[cmd]; ok {
		// check if command targets collection
		collForCmd, _ := oe.Object[0].Value.(string)
		if collForCmd == o.cloneNS.fromColl {
			return true
		}
	}

	return false
}

// isOpExcluded check if collection is excluded.
// Mostly refers PBM's control collections, but also some config and admin ones.
func (o *OplogRestore) isOpExcluded(oe *Record) bool {
	if o.excludeNS == nil {
		return false
	}
	db, coll, _ := strings.Cut(oe.Namespace, ".")
	if coll != "$cmd" {
		return o.excludeNS.Has(oe.Namespace)
	}

	cmd := oe.Object[0].Key
	if cmd == "applyOps" {
		return false // internal ops of applyOps are checked one by one later
	}
	if _, ok := selectedNSSupportedCommands[cmd]; ok {
		coll, _ = oe.Object[0].Value.(string)
		return o.excludeNS.Has(db + "." + coll)
	}
	// handle renameCollection and convertToCapped commands.
	// NOTE: convertToCapped is done by creating a temporary capped collection,
	//       inserting docs from the source collection to the collection,
	//       and renaming it to the source collection.
	if cmd == "renameCollection" {
		from, _ := oe.Object[0].Value.(string)
		if o.excludeNS.Has(from) {
			return true
		}
		to, _ := oe.Object[1].Value.(string)
		if o.excludeNS.Has(to) {
			return true
		}
	}

	return false
}

func (o *OplogRestore) LastOpTS() uint32 {
	return atomic.LoadUint32(&o.lastOpT)
}

func (o *OplogRestore) handleOp(oe db.Oplog) error {
	// skip if operation happened after the desired time frame (oe.Timestamp > o.lastTS)
	if o.endTS.T > 0 && oe.Timestamp.Compare(o.endTS) == 1 {
		return nil
	}

	// skip no-ops
	if oe.Operation == "n" {
		return nil
	}

	// Ops nested in an applyOps entry have no timestamp; they keep the entry's.
	if !oe.Timestamp.IsZero() {
		o.entryTS = oe.Timestamp
	}
	// Before the namespace filters: a selective restore must still see the drop
	// or rename.
	if err := o.markMissingCollRemoved(oe); err != nil {
		return err
	}
	o.forgetRenamedColl(&oe)

	if o.isOpExcluded(&oe) || !isOpAllowed(&oe) {
		return nil
	}

	// Select standalone catalog writes in handleNonTxnOp to avoid looking up chunk UUIDs twice.
	if o.isSelectiveCollectionRoutingOp(&oe) && oe.Operation != "c" {
		err := o.handleNonTxnOp(oe)
		if err != nil {
			return errors.Wrap(err, "applying an entry")
		}
		return nil
	}

	selected, err := o.isOpSelected(&oe)
	if err != nil {
		return errors.Wrapf(err, "select oplog entry %q on %s at %v", oe.Operation, oe.Namespace, oe.Timestamp)
	}

	if !selected || !o.isOpForCloning(&oe) || isRoutingDocExcluded(&oe, &o.sessUUID) {
		return nil
	}

	if oe.Operation == "c" && len(oe.Object) > 0 &&
		(oe.Object[0].Key == "startIndexBuild" || oe.Object[0].Key == "abortIndexBuild") {
		return nil
	}

	if err := o.setPreserveUUID(oe); err != nil {
		return err
	}

	meta, err := txn.NewMeta(oe)
	if err != nil {
		return errors.Wrap(err, "get op metadata")
	}

	if meta.IsTxn() {
		err = o.handleTxnOp(meta, oe)
		if err != nil {
			return errors.Wrap(err, "applying a transaction entry")
		}
	} else {
		err = o.handleNonTxnOp(oe)
		if err != nil {
			return errors.Wrap(err, "applying an entry")
		}
	}

	return nil
}

func (o *OplogRestore) setPreserveUUID(oe db.Oplog) error {
	// optimization - not to parse namespace if it remains the same
	if o.cnamespase != oe.Namespace {
		o.preserveUUID = true

		// if this is a create operation, the namespace would be
		// inside the object to create
		if oe.Operation == "c" {
			if len(oe.Object) == 0 {
				return errors.Errorf("empty object value for op: %v", oe)
			}
			if oe.Object[0].Key == "create" && o.noUUIDns.Has(oe.Namespace+"."+oe.Object[0].Value.(string)) {
				o.preserveUUID = false
			}
		}
		// don't preserve UUID for certain namespaces
		if o.noUUIDns.Has(oe.Namespace) {
			o.preserveUUID = false
		}

		o.cnamespase = oe.Namespace
	}

	return nil
}

func isTxnOps(op *db.Oplog) bool {
	for _, v := range op.Object {
		if v.Key == "applyOps" {
			return true
		}
	}

	return false
}

func isPartial(op *db.Oplog) bool {
	for _, v := range op.Object {
		if v.Key == "partialTxn" {
			return true
		}
	}

	return false
}

type Txn struct {
	Oplog    []db.Oplog
	meta     txn.Meta
	applyOps []db.Oplog
	allOps   bool
}

// handleTxnOp accumulates transaction's ops in a buffer and then applies
// it as non-txn ops when observes commit or just purge the buffer if the transaction
// aborted.
// Distributed transactions always consist of at least two ops - `prepare`
// (with txn ops) and `commitTransaction` or abortTransaction.
// Although commitTimestamp for the same txn on different shards always the same,
// the op with `commitTransaction` may have different `ts` (op timestamp). Fo example:
//
//	rs1: { "lsid" : { "id" : UUID("f7ad867d-f9a4-444c-bf5f-7185e7038d6e"), ... },
//			"o" : { "commitTransaction" : 1, "commitTimestamp" : Timestamp(1644410656, 6) },
//			"ts" : Timestamp(1644410656, 9), ... }
//	rs2: { "lsid" : { "id" : UUID("f7ad867d-f9a4-444c-bf5f-7185e7038d6e"), ... },
//			"o" : { "commitTransaction" : 1, "commitTimestamp" : Timestamp(1644410656, 6) },
//			"ts" : Timestamp(1644410656, 8), ... }
//
// Since we sync backup/restore across shards by `ts` (`opTime`), artifacts of such transaction
// would be visible on shard `rs2` and won't appear on `rs1` given the restore time is `(1644410656, 8)`.
//
// We treat distributed transactions as non-distributed - apply ops once
// a commit message for this txn is encountered. But store uncommitted dist txns
// so applier check in the end if any of them committed on other shards
// (and commit if so)
func (o *OplogRestore) handleTxnOp(meta txn.Meta, op db.Oplog) error {
	txnID := fmt.Sprintf("%s-%d", base64.RawStdEncoding.EncodeToString([]byte(op.LSID)), *op.TxnNumber)

	if isTxnOps(&op) {
		ops, err := txnInnerOps(&op)
		if err != nil {
			return err
		}

		t := o.txnData[txnID]
		t.meta = meta
		t.allOps = !isPartial(&op)
		t.Oplog = append(t.Oplog, op)
		t.applyOps = append(t.applyOps, ops...)
		o.txnData[txnID] = t
	}
	if meta.IsAbort() {
		delete(o.txnData, txnID)
		return nil
	}

	if !meta.IsCommit() {
		return nil
	}

	// The first op of the current chunk euquals to the last of the previous.
	// It's done to ensure no gaps in between chunks. Although and oplog ops are
	// idempotent, if the duplication gonna be a commit message of the distributed
	// txn, the second commit gonna fail since we're clearing committed tnxs out
	// of the buffer. So just skip if it is a commit duplication.
	lastc := o.txnCommit.last()
	if lastc != nil && txnID == lastc.ID {
		return nil
	}

	// if the "commit" contains no data, it's a distributed transaction and we
	// preserve it and communicate later to another shards so they can apply
	// prepared txn if its commit didn't get into the oplog time range
	if !meta.IsData() {
		var cts bson.Timestamp
		for _, v := range op.Object {
			if v.Key == "commitTimestamp" {
				cts = v.Value.(bson.Timestamp)
			}
		}

		o.txnCommit.push(phys.RestoreTxn{
			ID:    txnID,
			Ctime: cts,
			State: phys.TxnCommit,
		})
	}

	// commit transaction
	err := o.applyTxn(txnID)
	if err != nil {
		//nolint:errchkjson
		b, _ := json.MarshalIndent(op, "", " ")
		return errors.Wrapf(err, "apply txn: %s", b)
	}

	delete(o.txnData, txnID)

	return nil
}

type extractTxError struct {
	tag string
	msg string
}

func (e extractTxError) Error() string {
	return fmt.Sprintf("error extracting transaction ops: applyOps %s: %v", e.tag, e.msg)
}

func txnInnerOps(txnOp *db.Oplog) ([]db.Oplog, error) {
	doc := txnOp.Object
	rawAO, err := bsonutil.FindValueByKey("applyOps", &doc)
	if err != nil {
		return nil, extractTxError{"field", err.Error()}
	}

	ao, ok := rawAO.(bson.A)
	if !ok {
		return nil, extractTxError{"field", "not a BSON array"}
	}

	ops := make([]db.Oplog, len(ao))
	for i, v := range ao {
		opDoc, ok := v.(bson.D)
		if !ok {
			return nil, extractTxError{"op", "not a BSON document"}
		}
		op, err := bsonDocToOplog(opDoc)
		if err != nil {
			return nil, extractTxError{"op", err.Error()}
		}

		// The inner ops doesn't have these fields,
		// so we are assigning them from the parent transaction op
		op.Timestamp = txnOp.Timestamp
		op.Term = txnOp.Term

		ops[i] = *op
	}

	return ops, nil
}

type bsonConvertError struct {
	field string
	msg   string
}

func (e bsonConvertError) Error() string {
	return fmt.Sprintf("error converting bson.D to op: %s field: %s", e.field, e.msg)
}

func bsonDocToOplog(doc bson.D) (*db.Oplog, error) {
	op := db.Oplog{}

	for _, v := range doc {
		switch v.Key {
		case "op":
			s, ok := v.Value.(string)
			if !ok {
				return nil, bsonConvertError{"op field", "not a string"}
			}
			op.Operation = s
		case "ns":
			s, ok := v.Value.(string)
			if !ok {
				return nil, bsonConvertError{"ns field", "not a string"}
			}
			op.Namespace = s
		case "o":
			d, ok := v.Value.(bson.D)
			if !ok {
				return nil, bsonConvertError{"o field", "not a BSON Document"}
			}
			op.Object = d
		case "o2":
			d, ok := v.Value.(bson.D)
			if !ok {
				return nil, bsonConvertError{"o2 field", "not a BSON Document"}
			}
			op.Query = d
		case "ui":
			u, ok := v.Value.(bson.Binary)
			if !ok {
				return nil, bsonConvertError{"ui field", "not binary data"}
			}
			op.UI = &u
		}
	}

	return &op, nil
}

func (o *OplogRestore) applyTxn(id string) error {
	t, ok := o.txnData[id]
	if !ok {
		return nil
	}

	for _, op := range t.applyOps {
		err := o.handleNonTxnOp(op)
		if err != nil {
			return errors.Wrap(err, "applying transaction op")
		}
	}

	delete(o.txnData, id)
	return nil
}

//nolint:nonamedreturns
func (o *OplogRestore) TxnLeftovers() (uncommitted map[string]Txn, lastCommits []phys.RestoreTxn) {
	return o.txnData, o.txnCommit.s
}

//nolint:nonamedreturns
func (o *OplogRestore) HandleUncommittedTxn(
	commits map[string]bson.Timestamp,
) (partial, uncommitted []Txn, err error) {
	if len(o.txnData) == 0 {
		return nil, nil, nil
	}

	for id, t := range o.txnData {
		if _, ok := commits[id]; ok {
			if !t.allOps {
				partial = append(partial, t)
				continue
			}

			// Ops skipped in it are recorded under its commit time.
			o.entryTS = commits[id]
			err := o.applyTxn(id)
			if err != nil {
				return partial, uncommitted, errors.Wrapf(err, "applying uncommitted txn %s", id)
			}
			delete(o.txnData, id)
		}
	}

	for _, t := range o.txnData {
		uncommitted = append(uncommitted, t)
	}

	return partial, uncommitted, nil
}

func (o *OplogRestore) cloneEntry(op *db.Oplog) {
	if !o.cloneNS.IsSpecified() {
		return
	}

	// op: i, u, d
	if op.Namespace == o.cloneNS.FromNS {
		op.UI = nil
		op.Namespace = o.cloneNS.ToNS
		return
	}

	if op.Operation != "c" || len(op.Object) == 0 {
		return
	}

	dbName, _, _ := strings.Cut(op.Namespace, ".")
	if dbName != o.cloneNS.fromDB {
		return
	}

	cmdName := op.Object[0].Key
	if _, ok := cloningNSSupportedCommands[cmdName]; !ok {
		return
	}

	collName, _ := op.Object[0].Value.(string)
	if collName != o.cloneNS.fromColl {
		return
	}

	// op: create/drop
	op.Namespace = fmt.Sprintf("%s.$cmd", o.cloneNS.toDB)
	op.Object[0].Value = o.cloneNS.toColl
	op.UI = nil
	if cmdName == "create" {
		// MongoDB 8.3 create oplog entries may include physical local-catalog
		// metadata in o2. Do not carry source storage idents into the cloned
		// namespace; let MongoDB allocate fresh target metadata.
		op.Query = nil
	}
}

func (o *OplogRestore) handleNonTxnOp(op db.Oplog) error {
	// have to handle it here one more time because before the op gets thru
	// txnBuffer its namespace is `collection.$cmd` instead of the real one
	if o.isOpExcluded(&op) || !isOpAllowed(&op) {
		return nil
	}

	// Buffer chunk inserts before selection: their config.collections row may arrive later.
	if o.isSelectiveConfigChunkOp(&op) {
		buffered, err := o.catalogState.bufferPendingChunk(&op)
		if err != nil {
			return err
		}
		if buffered {
			return nil
		}
	}

	selected, err := o.isOpSelected(&op)
	if err != nil {
		return errors.Wrapf(err, "select oplog entry %q on %s at %v", op.Operation, op.Namespace, op.Timestamp)
	}

	catalogUUID := o.configCollectionWriteUUID(&op)
	if !selected {
		if catalogUUID != nil {
			o.catalogState.excludeUUID(catalogUUID)
		}
		return nil
	}

	if !o.isOpForCloning(&op) || isRoutingDocExcluded(&op, &o.sessUUID) {
		return nil
	}

	if err := o.setPreserveUUID(op); err != nil {
		return err
	}

	op, err = o.filterUUIDs(op)
	if err != nil {
		return errors.Wrap(err, "filtering UUIDs from oplog")
	}

	o.cloneEntry(&op)

	dbName, collName, _ := strings.Cut(op.Namespace, ".")
	var rename, renameFromLive bool
	var renameFrom, renameTo, renameSrc options.Namespace
	if op.Operation == "c" {
		if len(op.Object) == 0 {
			return errors.Errorf("empty object value for op: %v", op)
		}
		cmdName := op.Object[0].Key

		if _, ok := knownCommands[cmdName]; !ok {
			return errors.Errorf("unknown oplog command name %v: %v", cmdName, op)
		}

		switch cmdName {
		case "renameCollection":
			from := op.Object[0].Value.(string)
			to := op.Object[1].Value.(string)
			renameFrom.DB, renameFrom.Collection, _ = strings.Cut(from, ".")
			renameTo.DB, renameTo.Collection, _ = strings.Cut(to, ".")
			rename = true
			renameSrc, renameFromLive, err = o.renameSource(&op, renameFrom, renameTo)
			if err != nil {
				return err
			}

		case "commitIndexBuild":
			// commitIndexBuild was introduced in 4.4, one "commitIndexBuild" command can contain several
			// indexes, we need to convert the command to "createIndexes" command for each single index and apply
			collectionName, indexes := extractIndexDocumentFromCommitIndexBuilds(op)
			if indexes == nil {
				return errors.Errorf("failed to parse IndexDocument from commitIndexBuild in %s, %v", collectionName, op)
			}

			collName, ok := op.Object[0].Value.(string)
			if !ok {
				return errors.Errorf("could not parse collection name from op: %v", op)
			}

			o.indexCatalog.AddOplogIndexes(dbName, collName, indexes)
			return nil

		case "createIndexes":
			// server > 4.4 no longer supports applying createIndexes oplog,
			// we need to convert the oplog to createIndexes command and execute it
			collectionName, index := extractIndexDocumentFromCreateIndexes(op)
			if index.Key == nil {
				return errors.Errorf("failed to parse IndexDocument from createIndexes in %s, %v", collectionName, op)
			}

			collName, ok := op.Object[0].Value.(string)
			if !ok {
				return errors.Errorf("could not parse collection name from op: %v", op)
			}

			o.indexCatalog.AddOplogIndex(dbName, collName, index)
			return nil

		case "dropDatabase":
			o.indexCatalog.DropDatabase(dbName)

		case "drop":
			collName, ok := op.Object[0].Value.(string)
			if !ok {
				return errors.Errorf("could not parse collection name from op: %v", op)
			}
			drops, err := o.dropsFromCatalog(&op, dbName, collName)
			if err != nil {
				return err
			}
			if drops {
				o.indexCatalog.DropCollection(dbName, collName)
			}

		case "applyOps":
			rawOps, ok := op.Object[0].Value.(bson.A)
			if !ok {
				return errors.Errorf("unknown format for applyOps: %#v", op.Object)
			}

			for _, rawOp := range rawOps {
				bytesOp, err := bson.Marshal(rawOp)
				if err != nil {
					return errors.Wrapf(err, "could not marshal applyOps operation: %v", rawOp)
				}
				var nestedOp db.Oplog
				err = bson.Unmarshal(bytesOp, &nestedOp)
				if err != nil {
					return errors.Wrapf(err, "could not unmarshal applyOps command: %v", rawOp)
				}

				err = o.handleOp(nestedOp)
				if err != nil {
					return errors.Wrap(err, "error applying nested op from applyOps")
				}
			}

			return nil

		case "deleteIndex", "deleteIndexes", "dropIndex", "dropIndexes":
			collName, ok := op.Object[0].Value.(string)
			if !ok {
				return errors.Errorf("could not parse collection name from op: %v", op)
			}
			_ = o.indexCatalog.DeleteIndexes(dbName, collName, op.Object)
			if o.backupType == defs.LogicalBackup {
				// for logical backup index still doesn't exist
				return nil
			}
			// for physical backup index will be dropped

		case "collMod":
			if o.ver.GTE(db.Version{4, 1, 11}) {
				bsonutil.RemoveKey("noPadding", &op.Object)
				bsonutil.RemoveKey("usePowerOf2Sizes", &op.Object)
			}

			indexModValue, err := bsonutil.FindValueByKey("index", &op.Object)
			if err != nil {
				break
			}
			collName, ok := op.Object[0].Value.(string)
			if !ok {
				return errors.Errorf("could not parse collection name from op: %v", op)
			}
			if err := o.indexCatalog.CollMod(dbName, collName, indexModValue); err != nil {
				if o.backupType == defs.PhysicalBackup &&
					strings.Contains(err.Error(), "cannot find index in indexCatalog for collMod") {
					// For physical backup, missing index means that it already exists on the node.
					// The command keeps its index modifier, so it's applied on the node.
					break
				}

				return err
			}

			// The index modification is done on the index catalog,
			// so it's stripped from the command.
			bsonutil.RemoveKey("index", &op.Object)
			// Don't apply the collMod if the only modification was for an index.
			if len(op.Object) == 1 {
				return nil
			}
		case "create":
			collName, ok := op.Object[0].Value.(string)
			if !ok {
				return errors.Errorf("could not parse collection name from op: %v", op)
			}
			o.indexCatalog.DropCollection(dbName, collName)

			collation, err := bsonutil.FindSubdocumentByKey("collation", &op.Object)
			if err != nil {
				o.indexCatalog.SetCollation(dbName, collName, true)
			}
			localeValue, _ := bsonutil.FindValueByKey("locale", &collation)
			if localeValue == "simple" {
				o.indexCatalog.SetCollation(dbName, collName, true)
			}

			// MongoDB 8.3 create oplog entries may include physical local-catalog
			// metadata in o2, such as storage idents. Keep logical data in o and ui
			// and let MongoDB allocate its own physical metadata.
			op.Query = nil
		}
	} else if op.Operation == "i" && collName == "system.views" {
		// PBM-921: ensure the collection exists before "creating" views or timeseries
		err := o.mdb.ensureCollExists(dbName)
		if err != nil {
			return err
		}

	}

	if o.resolveKnownColl(&op) {
		return nil
	}

	err = o.mdb.applyOps([]interface{}{op})
	if err != nil {
		// TTL can delete a bucket during the dump, leaving updates without their pre-image.
		// MongoDB 8.0 applyOps defaults to upserting missing documents; a bucket delta can
		// then fail with 6781400 (missing control). MongoDB 8.3 disables forced upserts:
		// the missing document produces UpdateOperationFailed (218), which applyOps logs
		// server-side but reports to the driver as a generic UnknownError.
		// Check bucket/collection existence instead of matching version-specific errors.
		missing, lookupErr := o.isMissingBucketUpdate(op)
		if lookupErr != nil {
			return lookupErr
		}
		if missing {
			o.log.Debug("skipping update to missing time-series bucket in %s matching %v at %v: %v",
				op.Namespace, op.Query, op.Timestamp, err)
			return nil
		}

		// https://jira.percona.com/browse/PBM-818
		if o.unsafe && op.Namespace == "config.chunks" {
			if mongo.IsDuplicateKeyError(err) {
				return nil
			}
		}

		opb, errm := json.Marshal(op)
		err = errors.Wrapf(err, "op: %s | merr %v", opb, errm)

		done, lookupErr := o.handleFailedDocOp(op, err)
		if lookupErr != nil {
			return lookupErr
		}
		if done {
			return nil
		}

		return err
	}

	if rename {
		o.renameInCatalog(renameFrom, renameTo, renameSrc, renameFromLive)
	}

	if catalogUUID != nil {
		// The collection's catalog row is now in place. Replay its pending chunks.
		return o.catalogState.selectUUID(catalogUUID, o.handleNonTxnOp)
	}

	return nil
}

// isMissingBucketUpdate reports whether a legacy bucket delta targets a missing
// document in an existing collection. Used after replay fails, it checks state
// rather than the error cause. Lookup failures are returned to the caller.
func (o *OplogRestore) isMissingBucketUpdate(op db.Oplog) (bool, error) {
	id, ok := bucketDeltaID(op)
	if !ok {
		return false, nil
	}
	exists, err := o.mdb.documentExists(context.TODO(), op.Namespace, id)
	if err != nil {
		return false, errors.Wrapf(err, "check time-series bucket %s/%v", op.Namespace, id)
	}
	if exists {
		return false, nil
	}
	// A find on an absent collection also returns no documents. Do not hide that failure.
	uuid, err := o.mdb.getUUIDForNS(context.TODO(), op.Namespace)
	if err != nil {
		return false, errors.Wrapf(err, "check time-series bucket collection %s", op.Namespace)
	}
	return !uuid.IsZero(), nil
}

// bucketDeltaID extracts the target _id from a $v:2 delta update to a legacy
// time-series bucket namespace. It returns false for other operations or when
// the required delta-update fields are missing or have unexpected types.
func bucketDeltaID(op db.Oplog) (any, bool) {
	if op.Operation != "u" {
		return nil, false
	}
	_, collName, _ := strings.Cut(op.Namespace, ".")
	if !strings.HasPrefix(collName, "system.buckets.") {
		return nil, false
	}
	v, err := bsonutil.FindIntByKey("$v", &op.Object)
	if err != nil || v != 2 {
		return nil, false
	}
	if _, err := bsonutil.FindSubdocumentByKey("diff", &op.Object); err != nil {
		return nil, false
	}
	id, err := bsonutil.FindValueByKey("_id", &op.Query)
	return id, err == nil && id != nil
}

type cqueue struct {
	s []phys.RestoreTxn
	c int
}

func newCQueue(capacity int) *cqueue {
	return &cqueue{s: make([]phys.RestoreTxn, 0, capacity), c: capacity}
}

func (c *cqueue) push(v phys.RestoreTxn) {
	if len(c.s) == c.c {
		c.s = c.s[1:]
	}

	c.s = append(c.s, v)
}

func (c *cqueue) last() *phys.RestoreTxn {
	if len(c.s) == 0 {
		return nil
	}

	return &c.s[len(c.s)-1]
}

// extractIndexDocumentFromCommitIndexBuilds extracts the index specs out of
// "createIndexes" oplog entry and convert to IndexDocument
// returns collection name and index spec
func extractIndexDocumentFromCreateIndexes(op db.Oplog) (string, *idx.IndexDocument) {
	collectionName := ""
	indexDocument := &idx.IndexDocument{Options: bson.M{}}
	for _, elem := range op.Object {
		switch elem.Key {
		case "createIndexes":
			collectionName = elem.Value.(string)
		case "key":
			indexDocument.Key = elem.Value.(bson.D)
		case "partialFilterExpression":
			v := elem.Value.(bson.D)
			indexDocument.PartialFilterExpression = &v
		default:
			indexDocument.Options[elem.Key] = elem.Value
		}
	}

	return collectionName, indexDocument
}

// extractIndexDocumentFromCommitIndexBuilds extracts the index specs out of  "commitIndexBuild" oplog entry and convert to IndexDocument
// returns collection name and index specs
//
//nolint:lll
func extractIndexDocumentFromCommitIndexBuilds(op db.Oplog) (string, []*idx.IndexDocument) {
	collectionName := ""
	for _, elem := range op.Object {
		if elem.Key == "commitIndexBuild" {
			collectionName = elem.Value.(string)
		}
	}
	// We need second iteration to split the indexes into single createIndex command
	for _, elem := range op.Object {
		if elem.Key == "indexes" {
			indexes := elem.Value.(bson.A)
			indexDocuments := make([]*idx.IndexDocument, len(indexes))
			for i, index := range indexes {
				var indexSpec idx.IndexDocument
				indexSpec.Options = bson.M{}
				for _, elem := range index.(bson.D) {
					switch elem.Key {
					case "key":
						indexSpec.Key = elem.Value.(bson.D)
					case "partialFilterExpression":
						v := elem.Value.(bson.D)
						indexSpec.PartialFilterExpression = &v
					default:
						indexSpec.Options[elem.Key] = elem.Value
					}
				}
				indexDocuments[i] = &indexSpec
			}

			return collectionName, indexDocuments
		}
	}

	return collectionName, nil
}

// filterUUIDs removes 'ui' entries from ops, including nested applyOps ops.
// It also modifies ops that rely on 'ui'.
func (o *OplogRestore) filterUUIDs(op db.Oplog) (db.Oplog, error) {
	// Remove UUIDs from oplog entries
	if !o.preserveUUID {
		op.UI = nil

		// The createIndexes oplog command requires 'ui' for some server versions, so
		// in that case we fall back to an old-style system.indexes insert.
		if op.Operation == "c" && op.Object[0].Key == "createIndexes" && o.needIdxWorkaround {
			return convertCreateIndexToIndexInsert(op)
		}
	}

	// Check for and filter nested applyOps ops
	if op.Operation == "c" && isApplyOpsCmd(op.Object) {
		filtered, err := o.newFilteredApplyOps(op.Object)
		if err != nil {
			return db.Oplog{}, err
		}
		op.Object = filtered
	}

	return op, nil
}

// newFilteredApplyOps iterates over nested ops in an applyOps document and
// returns a new applyOps document that omits the 'ui' field from nested ops.
func (o *OplogRestore) newFilteredApplyOps(cmd bson.D) (bson.D, error) {
	ops, err := unwrapNestedApplyOps(cmd)
	if err != nil {
		return nil, err
	}

	filtered := make([]db.Oplog, len(ops))
	for i, v := range ops {
		filtered[i], err = o.filterUUIDs(v)
		if err != nil {
			return nil, err
		}
	}

	doc, err := wrapNestedApplyOps(filtered)
	if err != nil {
		return nil, err
	}

	return doc, nil
}

// server versions 3.6.0-3.6.8 and 4.0.0-4.0.2 require a 'ui' field
// in the createIndexes command.
// could be panic if `sv` is nil, but it's ok, good to catch it earlier
func needsCreateIndexWorkaround(sv *db.Version) bool {
	return (sv.GTE(db.Version{3, 6, 0}) && sv.LTE(db.Version{3, 6, 8})) ||
		(sv.GTE(db.Version{4, 0, 0}) && sv.LTE(db.Version{4, 0, 2}))
}

// convertCreateIndexToIndexInsert converts from new-style create indexes
// command to old style special index insert.
func convertCreateIndexToIndexInsert(op db.Oplog) (db.Oplog, error) {
	dbName := op.Namespace
	if i := strings.Index(dbName, "."); i > -1 {
		dbName = dbName[:i]
	}

	cmdValue := op.Object[0].Value
	collName, ok := cmdValue.(string)
	if !ok {
		return db.Oplog{}, errors.New("unknown format for createIndexes")
	}

	indexSpec := op.Object[1:]
	if len(indexSpec) < 3 {
		return db.Oplog{}, errors.New("unknown format for createIndexes, index spec " +
			"must have at least \"v\", \"key\", and \"name\" fields")
	}

	// createIndexes does not include the "ns" field but index inserts
	// do. Add it as the third field, after "v", "key", and "name".
	ns := bson.D{{"ns", fmt.Sprintf("%s.%s", dbName, collName)}}
	indexSpec = append(indexSpec[:3], append(ns, indexSpec[3:]...)...)
	op.Object = indexSpec
	op.Namespace = fmt.Sprintf("%s.system.indexes", dbName)
	op.Operation = "i"

	return op, nil
}

// isApplyOpsCmd returns true if a document seems to be an applyOps command.
func isApplyOpsCmd(cmd bson.D) bool {
	for _, v := range cmd {
		if v.Key == "applyOps" {
			return true
		}
	}
	return false
}

// nestedApplyOps models an applyOps command document
type nestedApplyOps struct {
	ApplyOps []db.Oplog `bson:"applyOps"`
}

// unwrapNestedApplyOps converts a bson.D to a typed data structure.
// Unfortunately, we're forced to convert by marshaling to bytes and
// unmarshalling.
func unwrapNestedApplyOps(doc bson.D) ([]db.Oplog, error) {
	// Doc to bytes
	bs, err := bson.Marshal(doc)
	if err != nil {
		return nil, errors.Wrap(err, "remarshal nested applyOps")
	}

	// Bytes to typed data
	var cmd nestedApplyOps
	err = bson.Unmarshal(bs, &cmd)
	if err != nil {
		return nil, errors.Wrap(err, "unwrap nested applyOps")
	}

	return cmd.ApplyOps, nil
}

// wrapNestedApplyOps converts a typed data structure to a bson.D.
// Unfortunately, we're forced to convert by marshaling to bytes and
// unmarshalling.
func wrapNestedApplyOps(ops []db.Oplog) (bson.D, error) {
	cmd := &nestedApplyOps{ApplyOps: ops}

	// Typed data to bytes
	raw, err := bson.Marshal(cmd)
	if err != nil {
		return nil, errors.Wrap(err, "rewrap nested applyOps op")
	}

	// Bytes to doc
	var doc bson.D
	err = bson.Unmarshal(raw, &doc)
	if err != nil {
		return nil, errors.Wrap(err, "reunmarshal nested applyOps op")
	}

	return doc, nil
}

// isTruthy returns true for values the server will interpret as "true".
// True values include {}, [], "", true, and any numbers != 0
func isTruthy(val interface{}) bool {
	if val == nil {
		return false
	}
	if val == (bson.Undefined{}) {
		return false
	}

	v := reflect.ValueOf(val)
	switch v.Kind() {
	case reflect.Map, reflect.Slice, reflect.Array, reflect.String, reflect.Struct:
		return true
	default:
		z := reflect.Zero(v.Type())
		return v.Interface() != z.Interface()
	}
}

// isFalsy returns true for values the server will interpret as "false".
// False values include numbers == 0, false, and nil
func isFalsy(val interface{}) bool {
	return !isTruthy(val)
}
