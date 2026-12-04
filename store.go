package mongofake

import (
	"fmt"
	"reflect"
	"slices"
	"sort"
	"strings"
	"sync"

	"go.mongodb.org/mongo-driver/v2/bson"
)

// cmdError is a server-side error that is sent back as a command or write error.
type cmdError struct {
	Code int32
	Name string
	Msg  string
}

func (e *cmdError) Error() string { return e.Msg }

func errf(code int32, name, format string, a ...any) *cmdError {
	return &cmdError{Code: code, Name: name, Msg: fmt.Sprintf(format, a...)}
}

func badValue(format string, a ...any) error     { return errf(2, "BadValue", format, a...) }
func typeMismatch(format string, a ...any) error { return errf(14, "TypeMismatch", format, a...) }

// unsupported marks MongoDB features this fake does not implement, so tests fail loudly.
func unsupported(what string) error {
	return errf(115, "CommandNotSupported", "mongofake: %s is not supported", what)
}

type collection struct {
	docs []bson.D
}

type cursor struct {
	ns   string
	docs []bson.D
}

type databases map[string]map[string]*collection

// store holds all databases. Stored documents are never modified in place, only replaced.
type store struct {
	mu         sync.Mutex
	dbs        databases
	cursors    map[int64]*cursor
	lastCursor int64
	snapshots  map[string]databases
}

func newStore() *store {
	return &store{dbs: databases{}, cursors: map[int64]*cursor{}, snapshots: map[string]databases{}}
}

// coll returns a collection, optionally creating it; a missing one yields an empty collection.
func (s *store) coll(db, name string, create bool) *collection {
	if c, ok := s.dbs[db][name]; ok {
		return c
	}
	c := &collection{}
	if create {
		if s.dbs[db] == nil {
			s.dbs[db] = map[string]*collection{}
		}
		s.dbs[db][name] = c
	}
	return c
}

// snapshot copies the collection layout; documents are shared because they are immutable.
func (s *store) snapshot() databases {
	out := databases{}
	for db, colls := range s.dbs {
		out[db] = map[string]*collection{}
		for name, c := range colls {
			out[db][name] = &collection{docs: slices.Clone(c.docs)}
		}
	}
	return out
}

// args gives typed access to the fields of a command or statement document.
type args bson.D

func (a args) get(key string) any {
	v, _ := field(bson.D(a), key)
	return v
}

func (a args) str(key string) string {
	s, _ := a.get(key).(string)
	return s
}

func (a args) int(key string) int64 {
	n, _ := toInt(a.get(key))
	return n
}

func (a args) bool(key string) bool { return truthy(a.get(key)) }

func (a args) doc(key string) bson.D {
	d, _ := a.get(key).(bson.D)
	return d
}

func (a args) arr(key string) bson.A {
	arr, _ := a.get(key).(bson.A)
	return arr
}

type handler func(s *store, db string, a args) (bson.D, error)

var handlers map[string]handler

func init() {
	ok := func(*store, string, args) (bson.D, error) { return bson.D{}, nil }
	handlers = map[string]handler{
		"find":              (*store).find,
		"getMore":           (*store).getMore,
		"killCursors":       (*store).killCursors,
		"aggregate":         (*store).aggregate,
		"count":             (*store).count,
		"distinct":          (*store).distinct,
		"insert":            (*store).insert,
		"update":            (*store).update,
		"delete":            (*store).delete,
		"findAndModify":     (*store).findAndModify,
		"listCollections":   (*store).listCollections,
		"listDatabases":     (*store).listDatabases,
		"create":            (*store).create,
		"drop":              (*store).drop,
		"dropDatabase":      (*store).dropDatabase,
		"createIndexes":     (*store).createIndexes,
		"commitTransaction": (*store).commitTransaction,
		"abortTransaction":  (*store).abortTransaction,
		"ping":              ok,
		"endSessions":       ok,
		"hello": func(*store, string, args) (bson.D, error) {
			return bson.D{{Key: "isWritablePrimary", Value: true}, {Key: "maxWireVersion", Value: serverDescription.WireVersion.Max}}, nil
		},
	}
}

// run executes one command and returns the reply document, including error replies.
func (s *store) run(cmd bson.D) bson.D {
	s.mu.Lock()
	defer s.mu.Unlock()

	reply, err := s.dispatch(cmd)
	if err == nil {
		return append(reply, bson.E{Key: "ok", Value: 1.0})
	}
	ce, isCmdError := err.(*cmdError)
	if !isCmdError {
		ce = errf(1, "InternalError", "%v", err)
	}
	return bson.D{
		{Key: "ok", Value: 0.0},
		{Key: "errmsg", Value: ce.Msg},
		{Key: "code", Value: ce.Code},
		{Key: "codeName", Value: ce.Name},
	}
}

func (s *store) dispatch(cmd bson.D) (bson.D, error) {
	if len(cmd) == 0 {
		return nil, badValue("empty command")
	}
	h, ok := handlers[cmd[0].Key]
	if !ok {
		return nil, errf(59, "CommandNotFound", "no such command: '%s'", cmd[0].Key)
	}
	a := args(cmd)
	if a.bool("startTransaction") {
		s.snapshots[sessionKey(a)] = s.snapshot()
	}
	return h(s, a.str("$db"), a)
}

func sessionKey(a args) string {
	id := args(a.doc("lsid")).get("id")
	if bin, ok := id.(bson.Binary); ok {
		return string(bin.Data)
	}
	return fmt.Sprint(id)
}

// commitTransaction keeps the writes made since the transaction started.
func (s *store) commitTransaction(_ string, a args) (bson.D, error) {
	delete(s.snapshots, sessionKey(a))
	return bson.D{}, nil
}

// abortTransaction restores the state from the start of the transaction; there is no isolation.
func (s *store) abortTransaction(_ string, a args) (bson.D, error) {
	key := sessionKey(a)
	if snap, ok := s.snapshots[key]; ok {
		s.dbs = snap
		delete(s.snapshots, key)
	}
	return bson.D{}, nil
}

// toArray converts documents to a BSON array, which is never encoded as null.
func toArray(docs []bson.D) bson.A {
	out := make(bson.A, len(docs))
	for i, doc := range docs {
		out[i] = doc
	}
	return out
}

// cursorReply returns the first batch and keeps the remainder for getMore.
func (s *store) cursorReply(ns string, docs []bson.D, batchSize int64, single bool) bson.D {
	var id int64
	first := docs
	if batchSize > 0 && batchSize < int64(len(docs)) {
		first = docs[:batchSize]
		if !single {
			s.lastCursor++
			id = s.lastCursor
			s.cursors[id] = &cursor{ns: ns, docs: docs[batchSize:]}
		}
	}
	return bson.D{{Key: "cursor", Value: bson.D{
		{Key: "firstBatch", Value: toArray(first)},
		{Key: "id", Value: id},
		{Key: "ns", Value: ns},
	}}}
}

func (s *store) find(db string, a args) (bson.D, error) {
	name := a.str("find")
	limit := a.int("limit")
	docs, err := selectDocs(s.coll(db, name, false).docs, a.doc("filter"), a.doc("sort"), a.int("skip"), max(limit, -limit))
	if err != nil {
		return nil, err
	}
	if docs, err = projectDocs(docs, a.doc("projection")); err != nil {
		return nil, err
	}
	return s.cursorReply(db+"."+name, docs, a.int("batchSize"), a.bool("singleBatch") || limit < 0), nil
}

func (s *store) getMore(_ string, a args) (bson.D, error) {
	id := a.int("getMore")
	cur, ok := s.cursors[id]
	if !ok {
		return nil, errf(43, "CursorNotFound", "cursor id %d not found", id)
	}
	next := cur.docs
	if n := a.int("batchSize"); n > 0 && n < int64(len(next)) {
		next, cur.docs = next[:n], next[n:]
	} else {
		delete(s.cursors, id)
		id = 0
	}
	return bson.D{{Key: "cursor", Value: bson.D{
		{Key: "nextBatch", Value: toArray(next)},
		{Key: "id", Value: id},
		{Key: "ns", Value: cur.ns},
	}}}, nil
}

func (s *store) killCursors(_ string, a args) (bson.D, error) {
	killed, notFound := bson.A{}, bson.A{}
	for _, v := range a.arr("cursors") {
		id, _ := toInt(v)
		if _, ok := s.cursors[id]; ok {
			delete(s.cursors, id)
			killed = append(killed, id)
		} else {
			notFound = append(notFound, id)
		}
	}
	return bson.D{
		{Key: "cursorsKilled", Value: killed},
		{Key: "cursorsNotFound", Value: notFound},
		{Key: "cursorsAlive", Value: bson.A{}},
		{Key: "cursorsUnknown", Value: bson.A{}},
	}, nil
}

func (s *store) count(db string, a args) (bson.D, error) {
	docs, err := selectDocs(s.coll(db, a.str("count"), false).docs, a.doc("query"), nil, a.int("skip"), a.int("limit"))
	if err != nil {
		return nil, err
	}
	return bson.D{{Key: "n", Value: int32(len(docs))}}, nil
}

func (s *store) distinct(db string, a args) (bson.D, error) {
	docs, err := filterDocs(s.coll(db, a.str("distinct"), false).docs, a.doc("query"))
	if err != nil {
		return nil, err
	}
	path := splitPath(a.str("key"))
	values := bson.A{}
	for _, doc := range docs {
		for _, v := range lookup(doc, path) {
			items, isArray := v.(bson.A)
			if !isArray {
				items = bson.A{v}
			}
			for _, item := range items {
				if !containsValue(values, item) {
					values = append(values, item)
				}
			}
		}
	}
	return bson.D{{Key: "values", Value: values}}, nil
}

// statements runs fn for each statement of a write command and collects failures as
// write errors. Like the server it stops at the first failure unless ordered is false.
func statements(a args, key string, fn func(i int, stmt args) error) (bson.A, error) {
	ordered := a.get("ordered") == nil || a.bool("ordered")
	var writeErrors bson.A
	for i, v := range a.arr(key) {
		stmt, ok := v.(bson.D)
		if !ok {
			return nil, badValue("%s entries must be documents", key)
		}
		err := fn(i, args(stmt))
		if err == nil {
			continue
		}
		ce, isCmdError := err.(*cmdError)
		if !isCmdError {
			return nil, err
		}
		writeErrors = append(writeErrors, bson.D{
			{Key: "index", Value: int32(i)},
			{Key: "code", Value: ce.Code},
			{Key: "errmsg", Value: ce.Msg},
		})
		if ordered {
			break
		}
	}
	return writeErrors, nil
}

// writeReply builds the reply of a write command, adding writeErrors only when present.
func writeReply(reply bson.D, writeErrors bson.A) bson.D {
	if len(writeErrors) > 0 {
		reply = append(reply, bson.E{Key: "writeErrors", Value: writeErrors})
	}
	return reply
}

// add stores doc, enforcing the uniqueness of _id.
func (c *collection) add(ns string, doc bson.D) error {
	id := doc[0].Value
	for _, existing := range c.docs {
		if compare(existing[0].Value, id) == 0 {
			return errf(11000, "DuplicateKey", "E11000 duplicate key error collection: %s index: _id_ dup key: { _id: %v }", ns, id)
		}
	}
	c.docs = append(c.docs, doc)
	return nil
}

// indexes returns the positions of the documents matching filter, in sort order if given.
func (c *collection) indexes(filter, sortSpec bson.D) ([]int, error) {
	var out []int
	for i, doc := range c.docs {
		ok, err := match(doc, filter)
		if err != nil {
			return nil, err
		}
		if ok {
			out = append(out, i)
		}
	}
	keys, err := parseSort(sortSpec)
	if err != nil || len(keys) == 0 {
		return out, err
	}
	slices.SortStableFunc(out, func(i, j int) int { return compareBy(keys, c.docs[i], c.docs[j]) })
	return out, nil
}

// remove deletes the documents at the given positions.
func (c *collection) remove(positions []int) {
	drop := make(map[int]bool, len(positions))
	for _, i := range positions {
		drop[i] = true
	}
	kept := make([]bson.D, 0, len(c.docs))
	for i, doc := range c.docs {
		if !drop[i] {
			kept = append(kept, doc)
		}
	}
	c.docs = kept
}

// modify applies an update to the document at position i and reports whether it changed.
func (c *collection) modify(i int, update any) (bool, error) {
	old := c.docs[i]
	doc, err := applyUpdate(old, update, false)
	if err != nil {
		return false, err
	}
	if len(doc) == 0 || doc[0].Key != "_id" {
		doc = ensureID(doc)
	}
	if !reflect.DeepEqual(doc[0].Value, old[0].Value) {
		return false, errf(66, "ImmutableField", "the (immutable) field '_id' was found to have been altered")
	}
	if reflect.DeepEqual(doc, old) {
		return false, nil
	}
	c.docs[i] = doc
	return true, nil
}

// upsert inserts the document built from the equality fields of filter and the update.
func (c *collection) upsert(ns string, filter bson.D, update any) (bson.D, error) {
	seed := bson.D{}
	for _, e := range filter {
		value := e.Value
		if strings.HasPrefix(e.Key, "$") {
			continue
		}
		if isOperatorDoc(value) {
			eq, has := field(value.(bson.D), "$eq")
			if !has {
				continue
			}
			value = eq
		}
		var err error
		if seed, err = mutateField(seed, e.Key, setTo(clone(value))); err != nil {
			return nil, err
		}
	}
	doc, err := applyUpdate(seed, update, true)
	if err != nil {
		return nil, err
	}
	doc = ensureID(doc)
	return doc, c.add(ns, doc)
}

func (s *store) insert(db string, a args) (bson.D, error) {
	name := a.str("insert")
	c := s.coll(db, name, true)
	n := int32(0)
	writeErrors, err := statements(a, "documents", func(_ int, doc args) error {
		if err := c.add(db+"."+name, ensureID(bson.D(doc))); err != nil {
			return err
		}
		n++
		return nil
	})
	if err != nil {
		return nil, err
	}
	return writeReply(bson.D{{Key: "n", Value: n}}, writeErrors), nil
}

func (s *store) update(db string, a args) (bson.D, error) {
	name := a.str("update")
	c := s.coll(db, name, true)
	var matched, modified int32
	upserted := bson.A{}
	writeErrors, err := statements(a, "updates", func(i int, stmt args) error {
		if stmt.get("arrayFilters") != nil {
			return unsupported("arrayFilters")
		}
		positions, err := c.indexes(stmt.doc("q"), stmt.doc("sort"))
		if err != nil {
			return err
		}
		if !stmt.bool("multi") && len(positions) > 1 {
			positions = positions[:1]
		}
		for _, pos := range positions {
			changed, err := c.modify(pos, stmt.get("u"))
			if err != nil {
				return err
			}
			matched++
			if changed {
				modified++
			}
		}
		if len(positions) == 0 && stmt.bool("upsert") {
			doc, err := c.upsert(db+"."+name, stmt.doc("q"), stmt.get("u"))
			if err != nil {
				return err
			}
			matched++
			upserted = append(upserted, bson.D{{Key: "index", Value: int32(i)}, {Key: "_id", Value: doc[0].Value}})
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	reply := bson.D{{Key: "n", Value: matched}, {Key: "nModified", Value: modified}}
	if len(upserted) > 0 {
		reply = append(reply, bson.E{Key: "upserted", Value: upserted})
	}
	return writeReply(reply, writeErrors), nil
}

func (s *store) delete(db string, a args) (bson.D, error) {
	c := s.coll(db, a.str("delete"), false)
	n := int32(0)
	writeErrors, err := statements(a, "deletes", func(_ int, stmt args) error {
		positions, err := c.indexes(stmt.doc("q"), nil)
		if err != nil {
			return err
		}
		if stmt.int("limit") == 1 && len(positions) > 1 {
			positions = positions[:1]
		}
		c.remove(positions)
		n += int32(len(positions))
		return nil
	})
	if err != nil {
		return nil, err
	}
	return writeReply(bson.D{{Key: "n", Value: n}}, writeErrors), nil
}

func (s *store) findAndModify(db string, a args) (bson.D, error) {
	if a.get("arrayFilters") != nil {
		return nil, unsupported("arrayFilters")
	}
	name := a.str("findAndModify")
	c := s.coll(db, name, true)
	positions, err := c.indexes(a.doc("query"), a.doc("sort"))
	if err != nil {
		return nil, err
	}

	var before, after bson.D
	lastError := bson.D{{Key: "n", Value: int32(1)}, {Key: "updatedExisting", Value: false}}
	switch {
	case len(positions) > 0 && a.bool("remove"):
		before = c.docs[positions[0]]
		c.remove(positions[:1])
	case len(positions) > 0:
		before = c.docs[positions[0]]
		if _, err := c.modify(positions[0], a.get("update")); err != nil {
			return nil, err
		}
		after = c.docs[positions[0]]
		lastError[1].Value = true
	case a.bool("upsert") && !a.bool("remove"):
		if after, err = c.upsert(db+"."+name, a.doc("query"), a.get("update")); err != nil {
			return nil, err
		}
		lastError = append(lastError, bson.E{Key: "upserted", Value: after[0].Value})
	default:
		lastError[0].Value = int32(0)
	}

	result := before
	if a.bool("new") && !a.bool("remove") {
		result = after
	}
	var value any
	if result != nil {
		p, err := parseProjection(a.doc("fields"))
		if err != nil {
			return nil, err
		}
		value = p.apply(result)
	}
	return bson.D{{Key: "lastErrorObject", Value: lastError}, {Key: "value", Value: value}}, nil
}

func sortedKeys[V any](m map[string]V) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}

func (s *store) listCollections(db string, a args) (bson.D, error) {
	var infos []bson.D
	for _, name := range sortedKeys(s.dbs[db]) {
		infos = append(infos, bson.D{
			{Key: "name", Value: name},
			{Key: "type", Value: "collection"},
			{Key: "options", Value: bson.D{}},
			{Key: "info", Value: bson.D{{Key: "readOnly", Value: false}}},
			{Key: "idIndex", Value: bson.D{{Key: "v", Value: int32(2)}, {Key: "key", Value: bson.D{{Key: "_id", Value: int32(1)}}}, {Key: "name", Value: "_id_"}}},
		})
	}
	infos, err := filterDocs(infos, a.doc("filter"))
	if err != nil {
		return nil, err
	}
	return s.cursorReply(db+".$cmd.listCollections", infos, 0, true), nil
}

func (s *store) listDatabases(_ string, a args) (bson.D, error) {
	var infos []bson.D
	for _, name := range sortedKeys(s.dbs) {
		infos = append(infos, bson.D{
			{Key: "name", Value: name},
			{Key: "sizeOnDisk", Value: int64(0)},
			{Key: "empty", Value: len(s.dbs[name]) == 0},
		})
	}
	infos, err := filterDocs(infos, a.doc("filter"))
	if err != nil {
		return nil, err
	}
	return bson.D{{Key: "databases", Value: toArray(infos)}, {Key: "totalSize", Value: int64(0)}}, nil
}

func (s *store) create(db string, a args) (bson.D, error) {
	name := a.str("create")
	if _, exists := s.dbs[db][name]; exists {
		return nil, errf(48, "NamespaceExists", "collection %s.%s already exists", db, name)
	}
	s.coll(db, name, true)
	return bson.D{}, nil
}

func (s *store) drop(db string, a args) (bson.D, error) {
	name := a.str("drop")
	if _, exists := s.dbs[db][name]; !exists {
		return nil, errf(26, "NamespaceNotFound", "ns not found")
	}
	delete(s.dbs[db], name)
	return bson.D{{Key: "ns", Value: db + "." + name}}, nil
}

func (s *store) dropDatabase(db string, _ args) (bson.D, error) {
	delete(s.dbs, db)
	return bson.D{{Key: "dropped", Value: db}}, nil
}

// createIndexes accepts index definitions but does not store or enforce them.
func (s *store) createIndexes(db string, a args) (bson.D, error) {
	s.coll(db, a.str("createIndexes"), true)
	n := int32(len(a.arr("indexes")))
	return bson.D{{Key: "numIndexesBefore", Value: int32(1)}, {Key: "numIndexesAfter", Value: 1 + n}}, nil
}
