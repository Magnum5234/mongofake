package mongofake

import (
	"bytes"
	"cmp"
	"fmt"
	"reflect"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
)

// lookup returns the values at a dotted path, descending into documents nested in arrays.
// An empty result means the field is missing.
func lookup(v any, path []string) []any {
	if len(path) == 0 {
		return []any{v}
	}
	switch t := v.(type) {
	case bson.D:
		for _, e := range t {
			if e.Key == path[0] {
				return lookup(e.Value, path[1:])
			}
		}
	case bson.A:
		var out []any
		if i, err := strconv.Atoi(path[0]); err == nil && i >= 0 && i < len(t) {
			out = lookup(t[i], path[1:])
		}
		for _, el := range t {
			if _, ok := el.(bson.D); ok {
				out = append(out, lookup(el, path)...)
			}
		}
		return out
	}
	return nil
}

// field returns the top-level value of key in doc.
func field(doc bson.D, key string) (any, bool) {
	for _, e := range doc {
		if e.Key == key {
			return e.Value, true
		}
	}
	return nil, false
}

func splitPath(path string) []string { return strings.Split(path, ".") }

func isOperatorDoc(v any) bool {
	d, ok := v.(bson.D)
	return ok && len(d) > 0 && strings.HasPrefix(d[0].Key, "$")
}

// typeRank orders values by BSON type as MongoDB does when comparing mixed types.
func typeRank(v any) int {
	switch v.(type) {
	case bson.MinKey:
		return 0
	case nil, bson.Null, bson.Undefined:
		return 1
	case int32, int64, float64, int, bson.Decimal128:
		return 2
	case string, bson.Symbol:
		return 3
	case bson.D:
		return 4
	case bson.A:
		return 5
	case bson.Binary:
		return 6
	case bson.ObjectID:
		return 7
	case bool:
		return 8
	case bson.DateTime, time.Time:
		return 9
	case bson.Timestamp:
		return 10
	case bson.Regex:
		return 11
	case bson.MaxKey:
		return 13
	}
	return 12
}

// toFloat converts any BSON number; integers also report their exact int64 value.
func toFloat(v any) (f float64, i int64, isInt, ok bool) {
	switch n := v.(type) {
	case int32:
		return float64(n), int64(n), true, true
	case int64:
		return float64(n), n, true, true
	case int:
		return float64(n), int64(n), true, true
	case float64:
		return n, 0, false, true
	case bson.Decimal128:
		f, err := strconv.ParseFloat(n.String(), 64)
		return f, 0, false, err == nil
	}
	return 0, 0, false, false
}

// toInt reads a numeric command argument such as limit or batchSize.
func toInt(v any) (int64, bool) {
	f, i, isInt, ok := toFloat(v)
	if isInt {
		return i, true
	}
	return int64(f), ok
}

// truthy mirrors how MongoDB interprets flags such as projection values.
func truthy(v any) bool {
	if b, ok := v.(bool); ok {
		return b
	}
	if f, _, _, ok := toFloat(v); ok {
		return f != 0
	}
	return v != nil
}

// compare orders two values using MongoDB's cross-type comparison rules.
func compare(a, b any) int {
	if c := cmp.Compare(typeRank(a), typeRank(b)); c != 0 {
		return c
	}
	switch x := a.(type) {
	case int32, int64, float64, int, bson.Decimal128:
		fa, ia, aInt, _ := toFloat(a)
		fb, ib, bInt, _ := toFloat(b)
		if aInt && bInt {
			return cmp.Compare(ia, ib)
		}
		return cmp.Compare(fa, fb)
	case string:
		return strings.Compare(x, fmt.Sprint(b))
	case bson.Symbol:
		return strings.Compare(string(x), fmt.Sprint(b))
	case bson.D:
		y := b.(bson.D)
		for i := 0; i < len(x) && i < len(y); i++ {
			if c := strings.Compare(x[i].Key, y[i].Key); c != 0 {
				return c
			}
			if c := compare(x[i].Value, y[i].Value); c != 0 {
				return c
			}
		}
		return cmp.Compare(len(x), len(y))
	case bson.A:
		y := b.(bson.A)
		for i := 0; i < len(x) && i < len(y); i++ {
			if c := compare(x[i], y[i]); c != 0 {
				return c
			}
		}
		return cmp.Compare(len(x), len(y))
	case bson.Binary:
		y := b.(bson.Binary)
		return firstNonZero(cmp.Compare(len(x.Data), len(y.Data)), cmp.Compare(x.Subtype, y.Subtype), bytes.Compare(x.Data, y.Data))
	case bson.ObjectID:
		y := b.(bson.ObjectID)
		return bytes.Compare(x[:], y[:])
	case bool:
		y := b.(bool)
		if x == y {
			return 0
		} else if y {
			return -1
		}
		return 1
	case bson.DateTime, time.Time:
		return cmp.Compare(toMillis(a), toMillis(b))
	case bson.Timestamp:
		y := b.(bson.Timestamp)
		return firstNonZero(cmp.Compare(x.T, y.T), cmp.Compare(x.I, y.I))
	case bson.Regex:
		y := b.(bson.Regex)
		return firstNonZero(strings.Compare(x.Pattern, y.Pattern), strings.Compare(x.Options, y.Options))
	}
	if reflect.DeepEqual(a, b) {
		return 0
	}
	return strings.Compare(fmt.Sprint(a), fmt.Sprint(b))
}

func firstNonZero(results ...int) int {
	for _, r := range results {
		if r != 0 {
			return r
		}
	}
	return 0
}

func toMillis(v any) int64 {
	if t, ok := v.(time.Time); ok {
		return t.UnixMilli()
	}
	return int64(v.(bson.DateTime))
}

var regexCache sync.Map

// compileRegex translates a BSON regex into a Go regexp; the PCRE option x is not available.
func compileRegex(re bson.Regex) (*regexp.Regexp, error) {
	if cached, ok := regexCache.Load(re); ok {
		return cached.(*regexp.Regexp), nil
	}
	flags := ""
	for _, o := range re.Options {
		switch o {
		case 'i', 'm', 's':
			flags += string(o)
		case 'u':
		default:
			return nil, badValue("regex option %q is not supported", string(o))
		}
	}
	pattern := re.Pattern
	if flags != "" {
		pattern = "(?" + flags + ")" + pattern
	}
	compiled, err := regexp.Compile(pattern)
	if err != nil {
		return nil, badValue("invalid regex: %v", err)
	}
	regexCache.Store(re, compiled)
	return compiled, nil
}

// match reports whether doc satisfies a MongoDB query filter.
func match(doc bson.D, filter bson.D) (bool, error) {
	for _, e := range filter {
		var ok bool
		var err error
		switch {
		case e.Key == "$and" || e.Key == "$or" || e.Key == "$nor":
			ok, err = matchLogical(doc, e.Key, e.Value)
		case e.Key == "$comment":
			continue
		case strings.HasPrefix(e.Key, "$"):
			return false, unsupported("query operator " + e.Key)
		default:
			ok, err = matchCond(lookup(doc, splitPath(e.Key)), e.Value)
		}
		if err != nil || !ok {
			return false, err
		}
	}
	return true, nil
}

func matchLogical(doc bson.D, op string, arg any) (bool, error) {
	clauses, ok := arg.(bson.A)
	if !ok || len(clauses) == 0 {
		return false, badValue("%s needs a non-empty array", op)
	}
	matched := 0
	for _, clause := range clauses {
		sub, ok := clause.(bson.D)
		if !ok {
			return false, badValue("%s entries must be documents", op)
		}
		ok, err := match(doc, sub)
		if err != nil {
			return false, err
		}
		if ok {
			matched++
		}
	}
	switch op {
	case "$and":
		return matched == len(clauses), nil
	case "$or":
		return matched > 0, nil
	}
	return matched == 0, nil
}

// matchCond tests the values found at one path against a condition:
// either an operator document such as {$gt: 1} or a value to compare for equality.
func matchCond(vals []any, cond any) (bool, error) {
	if !isOperatorDoc(cond) {
		return matchOp(vals, "$eq", cond, nil)
	}
	ops := cond.(bson.D)
	for _, e := range ops {
		ok, err := matchOp(vals, e.Key, e.Value, ops)
		if err != nil || !ok {
			return false, err
		}
	}
	return true, nil
}

// candidates lists the values an operator is tested against: each value plus the
// elements of array values. A missing field behaves like null.
func candidates(vals []any) []any {
	if len(vals) == 0 {
		return []any{nil}
	}
	out := slices.Clone(vals)
	for _, v := range vals {
		if arr, ok := v.(bson.A); ok {
			out = append(out, arr...)
		}
	}
	return out
}

// equals reports whether a candidate equals a query value; regex query values match strings.
func equals(candidate, want any) (bool, error) {
	if re, ok := want.(bson.Regex); ok {
		if s, isString := candidate.(string); isString {
			compiled, err := compileRegex(re)
			return err == nil && compiled.MatchString(s), err
		}
	}
	return compare(candidate, want) == 0, nil
}

func anyEquals(cands []any, want any) (bool, error) {
	for _, c := range cands {
		if ok, err := equals(c, want); err != nil || ok {
			return ok, err
		}
	}
	return false, nil
}

func matchOp(vals []any, op string, arg any, siblings bson.D) (bool, error) {
	cands := candidates(vals)
	switch op {
	case "$eq":
		return anyEquals(cands, arg)
	case "$ne":
		ok, err := anyEquals(cands, arg)
		return !ok, err
	case "$gt", "$gte", "$lt", "$lte":
		return slices.ContainsFunc(cands, func(c any) bool {
			if typeRank(c) != typeRank(arg) {
				return false
			}
			r := compare(c, arg)
			return (r > 0 && op[1] == 'g') || (r < 0 && op[1] == 'l') || (r == 0 && len(op) == 4)
		}), nil
	case "$in", "$nin":
		list, ok := arg.(bson.A)
		if !ok {
			return false, badValue("%s needs an array", op)
		}
		found := false
		for _, want := range list {
			ok, err := anyEquals(cands, want)
			if err != nil {
				return false, err
			}
			found = found || ok
		}
		return found == (op == "$in"), nil
	case "$exists":
		return truthy(arg) == (len(vals) > 0), nil
	case "$regex":
		re, ok := arg.(bson.Regex)
		if s, isString := arg.(string); isString {
			re, ok = bson.Regex{Pattern: s}, true
		}
		if !ok {
			return false, badValue("$regex has to be a string or regex")
		}
		if opts, has := field(siblings, "$options"); has {
			re.Options, _ = opts.(string)
		}
		return anyEquals(cands, re)
	case "$options":
		return true, nil
	case "$not":
		var ok bool
		var err error
		if re, isRegex := arg.(bson.Regex); isRegex {
			ok, err = anyEquals(cands, re)
		} else if isOperatorDoc(arg) {
			ok, err = matchCond(vals, arg)
		} else {
			return false, badValue("$not needs a regex or an operator document")
		}
		return !ok, err
	case "$size":
		n, _ := toInt(arg)
		return slices.ContainsFunc(vals, func(v any) bool {
			arr, ok := v.(bson.A)
			return ok && int64(len(arr)) == n
		}), nil
	case "$all":
		list, ok := arg.(bson.A)
		if !ok {
			return false, badValue("$all needs an array")
		}
		for _, want := range list {
			var err error
			if d, isDoc := want.(bson.D); isDoc && len(d) == 1 && d[0].Key == "$elemMatch" {
				ok, err = matchOp(vals, "$elemMatch", d[0].Value, nil)
			} else {
				ok, err = anyEquals(cands, want)
			}
			if err != nil || !ok {
				return false, err
			}
		}
		return len(list) > 0, nil
	case "$elemMatch":
		cond, ok := arg.(bson.D)
		if !ok {
			return false, badValue("$elemMatch needs a document")
		}
		for _, v := range vals {
			arr, _ := v.(bson.A)
			for _, el := range arr {
				var err error
				if isOperatorDoc(cond) {
					ok, err = matchCond([]any{el}, cond)
				} else if sub, isDoc := el.(bson.D); isDoc {
					ok, err = match(sub, cond)
				} else {
					ok = false
				}
				if err != nil || ok {
					return ok, err
				}
			}
		}
		return false, nil
	}
	return false, unsupported("query operator " + op)
}

// filterDocs returns the documents matching filter in a new slice.
func filterDocs(docs []bson.D, filter bson.D) ([]bson.D, error) {
	out := make([]bson.D, 0, len(docs))
	for _, doc := range docs {
		ok, err := match(doc, filter)
		if err != nil {
			return nil, err
		}
		if ok {
			out = append(out, doc)
		}
	}
	return out, nil
}

// window applies skip and limit; a limit of 0 means no limit.
func window(docs []bson.D, skip, limit int64) []bson.D {
	skip = min(max(skip, 0), int64(len(docs)))
	docs = docs[skip:]
	if limit > 0 && limit < int64(len(docs)) {
		docs = docs[:limit]
	}
	return docs
}

type sortKey struct {
	path []string
	dir  int
}

func parseSort(spec bson.D) ([]sortKey, error) {
	keys := make([]sortKey, 0, len(spec))
	for _, e := range spec {
		dir, ok := toInt(e.Value)
		if !ok || (dir != 1 && dir != -1) {
			return nil, badValue("sort direction of %q must be 1 or -1", e.Key)
		}
		keys = append(keys, sortKey{path: splitPath(e.Key), dir: int(dir)})
	}
	return keys, nil
}

// sortValue picks the value a document sorts by. Arrays sort by their smallest
// element ascending and their largest descending; a missing field sorts as null.
func (k sortKey) sortValue(doc bson.D) any {
	var cands []any
	for _, v := range lookup(doc, k.path) {
		if arr, ok := v.(bson.A); ok && len(arr) > 0 {
			cands = append(cands, arr...)
		} else {
			cands = append(cands, v)
		}
	}
	if len(cands) == 0 {
		return nil
	}
	if k.dir > 0 {
		return slices.MinFunc(cands, compare)
	}
	return slices.MaxFunc(cands, compare)
}

func compareBy(keys []sortKey, a, b bson.D) int {
	for _, k := range keys {
		if c := compare(k.sortValue(a), k.sortValue(b)); c != 0 {
			return c * k.dir
		}
	}
	return 0
}

// sortDocs sorts docs in place by a MongoDB sort specification.
func sortDocs(docs []bson.D, spec bson.D) error {
	keys, err := parseSort(spec)
	if err != nil || len(keys) == 0 {
		return err
	}
	slices.SortStableFunc(docs, func(a, b bson.D) int { return compareBy(keys, a, b) })
	return nil
}

// selectDocs filters, sorts and windows docs without modifying the input slice.
func selectDocs(docs []bson.D, filter, sortSpec bson.D, skip, limit int64) ([]bson.D, error) {
	out, err := filterDocs(docs, filter)
	if err != nil {
		return nil, err
	}
	if err := sortDocs(out, sortSpec); err != nil {
		return nil, err
	}
	return window(out, skip, limit), nil
}

// projection is a parsed inclusion or exclusion projection.
type projection struct {
	include bool
	paths   [][]string
	keepID  bool
}

func parseProjection(spec bson.D) (*projection, error) {
	if len(spec) == 0 {
		return nil, nil
	}
	p := &projection{keepID: true}
	modeSet := false
	for _, e := range spec {
		switch e.Value.(type) {
		case bson.D, bson.A, string:
			return nil, unsupported("projection expression on " + e.Key)
		}
		on := truthy(e.Value)
		if e.Key == "_id" {
			p.keepID = on
			continue
		}
		if modeSet && on != p.include {
			return nil, badValue("cannot mix inclusion and exclusion in a projection")
		}
		p.include, modeSet = on, true
		p.paths = append(p.paths, splitPath(e.Key))
	}
	if !modeSet {
		p.include = p.keepID
	}
	if !p.include && !p.keepID {
		p.paths = append(p.paths, []string{"_id"})
	}
	return p, nil
}

// apply returns the projected copy of doc; a nil projection returns doc unchanged.
func (p *projection) apply(doc bson.D) bson.D {
	if p == nil {
		return doc
	}
	paths := p.paths
	if p.include && p.keepID {
		paths = append([][]string{{"_id"}}, paths...)
	}
	out, _ := p.pick(doc, paths).(bson.D)
	return out
}

func (p *projection) pick(v any, paths [][]string) any {
	switch t := v.(type) {
	case bson.D:
		out := bson.D{}
		for _, e := range t {
			var tails [][]string
			whole := false
			for _, path := range paths {
				if path[0] != e.Key {
					continue
				}
				if len(path) == 1 {
					whole = true
				} else {
					tails = append(tails, path[1:])
				}
			}
			switch {
			case whole && p.include:
				out = append(out, e)
			case whole:
			case len(tails) > 0:
				if sub := p.pick(e.Value, tails); sub != nil {
					out = append(out, bson.E{Key: e.Key, Value: sub})
				}
			case !p.include:
				out = append(out, e)
			}
		}
		return out
	case bson.A:
		out := bson.A{}
		for _, el := range t {
			if sub := p.pick(el, paths); sub != nil {
				out = append(out, sub)
			}
		}
		return out
	}
	if p.include {
		return nil
	}
	return v
}

func projectDocs(docs []bson.D, spec bson.D) ([]bson.D, error) {
	p, err := parseProjection(spec)
	if err != nil || p == nil {
		return docs, err
	}
	out := make([]bson.D, len(docs))
	for i, doc := range docs {
		out[i] = p.apply(doc)
	}
	return out, nil
}
