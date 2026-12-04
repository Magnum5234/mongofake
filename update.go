package mongofake

import (
	"errors"
	"math"
	"slices"
	"strconv"
	"strings"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
)

var errPathNotViable = &cmdError{Code: 28, Name: "PathNotViable", Msg: "cannot create a field inside a non-document value"}

// removing lists operators that silently skip paths they cannot reach.
var removing = map[string]bool{"$unset": true, "$pull": true, "$pullAll": true, "$pop": true}

// clone deep-copies documents and arrays; other BSON values are immutable and shared.
func clone(v any) any {
	switch t := v.(type) {
	case bson.D:
		out := make(bson.D, len(t))
		for i, e := range t {
			out[i] = bson.E{Key: e.Key, Value: clone(e.Value)}
		}
		return out
	case bson.A:
		out := make(bson.A, len(t))
		for i, el := range t {
			out[i] = clone(el)
		}
		return out
	}
	return v
}

func containsValue(list bson.A, v any) bool {
	return slices.ContainsFunc(list, func(el any) bool { return compare(el, v) == 0 })
}

// ensureID returns doc with _id as its first field, generating an ObjectID if it is missing.
func ensureID(doc bson.D) bson.D {
	for i, e := range doc {
		if e.Key != "_id" {
			continue
		}
		if i == 0 {
			return doc
		}
		out := append(bson.D{e}, doc[:i]...)
		return append(out, doc[i+1:]...)
	}
	return append(bson.D{{Key: "_id", Value: bson.NewObjectID()}}, doc...)
}

// mutator computes the new value of a field; keep=false removes the field.
type mutator func(cur any, exists bool) (val any, keep bool, err error)

func setTo(v any) mutator {
	return func(any, bool) (any, bool, error) { return v, true, nil }
}

// mutate applies fn to the value at path inside v and creates missing parent documents.
// It modifies v in place, so callers pass a clone of the stored document.
func mutate(v any, exists bool, path []string, fn mutator) (any, bool, error) {
	if len(path) == 0 {
		return fn(v, exists)
	}
	key := path[0]
	if strings.HasPrefix(key, "$") {
		return nil, false, unsupported("positional update operator " + key)
	}
	switch t := v.(type) {
	case bson.D:
		for i, e := range t {
			if e.Key != key {
				continue
			}
			val, keep, err := mutate(e.Value, true, path[1:], fn)
			if err != nil {
				return nil, false, err
			}
			if !keep {
				return slices.Delete(t, i, i+1), true, nil
			}
			t[i].Value = val
			return t, true, nil
		}
		val, keep, err := mutate(nil, false, path[1:], fn)
		if err != nil || !keep {
			return t, true, err
		}
		return append(t, bson.E{Key: key, Value: val}), true, nil
	case bson.A:
		i, err := strconv.Atoi(key)
		if err != nil || i < 0 {
			return nil, false, errPathNotViable
		}
		var cur any
		inRange := i < len(t)
		if inRange {
			cur = t[i]
		}
		val, keep, err := mutate(cur, inRange, path[1:], fn)
		if err != nil {
			return nil, false, err
		}
		if !keep {
			if inRange {
				t[i] = nil
			}
			return t, true, nil
		}
		for len(t) <= i {
			t = append(t, nil)
		}
		t[i] = val
		return t, true, nil
	}
	if exists {
		return nil, false, errPathNotViable
	}
	val, _, err := mutate(bson.D{}, true, path, fn)
	if doc, _ := val.(bson.D); err != nil || len(doc) == 0 {
		return nil, false, err
	}
	return val, true, nil
}

// mutateField applies fn at a dotted path of doc; on error doc is returned unchanged.
func mutateField(doc bson.D, path string, fn mutator) (bson.D, error) {
	val, _, err := mutate(doc, true, splitPath(path), fn)
	if err != nil {
		return doc, err
	}
	return val.(bson.D), nil
}

// applyUpdate returns a modified copy of doc for an update or replacement document.
// isInsert enables $setOnInsert while building an upserted document.
func applyUpdate(doc bson.D, update any, isInsert bool) (bson.D, error) {
	upd, ok := update.(bson.D)
	if !ok {
		return nil, unsupported("update pipelines")
	}
	if !isOperatorDoc(upd) {
		return replacement(doc, upd)
	}

	out := clone(doc).(bson.D)
	for _, op := range upd {
		fields, ok := op.Value.(bson.D)
		if !ok || !strings.HasPrefix(op.Key, "$") {
			return nil, badValue("update operator %q needs a document of fields", op.Key)
		}
		for _, f := range fields {
			var err error
			if op.Key == "$rename" {
				out, err = rename(out, f.Key, f.Value)
			} else {
				var fn mutator
				if fn, err = updateOp(op.Key, clone(f.Value), isInsert); err == nil && fn != nil {
					out, err = mutateField(out, f.Key, fn)
				}
			}
			if errors.Is(err, errPathNotViable) && removing[op.Key] {
				err = nil
			}
			if err != nil {
				return nil, err
			}
		}
	}
	return out, nil
}

// replacement builds the document for a replace, keeping the _id of the old document.
func replacement(old, repl bson.D) (bson.D, error) {
	for _, e := range repl {
		if strings.HasPrefix(e.Key, "$") {
			return nil, badValue("cannot mix update operators and fields: %q", e.Key)
		}
	}
	out := clone(repl).(bson.D)
	if _, has := field(out, "_id"); !has {
		if id, ok := field(old, "_id"); ok {
			out = append(bson.D{{Key: "_id", Value: id}}, out...)
		}
	}
	return out, nil
}

func rename(doc bson.D, from string, to any) (bson.D, error) {
	target, ok := to.(string)
	if !ok {
		return nil, badValue("$rename target of %q must be a string", from)
	}
	var moved any
	found := false
	doc, err := mutateField(doc, from, func(cur any, exists bool) (any, bool, error) {
		moved, found = cur, exists
		return nil, false, nil
	})
	if errors.Is(err, errPathNotViable) || (err == nil && !found) {
		return doc, nil
	}
	if err != nil {
		return nil, err
	}
	return mutateField(doc, target, setTo(moved))
}

// arith adds or multiplies two BSON numbers, keeping integer types where possible.
func arith(a, b any, multiply bool) (any, bool) {
	fa, ia, aInt, okA := toFloat(a)
	fb, ib, bInt, okB := toFloat(b)
	if !okA || !okB {
		return nil, false
	}
	if aInt && bInt {
		r := ia + ib
		if multiply {
			r = ia * ib
		}
		_, a32 := a.(int32)
		_, b32 := b.(int32)
		if a32 && b32 && r >= math.MinInt32 && r <= math.MaxInt32 {
			return int32(r), true
		}
		return r, true
	}
	if multiply {
		return fa * fb, true
	}
	return fa + fb, true
}

// updateOp returns the mutator for one update operator; a nil mutator means nothing to do.
func updateOp(op string, arg any, isInsert bool) (mutator, error) {
	switch op {
	case "$set":
		return setTo(arg), nil
	case "$setOnInsert":
		if !isInsert {
			return nil, nil
		}
		return setTo(arg), nil
	case "$unset":
		return func(any, bool) (any, bool, error) { return nil, false, nil }, nil
	case "$inc", "$mul":
		if _, _, _, ok := toFloat(arg); !ok {
			return nil, typeMismatch("%s needs a numeric argument", op)
		}
		return func(cur any, exists bool) (any, bool, error) {
			if !exists {
				if op == "$inc" {
					return arg, true, nil
				}
				cur = int32(0)
			}
			res, ok := arith(cur, arg, op == "$mul")
			if !ok {
				return nil, false, typeMismatch("cannot apply %s to a non-numeric value", op)
			}
			return res, true, nil
		}, nil
	case "$min", "$max":
		return func(cur any, exists bool) (any, bool, error) {
			c := compare(arg, cur)
			if !exists || (op == "$min" && c < 0) || (op == "$max" && c > 0) {
				return arg, true, nil
			}
			return cur, true, nil
		}, nil
	case "$currentDate":
		now := time.Now()
		if spec, ok := arg.(bson.D); ok {
			if kind, _ := field(spec, "$type"); kind == "timestamp" {
				return setTo(bson.Timestamp{T: uint32(now.Unix()), I: 1}), nil
			}
		}
		return setTo(bson.NewDateTimeFromTime(now)), nil
	case "$push", "$addToSet":
		items := bson.A{arg}
		if mods, ok := arg.(bson.D); ok && len(mods) > 0 && mods[0].Key == "$each" {
			each, isArray := mods[0].Value.(bson.A)
			if !isArray {
				return nil, badValue("$each needs an array")
			}
			if len(mods) > 1 {
				return nil, unsupported(op + " modifier " + mods[1].Key)
			}
			items = each
		}
		return func(cur any, exists bool) (any, bool, error) {
			arr, ok := cur.(bson.A)
			if exists && !ok {
				return nil, false, badValue("cannot apply %s to a non-array field", op)
			}
			if arr == nil {
				arr = bson.A{}
			}
			for _, item := range items {
				if op == "$push" || !containsValue(arr, item) {
					arr = append(arr, item)
				}
			}
			return arr, true, nil
		}, nil
	case "$pull", "$pullAll":
		return func(cur any, exists bool) (any, bool, error) {
			arr, ok := cur.(bson.A)
			if !exists {
				return nil, false, nil
			}
			if !ok {
				return nil, false, badValue("cannot apply %s to a non-array field", op)
			}
			kept := bson.A{}
			for _, el := range arr {
				drop, err := pulls(op, el, arg)
				if err != nil {
					return nil, false, err
				}
				if !drop {
					kept = append(kept, el)
				}
			}
			return kept, true, nil
		}, nil
	case "$pop":
		n, _ := toInt(arg)
		return func(cur any, exists bool) (any, bool, error) {
			arr, ok := cur.(bson.A)
			switch {
			case !exists:
				return nil, false, nil
			case !ok:
				return nil, false, badValue("cannot apply $pop to a non-array field")
			case len(arr) == 0:
				return arr, true, nil
			case n < 0:
				return arr[1:], true, nil
			}
			return arr[:len(arr)-1], true, nil
		}, nil
	}
	return nil, unsupported("update operator " + op)
}

// pulls reports whether $pull or $pullAll removes the array element el.
func pulls(op string, el, arg any) (bool, error) {
	if op == "$pullAll" {
		list, ok := arg.(bson.A)
		if !ok {
			return false, badValue("$pullAll needs an array")
		}
		return containsValue(list, el), nil
	}
	if isOperatorDoc(arg) {
		return matchCond([]any{el}, arg)
	}
	cond, condIsDoc := arg.(bson.D)
	if sub, ok := el.(bson.D); ok && condIsDoc {
		return match(sub, cond)
	}
	return compare(el, arg) == 0, nil
}
