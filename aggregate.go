package mongofake

import (
	"slices"
	"strings"

	"go.mongodb.org/mongo-driver/v2/bson"
)

// aggregate runs a pipeline of $match, $sort, $skip, $limit, $count, $project, $unwind and $group.
func (s *store) aggregate(db string, a args) (bson.D, error) {
	name, ok := a.get("aggregate").(string)
	if !ok {
		return nil, unsupported("database-level aggregate")
	}
	docs := slices.Clone(s.coll(db, name, false).docs)
	for _, v := range a.arr("pipeline") {
		stage, ok := v.(bson.D)
		if !ok || len(stage) != 1 {
			return nil, badValue("a pipeline stage must be a document with exactly one field")
		}
		var err error
		if docs, err = runStage(docs, stage[0].Key, stage[0].Value); err != nil {
			return nil, err
		}
	}
	return s.cursorReply(db+"."+name, docs, args(a.doc("cursor")).int("batchSize"), false), nil
}

func runStage(docs []bson.D, op string, arg any) ([]bson.D, error) {
	spec, _ := arg.(bson.D)
	n, _ := toInt(arg)
	switch op {
	case "$match":
		return filterDocs(docs, spec)
	case "$sort":
		return docs, sortDocs(docs, spec)
	case "$skip":
		return window(docs, n, 0), nil
	case "$limit":
		return window(docs, 0, n), nil
	case "$project":
		return projectDocs(docs, spec)
	case "$count":
		name, _ := arg.(string)
		if len(docs) == 0 {
			return nil, nil
		}
		return []bson.D{{{Key: name, Value: int32(len(docs))}}}, nil
	case "$unwind":
		return unwind(docs, arg)
	case "$group":
		return group(docs, spec)
	}
	return nil, unsupported("aggregation stage " + op)
}

// fieldPath strips the "$" of a field reference such as "$a.b".
func fieldPath(v any) ([]string, bool) {
	s, ok := v.(string)
	if !ok || !strings.HasPrefix(s, "$") || strings.HasPrefix(s, "$$") {
		return nil, false
	}
	return splitPath(s[1:]), true
}

// eval resolves an expression: a field reference, a document of expressions or a literal.
// Expression operators such as $add are not supported.
func eval(doc bson.D, expr any) (any, error) {
	if path, ok := fieldPath(expr); ok {
		vals := lookup(doc, path)
		switch len(vals) {
		case 0:
			return nil, nil
		case 1:
			return vals[0], nil
		}
		return bson.A(vals), nil
	}
	sub, ok := expr.(bson.D)
	if !ok {
		return expr, nil
	}
	if isOperatorDoc(sub) {
		return nil, unsupported("expression operator " + sub[0].Key)
	}
	out := make(bson.D, len(sub))
	for i, e := range sub {
		v, err := eval(doc, e.Value)
		if err != nil {
			return nil, err
		}
		out[i] = bson.E{Key: e.Key, Value: v}
	}
	return out, nil
}

func unwind(docs []bson.D, arg any) ([]bson.D, error) {
	keepEmpty := false
	if spec, ok := arg.(bson.D); ok {
		arg = args(spec).get("path")
		keepEmpty = args(spec).bool("preserveNullAndEmptyArrays")
	}
	path, ok := fieldPath(arg)
	if !ok {
		return nil, badValue("$unwind needs a field path starting with $")
	}
	var out []bson.D
	for _, doc := range docs {
		var value any
		if vals := lookup(doc, path); len(vals) > 0 {
			value = vals[0]
		}
		items, isArray := value.(bson.A)
		switch {
		case isArray && len(items) > 0:
			for _, item := range items {
				unwound, err := mutateField(clone(doc).(bson.D), strings.Join(path, "."), setTo(item))
				if err != nil {
					return nil, err
				}
				out = append(out, unwound)
			}
		case isArray || value == nil:
			if keepEmpty {
				out = append(out, doc)
			}
		default:
			out = append(out, doc)
		}
	}
	return out, nil
}

// group implements $group with field-reference keys and the common accumulators.
func group(docs []bson.D, spec bson.D) ([]bson.D, error) {
	if len(spec) == 0 || spec[0].Key != "_id" {
		return nil, badValue("$group needs _id as its first field")
	}
	type bucket struct {
		id   any
		docs []bson.D
	}
	var buckets []*bucket
	for _, doc := range docs {
		id, err := eval(doc, spec[0].Value)
		if err != nil {
			return nil, err
		}
		i := slices.IndexFunc(buckets, func(b *bucket) bool { return compare(b.id, id) == 0 })
		if i < 0 {
			buckets = append(buckets, &bucket{id: id})
			i = len(buckets) - 1
		}
		buckets[i].docs = append(buckets[i].docs, doc)
	}

	out := make([]bson.D, 0, len(buckets))
	for _, b := range buckets {
		row := bson.D{{Key: "_id", Value: b.id}}
		for _, f := range spec[1:] {
			acc, ok := f.Value.(bson.D)
			if !ok || len(acc) != 1 {
				return nil, badValue("the field %q must be an accumulator object", f.Key)
			}
			v, err := accumulate(acc[0].Key, acc[0].Value, b.docs)
			if err != nil {
				return nil, err
			}
			row = append(row, bson.E{Key: f.Key, Value: v})
		}
		out = append(out, row)
	}
	return out, nil
}

func accumulate(op string, expr any, docs []bson.D) (any, error) {
	if op == "$count" {
		return int32(len(docs)), nil
	}
	vals := make([]any, 0, len(docs))
	for _, doc := range docs {
		v, err := eval(doc, expr)
		if err != nil {
			return nil, err
		}
		vals = append(vals, v)
	}
	present := slices.DeleteFunc(slices.Clone(vals), func(v any) bool { return v == nil })

	switch op {
	case "$sum", "$avg":
		var sum any = int32(0)
		count := 0
		for _, v := range present {
			if next, ok := arith(sum, v, false); ok {
				sum, count = next, count+1
			}
		}
		if op == "$sum" {
			return sum, nil
		}
		if count == 0 {
			return nil, nil
		}
		total, _, _, _ := toFloat(sum)
		return total / float64(count), nil
	case "$min", "$max":
		if len(present) == 0 {
			return nil, nil
		}
		if op == "$min" {
			return slices.MinFunc(present, compare), nil
		}
		return slices.MaxFunc(present, compare), nil
	case "$first":
		return vals[0], nil
	case "$last":
		return vals[len(vals)-1], nil
	case "$push":
		return bson.A(vals), nil
	case "$addToSet":
		set := bson.A{}
		for _, v := range vals {
			if !containsValue(set, v) {
				set = append(set, v)
			}
		}
		return set, nil
	}
	return nil, unsupported("accumulator " + op)
}
