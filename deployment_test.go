package mongofake

import (
	"context"
	"errors"
	"reflect"
	"sync"
	"testing"
	"testing/fstest"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

// usersJSON is a JSON array export, settingsJSON a line-delimited one.
const usersJSON = `[
 {"_id": {"$oid": "65a000000000000000000001"}, "name": "Ada", "age": 36, "tags": ["admin", "dev"], "address": {"city": "London"}, "createdAt": {"$date": "2024-01-10T08:00:00Z"}, "__v": 0},
 {"_id": {"$oid": "65a000000000000000000002"}, "name": "Bob", "age": 25, "tags": ["dev"], "address": {"city": "Berlin"}, "createdAt": {"$date": "2024-02-01T08:00:00Z"}, "__v": 0},
 {"_id": {"$oid": "65a000000000000000000003"}, "name": "Cy", "age": 41, "tags": [], "address": {"city": "Berlin"}, "createdAt": {"$date": {"$numberLong": "1709280000000"}}, "__v": 2},
 {"_id": {"$oid": "65a000000000000000000004"}, "name": "Di", "age": 25, "tags": ["ops"], "address": {"city": "Paris"}, "__v": 0},
 {"_id": {"$oid": "65a000000000000000000005"}, "name": "Ed", "age": {"$numberLong": "52"}, "tags": ["ops", "dev"], "address": {"city": "London"}, "__v": 1}
]`

const settingsJSON = `{"_id": "custom123", "key": 24, "__v": 0}
{"_id": "other", "key": 1, "__v": 0}
`

type user struct {
	ID   bson.ObjectID `bson:"_id"`
	Name string        `bson:"name"`
	Age  int           `bson:"age"`
	Tags []string      `bson:"tags"`
	V    int           `bson:"__v"`
}

func setup(t *testing.T) *mongo.Database {
	t.Helper()
	files := fstest.MapFS{
		"users.json":           {Data: []byte(usersJSON)},
		"data/settings.json":   {Data: []byte(settingsJSON)},
		"data/ignored.txt":     {Data: []byte("not json")},
		"data/empty/keep.json": {Data: []byte("[]")},
	}
	dep, err := New("mydb", files)
	if err != nil {
		t.Fatal(err)
	}
	client, err := dep.Client()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = client.Disconnect(context.Background()) })
	return client.Database("mydb")
}

func names(t *testing.T, cur *mongo.Cursor, err error) []string {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
	var users []user
	if err := cur.All(context.Background(), &users); err != nil {
		t.Fatal(err)
	}
	out := []string{}
	for _, u := range users {
		out = append(out, u.Name)
	}
	return out
}

func equal(t *testing.T, got, want any) {
	t.Helper()
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("got %#v, want %#v", got, want)
	}
}

func noErr(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func TestFind(t *testing.T) {
	ctx := context.Background()
	users := setup(t).Collection("users")
	oid, _ := bson.ObjectIDFromHex("65a000000000000000000003")

	cases := []struct {
		name   string
		filter any
		opts   *options.FindOptionsBuilder
		want   []string
	}{
		{"all", bson.D{}, nil, []string{"Ada", "Bob", "Cy", "Di", "Ed"}},
		{"by object id", bson.D{{"_id", oid}}, nil, []string{"Cy"}},
		{"range sorted desc", bson.D{{"age", bson.D{{"$gte", 30}}}}, options.Find().SetSort(bson.D{{"age", -1}}), []string{"Ed", "Cy", "Ada"}},
		{"int64 equals int32", bson.D{{"age", 52}}, nil, []string{"Ed"}},
		{"multi-key sort", bson.D{}, options.Find().SetSort(bson.D{{"age", 1}, {"name", -1}}), []string{"Di", "Bob", "Ada", "Cy", "Ed"}},
		{"skip and limit", bson.D{}, options.Find().SetSort(bson.D{{"name", 1}}).SetSkip(1).SetLimit(2), []string{"Bob", "Cy"}},
		{"nested path", bson.D{{"address.city", "Berlin"}}, nil, []string{"Bob", "Cy"}},
		{"array contains", bson.D{{"tags", "dev"}}, nil, []string{"Ada", "Bob", "Ed"}},
		{"$all", bson.D{{"tags", bson.D{{"$all", bson.A{"ops", "dev"}}}}}, nil, []string{"Ed"}},
		{"$size", bson.D{{"tags", bson.D{{"$size", 0}}}}, nil, []string{"Cy"}},
		{"$in", bson.D{{"name", bson.D{{"$in", bson.A{"Ada", "Ed"}}}}}, nil, []string{"Ada", "Ed"}},
		{"$nin and $ne", bson.D{{"name", bson.D{{"$nin", bson.A{"Ada", "Ed"}}}}, {"age", bson.D{{"$ne", 25}}}}, nil, []string{"Cy"}},
		{"$or", bson.D{{"$or", bson.A{bson.D{{"name", "Ada"}}, bson.D{{"__v", 2}}}}}, nil, []string{"Ada", "Cy"}},
		{"$exists false", bson.D{{"createdAt", bson.D{{"$exists", false}}}}, nil, []string{"Di", "Ed"}},
		{"missing equals null", bson.D{{"createdAt", nil}}, nil, []string{"Di", "Ed"}},
		{"regex", bson.D{{"name", bson.Regex{Pattern: "^[ab]", Options: "i"}}}, nil, []string{"Ada", "Bob"}},
		{"$not", bson.D{{"age", bson.D{{"$not", bson.D{{"$lt", 50}}}}}}, nil, []string{"Ed"}},
		{"date range", bson.D{{"createdAt", bson.D{{"$gt", bson.DateTime(1706000000000)}}}}, nil, []string{"Bob", "Cy"}},
		{"batches", bson.D{}, options.Find().SetBatchSize(2), []string{"Ada", "Bob", "Cy", "Di", "Ed"}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var opts []options.Lister[options.FindOptions]
			if tc.opts != nil {
				opts = append(opts, tc.opts)
			}
			cur, err := users.Find(ctx, tc.filter, opts...)
			equal(t, names(t, cur, err), tc.want)
		})
	}

	_, err := users.Find(ctx, bson.D{{"$where", "true"}})
	if err == nil {
		t.Fatal("unsupported operators must fail")
	}
}

func TestProjection(t *testing.T) {
	ctx := context.Background()
	users := setup(t).Collection("users")

	var got bson.D
	opts := options.FindOne().SetProjection(bson.D{{"name", 1}, {"address.city", 1}, {"_id", 0}})
	noErr(t, users.FindOne(ctx, bson.D{{"name", "Ada"}}, opts).Decode(&got))
	equal(t, got, bson.D{{"name", "Ada"}, {"address", bson.D{{"city", "London"}}}})

	opts = options.FindOne().SetProjection(bson.D{{"tags", 0}, {"address", 0}, {"createdAt", 0}, {"_id", 0}})
	noErr(t, users.FindOne(ctx, bson.D{{"name", "Ada"}}, opts).Decode(&got))
	equal(t, got, bson.D{{"name", "Ada"}, {"age", int32(36)}, {"__v", int32(0)}})

	err := users.FindOne(ctx, bson.D{{"name", "nobody"}}).Err()
	if !errors.Is(err, mongo.ErrNoDocuments) {
		t.Fatalf("got %v, want ErrNoDocuments", err)
	}
}

func TestFindOneAndUpdate(t *testing.T) {
	ctx := context.Background()
	settings := setup(t).Collection("settings")
	filter := bson.D{{"_id", "custom123"}}
	update := bson.D{{"$set", bson.D{{"key", 42}}}}

	var before, after bson.M
	noErr(t, settings.FindOneAndUpdate(ctx, filter, update).Decode(&before))
	equal(t, before["key"], int32(24))

	opts := options.FindOneAndUpdate().SetReturnDocument(options.After)
	noErr(t, settings.FindOneAndUpdate(ctx, filter, bson.D{{"$inc", bson.D{{"key", 1}, {"__v", 1}}}}, opts).Decode(&after))
	equal(t, after, bson.M{"_id": "custom123", "key": int32(43), "__v": int32(1)})

	err := settings.FindOneAndUpdate(ctx, bson.D{{"_id", "missing"}}, update).Err()
	if !errors.Is(err, mongo.ErrNoDocuments) {
		t.Fatalf("got %v, want ErrNoDocuments", err)
	}

	opts.SetUpsert(true)
	var upserted bson.M
	noErr(t, settings.FindOneAndUpdate(ctx, bson.D{{"_id", "missing"}}, update, opts).Decode(&upserted))
	equal(t, upserted, bson.M{"_id": "missing", "key": int32(42)})

	var deleted bson.M
	noErr(t, settings.FindOneAndDelete(ctx, bson.D{}, options.FindOneAndDelete().SetSort(bson.D{{"key", 1}})).Decode(&deleted))
	equal(t, deleted["_id"], "other")
}

func TestCountAndDistinct(t *testing.T) {
	ctx := context.Background()
	users := setup(t).Collection("users")

	n, err := users.CountDocuments(ctx, bson.D{{"age", 25}})
	noErr(t, err)
	equal(t, n, int64(2))

	n, err = users.CountDocuments(ctx, bson.D{{"age", 99}})
	noErr(t, err)
	equal(t, n, int64(0))

	n, err = users.EstimatedDocumentCount(ctx)
	noErr(t, err)
	equal(t, n, int64(5))

	var cities, tags []string
	noErr(t, users.Distinct(ctx, "address.city", bson.D{}).Decode(&cities))
	equal(t, cities, []string{"London", "Berlin", "Paris"})
	noErr(t, users.Distinct(ctx, "tags", bson.D{{"age", bson.D{{"$lt", 40}}}}).Decode(&tags))
	equal(t, tags, []string{"admin", "dev", "ops"})
}

func TestInsert(t *testing.T) {
	ctx := context.Background()
	settings := setup(t).Collection("settings")

	res, err := settings.InsertOne(ctx, bson.D{{"key", 7}})
	noErr(t, err)
	if _, ok := res.InsertedID.(bson.ObjectID); !ok {
		t.Fatalf("unexpected id %#v", res.InsertedID)
	}

	_, err = settings.InsertOne(ctx, bson.D{{"_id", "custom123"}})
	if !mongo.IsDuplicateKeyError(err) {
		t.Fatalf("got %v, want duplicate key error", err)
	}

	// An ordered insert stops at the duplicate, so "c" is not inserted.
	_, err = settings.InsertMany(ctx, []any{bson.D{{"_id", "a"}}, bson.D{{"_id", "other"}}, bson.D{{"_id", "c"}}})
	if !mongo.IsDuplicateKeyError(err) {
		t.Fatalf("got %v, want duplicate key error", err)
	}
	n, err := settings.CountDocuments(ctx, bson.D{})
	noErr(t, err)
	equal(t, n, int64(4))
}

func TestUpdate(t *testing.T) {
	ctx := context.Background()
	users := setup(t).Collection("users")
	find := func(name string) bson.M {
		var doc bson.M
		noErr(t, users.FindOne(ctx, bson.D{{"name", name}}, options.FindOne().SetProjection(bson.D{{"_id", 0}, {"createdAt", 0}})).Decode(&doc))
		return doc
	}

	res, err := users.UpdateOne(ctx, bson.D{{"name", "Bob"}}, bson.D{
		{"$set", bson.D{{"address.zip", "10115"}, {"nick.short", "B"}}},
		{"$inc", bson.D{{"age", 1}, {"__v", 1}}},
		{"$push", bson.D{{"tags", "new"}}},
		{"$addToSet", bson.D{{"tags", bson.D{{"$each", bson.A{"dev", "x"}}}}}},
		{"$unset", bson.D{{"missing.path", ""}}},
	})
	noErr(t, err)
	equal(t, []int64{res.MatchedCount, res.ModifiedCount, res.UpsertedCount}, []int64{1, 1, 0})
	equal(t, find("Bob"), bson.M{
		"name": "Bob", "age": int32(26), "__v": int32(1),
		"tags":    bson.A{"dev", "new", "x"},
		"address": bson.D{{"city", "Berlin"}, {"zip", "10115"}},
		"nick":    bson.D{{"short", "B"}},
	})

	// Setting the current value matches but does not modify.
	res, err = users.UpdateOne(ctx, bson.D{{"name", "Ada"}}, bson.D{{"$set", bson.D{{"age", 36}}}})
	noErr(t, err)
	equal(t, []int64{res.MatchedCount, res.ModifiedCount}, []int64{1, 0})

	res, err = users.UpdateMany(ctx, bson.D{{"address.city", "London"}}, bson.D{
		{"$pull", bson.D{{"tags", "dev"}}},
		{"$rename", bson.D{{"age", "years"}}},
		{"$max", bson.D{{"__v", 1}}},
	})
	noErr(t, err)
	equal(t, []int64{res.MatchedCount, res.ModifiedCount}, []int64{2, 2})
	equal(t, find("Ada"), bson.M{"name": "Ada", "years": int32(36), "__v": int32(1), "tags": bson.A{"admin"}, "address": bson.D{{"city", "London"}}})

	res, err = users.UpdateOne(ctx, bson.D{{"name", "Flo"}}, bson.D{{"$set", bson.D{{"age", 30}}}, {"$setOnInsert", bson.D{{"__v", 0}}}}, options.UpdateOne().SetUpsert(true))
	noErr(t, err)
	equal(t, res.UpsertedCount, int64(1))
	if _, ok := res.UpsertedID.(bson.ObjectID); !ok {
		t.Fatalf("unexpected upserted id %#v", res.UpsertedID)
	}
	equal(t, find("Flo"), bson.M{"name": "Flo", "age": int32(30), "__v": int32(0)})

	res, err = users.ReplaceOne(ctx, bson.D{{"name", "Di"}}, bson.D{{"name", "Dee"}, {"__v", 1}})
	noErr(t, err)
	equal(t, res.ModifiedCount, int64(1))
	equal(t, find("Dee"), bson.M{"name": "Dee", "__v": int32(1)})

	_, err = users.UpdateOne(ctx, bson.D{{"name", "Cy"}}, bson.D{{"$set", bson.D{{"_id", "changed"}}}})
	if err == nil {
		t.Fatal("changing _id must fail")
	}
	_, err = users.UpdateOne(ctx, bson.D{{"name", "Cy"}}, bson.D{{"$set", bson.D{{"tags.$", "x"}}}})
	if err == nil {
		t.Fatal("positional operators must fail")
	}
}

func TestDeleteAndBulkWrite(t *testing.T) {
	ctx := context.Background()
	users := setup(t).Collection("users")

	one, err := users.DeleteOne(ctx, bson.D{{"age", 25}})
	noErr(t, err)
	equal(t, one.DeletedCount, int64(1))

	many, err := users.DeleteMany(ctx, bson.D{{"address.city", "London"}})
	noErr(t, err)
	equal(t, many.DeletedCount, int64(2))

	res, err := users.BulkWrite(ctx, []mongo.WriteModel{
		mongo.NewInsertOneModel().SetDocument(bson.D{{"name", "Gus"}, {"age", 20}}),
		mongo.NewUpdateManyModel().SetFilter(bson.D{}).SetUpdate(bson.D{{"$inc", bson.D{{"age", 1}}}}),
		mongo.NewDeleteOneModel().SetFilter(bson.D{{"name", "Cy"}}),
	})
	noErr(t, err)
	equal(t, []int64{res.InsertedCount, res.ModifiedCount, res.DeletedCount}, []int64{1, 3, 1})

	cur, err := users.Find(ctx, bson.D{}, options.Find().SetSort(bson.D{{"age", 1}}))
	equal(t, names(t, cur, err), []string{"Gus", "Di"})
}

func TestAggregate(t *testing.T) {
	ctx := context.Background()
	users := setup(t).Collection("users")

	cur, err := users.Aggregate(ctx, mongo.Pipeline{
		{{"$match", bson.D{{"age", bson.D{{"$gt", 20}}}}}},
		{{"$group", bson.D{
			{"_id", "$address.city"},
			{"count", bson.D{{"$sum", 1}}},
			{"avgAge", bson.D{{"$avg", "$age"}}},
			{"oldest", bson.D{{"$max", "$age"}}},
			{"names", bson.D{{"$push", "$name"}}},
		}}},
		{{"$sort", bson.D{{"count", -1}, {"_id", 1}}}},
	})
	noErr(t, err)
	var groups []bson.M
	noErr(t, cur.All(ctx, &groups))
	equal(t, groups, []bson.M{
		{"_id": "Berlin", "count": int32(2), "avgAge": 33.0, "oldest": int32(41), "names": bson.A{"Bob", "Cy"}},
		{"_id": "London", "count": int32(2), "avgAge": 44.0, "oldest": int64(52), "names": bson.A{"Ada", "Ed"}},
		{"_id": "Paris", "count": int32(1), "avgAge": 25.0, "oldest": int32(25), "names": bson.A{"Di"}},
	})

	cur, err = users.Aggregate(ctx, mongo.Pipeline{
		{{"$unwind", "$tags"}},
		{{"$match", bson.D{{"tags", "dev"}}}},
		{{"$count", "devs"}},
	})
	noErr(t, err)
	var counted []bson.M
	noErr(t, cur.All(ctx, &counted))
	equal(t, counted, []bson.M{{"devs": int32(3)}})

	_, err = users.Aggregate(ctx, mongo.Pipeline{{{"$lookup", bson.D{}}}})
	if err == nil {
		t.Fatal("unsupported stages must fail")
	}
}

func TestTransaction(t *testing.T) {
	ctx := context.Background()
	db := setup(t)
	settings := db.Collection("settings")
	session, err := db.Client().StartSession()
	noErr(t, err)
	defer session.EndSession(ctx)

	run := func(fail bool) error {
		_, err := session.WithTransaction(ctx, func(sc context.Context) (any, error) {
			if _, err := settings.InsertOne(sc, bson.D{{"_id", "tx"}}); err != nil {
				return nil, err
			}
			if _, err := settings.DeleteOne(sc, bson.D{{"_id", "other"}}); err != nil {
				return nil, err
			}
			if fail {
				return nil, errors.New("abort")
			}
			return nil, nil
		})
		return err
	}

	if err := run(true); err == nil {
		t.Fatal("expected the callback error")
	}
	n, err := settings.CountDocuments(ctx, bson.D{{"_id", bson.D{{"$in", bson.A{"tx", "other"}}}}})
	noErr(t, err)
	equal(t, n, int64(1))
	equal(t, settings.FindOne(ctx, bson.D{{"_id", "other"}}).Err(), nil)

	noErr(t, run(false))
	equal(t, settings.FindOne(ctx, bson.D{{"_id", "tx"}}).Err(), nil)
	equal(t, settings.FindOne(ctx, bson.D{{"_id", "other"}}).Err(), mongo.ErrNoDocuments)
}

func TestAdmin(t *testing.T) {
	ctx := context.Background()
	db := setup(t)

	noErr(t, db.Client().Ping(ctx, nil))
	colls, err := db.ListCollectionNames(ctx, bson.D{})
	noErr(t, err)
	equal(t, colls, []string{"keep", "settings", "users"})

	dbs, err := db.Client().ListDatabaseNames(ctx, bson.D{})
	noErr(t, err)
	equal(t, dbs, []string{"mydb"})

	_, err = db.Collection("users").Indexes().CreateOne(ctx, mongo.IndexModel{Keys: bson.D{{"name", 1}}})
	noErr(t, err)

	noErr(t, db.Collection("users").Drop(ctx))
	noErr(t, db.Collection("users").Drop(ctx))
	noErr(t, db.CreateCollection(ctx, "fresh"))
	colls, err = db.ListCollectionNames(ctx, bson.D{})
	noErr(t, err)
	equal(t, colls, []string{"fresh", "keep", "settings"})

	err = db.RunCommand(ctx, bson.D{{"collStats", "users"}}).Err()
	var cmdErr mongo.CommandError
	if !errors.As(err, &cmdErr) || cmdErr.Code != 59 {
		t.Fatalf("got %v, want CommandNotFound", err)
	}
}

func TestConcurrentUse(t *testing.T) {
	ctx := context.Background()
	coll := setup(t).Collection("counters")
	_, err := coll.InsertOne(ctx, bson.D{{"_id", "c"}, {"n", 0}})
	noErr(t, err)

	var wg sync.WaitGroup
	for i := 0; i < 20; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 50; j++ {
				if _, err := coll.UpdateByID(ctx, "c", bson.D{{"$inc", bson.D{{"n", 1}}}}); err != nil {
					t.Error(err)
				}
				if err := coll.FindOne(ctx, bson.D{{"_id", "c"}}).Err(); err != nil {
					t.Error(err)
				}
			}
		}()
	}
	wg.Wait()

	var doc bson.M
	noErr(t, coll.FindOne(ctx, bson.D{{"_id", "c"}}).Decode(&doc))
	equal(t, doc["n"], int32(1000))
}

func TestArrayAndFieldOperators(t *testing.T) {
	ctx := context.Background()
	dep, err := New("mydb", nil)
	noErr(t, err)
	// Canonical Extended JSON, as written by mongoexport --jsonFormat=canonical.
	noErr(t, dep.AddCollection("orders", []byte(
		`{"_id": {"$numberInt": "1"}, "items": [{"sku": "a", "qty": {"$numberInt": "2"}}, {"sku": "b", "qty": {"$numberInt": "9"}}], "scores": [{"$numberInt": "3"}, {"$numberInt": "8"}], "total": {"$numberDouble": "10.5"}, "__v": {"$numberInt": "0"}}`)))
	noErr(t, dep.AddCollection("orders", []byte(
		`[{"_id": {"$numberInt": "2"}, "items": [{"sku": "a", "qty": {"$numberInt": "7"}}], "scores": [{"$numberInt": "5"}], "total": {"$numberDouble": "4.0"}, "__v": {"$numberInt": "0"}}]`)))
	if err := dep.AddCollection("broken", []byte(`{"_id": `)); err == nil {
		t.Fatal("invalid JSON must fail")
	}
	client, err := dep.Client()
	noErr(t, err)
	defer client.Disconnect(ctx)
	orders := client.Database("mydb").Collection("orders")

	ids := func(filter any, sort bson.D) []int32 {
		opts := options.Find().SetProjection(bson.D{{"_id", 1}})
		if sort != nil {
			opts.SetSort(sort)
		}
		cur, err := orders.Find(ctx, filter, opts)
		noErr(t, err)
		var docs []struct {
			ID int32 `bson:"_id"`
		}
		noErr(t, cur.All(ctx, &docs))
		out := []int32{}
		for _, d := range docs {
			out = append(out, d.ID)
		}
		return out
	}
	elem := bson.D{{"$elemMatch", bson.D{{"sku", "a"}, {"qty", bson.D{{"$gt", 5}}}}}}
	equal(t, ids(bson.D{{"items", elem}}, nil), []int32{2})
	equal(t, ids(bson.D{{"items.sku", "b"}}, nil), []int32{1})
	equal(t, ids(bson.D{{"items.0.qty", 7}}, nil), []int32{2})
	equal(t, ids(bson.D{{"scores", bson.D{{"$elemMatch", bson.D{{"$gt", 4}, {"$lt", 6}}}}}}, nil), []int32{2})
	equal(t, ids(bson.D{{"$and", bson.A{bson.D{{"total", bson.D{{"$lte", 10.5}}}}, bson.D{{"scores", bson.D{{"$gte", 8}}}}}}}, nil), []int32{1})
	equal(t, ids(bson.D{}, bson.D{{"scores", 1}}), []int32{1, 2})
	equal(t, ids(bson.D{}, bson.D{{"scores", -1}}), []int32{1, 2})
	equal(t, ids(bson.D{}, bson.D{{"total", 1}}), []int32{2, 1})

	_, err = orders.UpdateByID(ctx, 1, bson.D{
		{"$set", bson.D{{"items.1.qty", 1}, {"meta.tags.2", "z"}}},
		{"$mul", bson.D{{"total", 2}}},
		{"$min", bson.D{{"__v", -1}}},
		{"$pop", bson.D{{"scores", -1}}},
		{"$pull", bson.D{{"items", bson.D{{"sku", "a"}}}}},
		{"$currentDate", bson.D{{"updatedAt", true}}},
	})
	noErr(t, err)
	_, err = orders.UpdateByID(ctx, 2, bson.D{
		{"$pullAll", bson.D{{"scores", bson.A{5, 6}}}},
		{"$pull", bson.D{{"items", bson.D{{"qty", bson.D{{"$gte", 7}}}}}}},
		{"$push", bson.D{{"log", bson.D{{"$each", bson.A{"a", "b"}}}}}},
	})
	noErr(t, err)

	var one, two bson.M
	noErr(t, orders.FindOne(ctx, bson.D{{"_id", 1}}).Decode(&one))
	if _, ok := one["updatedAt"].(bson.DateTime); !ok {
		t.Fatalf("updatedAt is %#v", one["updatedAt"])
	}
	delete(one, "updatedAt")
	equal(t, one, bson.M{
		"_id": int32(1), "total": 21.0, "__v": int32(-1), "scores": bson.A{int32(8)},
		"items": bson.A{bson.D{{"sku", "b"}, {"qty", int32(1)}}},
		"meta":  bson.D{{"tags", bson.D{{"2", "z"}}}},
	})
	noErr(t, orders.FindOne(ctx, bson.D{{"_id", 2}}).Decode(&two))
	equal(t, two, bson.M{"_id": int32(2), "total": 4.0, "__v": int32(0), "scores": bson.A{}, "items": bson.A{}, "log": bson.A{"a", "b"}})

	// Closing a cursor early kills it on the server side.
	cur, err := orders.Find(ctx, bson.D{}, options.Find().SetBatchSize(1))
	noErr(t, err)
	noErr(t, cur.Close(ctx))
	equal(t, len(dep.store.cursors), 0)

	_, err = orders.UpdateByID(ctx, 1, mongo.Pipeline{{{"$set", bson.D{{"x", 1}}}}})
	if err == nil {
		t.Fatal("update pipelines must fail")
	}
}
