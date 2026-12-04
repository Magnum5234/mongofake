# mongofake

> [!WARNING]
> **AI-generated code.** The code, tests and documentation in this repository
> were written by an AI model under the direction of the best and greatest
> human maintainer.
>
> - It is checked only by its own test suite, which is AI-written as well.
> - MongoDB behaviour is re-implemented, not verified against a real server,
    >   so results can differ from MongoDB in ways the tests do not cover.
> - Use it for tests only, review the code before you depend on it, and confirm
    >   behaviour that matters to you against a real MongoDB instance.
>
> It is provided "as is", without warranty of any kind (see [LICENSE](LICENSE)).

An in-memory deployment for the [MongoDB Go driver v2](https://github.com/mongodb/mongo-go-driver).
It gives you a real `*mongo.Client` whose commands run against documents held in
memory. No server, no container and no socket are involved.

It is meant for unit tests. It is not a database and does not aim for full
MongoDB compatibility.

## Install

```sh
go get github.com/Magnum5234/mongofake
```

## Usage

```go
//go:embed testdata/*.json
var testdata embed.FS

func TestRepository(t *testing.T) {
	dep, err := mongofake.New("mydb", testdata)
	if err != nil {
		t.Fatal(err)
	}
	client, err := dep.Client()
	if err != nil {
		t.Fatal(err)
	}
	defer client.Disconnect(context.Background())

	users := client.Database("mydb").Collection("users")
	// use the collection as usual
}
```

`New` loads every `.json` file of the file system (subdirectories included) into
a collection named after the file, so `testdata/users.json` becomes `users`.
Any `fs.FS` works: `embed.FS`, `os.DirFS`, `fstest.MapFS`. Pass `nil` to start
with an empty database.

Collections can also be added from memory:

```go
err := dep.AddCollection("orders", []byte(`[{"_id": 1, "total": 10.5}]`))
```

### Data format

Files contain [Extended JSON](https://www.mongodb.com/docs/manual/reference/mongodb-extended-json/)
(canonical or relaxed), either as one JSON array or as one object per line.
This matches the output of `mongoexport` and of the Compass export.

## Supported features

| Area | Supported |
|---|---|
| Commands | `find`, `getMore`, `killCursors`, `count`, `distinct`, `insert`, `update`, `delete`, `findAndModify`, `aggregate`, `create`, `drop`, `dropDatabase`, `listCollections`, `listDatabases`, `createIndexes`, `ping` |
| Query | equality, dotted paths, array traversal, `$eq $ne $gt $gte $lt $lte $in $nin $exists $regex $not $size $all $elemMatch $and $or $nor` |
| Update | `$set $unset $inc $mul $min $max $rename $push $addToSet $pull $pullAll $pop $currentDate $setOnInsert`, replacement documents, upserts |
| Aggregation | `$match $sort $skip $limit $count $project $unwind $group` |
| Other | sort, skip, limit, inclusion and exclusion projections, cursor batching, sessions, transactions |

`$group` accepts field references and the accumulators
`$sum $avg $min $max $first $last $push $addToSet $count`.

Anything else returns a command error with code 115 (`CommandNotSupported`), so
a test fails instead of passing on a wrong result. This includes `$lookup`,
expression operators, the positional operators (`$`, `$[]`), `arrayFilters`,
update pipelines and `Client.BulkWrite`.

## Differences from a real server

- **Indexes** are accepted but neither stored nor enforced. Only `_id` is unique.
- **Transactions** restore the state from their start when aborted, but there is
  no isolation between sessions.
- **Regular expressions** use Go's `regexp` package, so PCRE-only syntax fails.
- **Decimal128** values are compared and added as `float64`.
- **Collation** and read or write concerns are ignored.

## Compatibility

mongofake implements `driver.Deployment` from the driver's `x/mongo/driver`
packages. The driver does not guarantee stability for these packages, so a
driver upgrade can break this module. It was developed against driver v2.8.2,
and CI also runs the tests against the latest driver release.

## License

Apache License 2.0, see [LICENSE](LICENSE).
