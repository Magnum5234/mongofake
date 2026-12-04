package mongofake

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"

	"go.mongodb.org/mongo-driver/v2/bson"
)

// readDocs parses Extended JSON documents (canonical or relaxed) from data.
// It accepts a JSON array (mongoexport --jsonArray, Compass) or one object per line (mongoexport).
func readDocs(data []byte) ([]bson.D, error) {
	var raws []json.RawMessage
	dec := json.NewDecoder(bytes.NewReader(data))
	for {
		var raw json.RawMessage
		if err := dec.Decode(&raw); errors.Is(err, io.EOF) {
			break
		} else if err != nil {
			return nil, err
		}
		if raw = bytes.TrimSpace(raw); len(raw) > 0 && raw[0] == '[' {
			var items []json.RawMessage
			if err := json.Unmarshal(raw, &items); err != nil {
				return nil, err
			}
			raws = append(raws, items...)
			continue
		}
		raws = append(raws, raw)
	}

	docs := make([]bson.D, 0, len(raws))
	for i, raw := range raws {
		var doc bson.D
		if err := bson.UnmarshalExtJSON(raw, false, &doc); err != nil {
			return nil, fmt.Errorf("document %d: %w", i, err)
		}
		docs = append(docs, ensureID(doc))
	}
	return docs, nil
}
