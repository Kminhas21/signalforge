package kafka

import (
	"bytes"
	"encoding/json"
	"os"
	"testing"

	"github.com/santhosh-tekuri/jsonschema/v5"
)

func TestGoldenEventSatisfiesContract(t *testing.T) {
	schemaBytes, err := os.ReadFile("../../schemas/events.raw.schema.json")
	if err != nil {
		t.Fatal(err)
	}
	fixtureBytes, err := os.ReadFile("../../testdata/events.raw.golden.json")
	if err != nil {
		t.Fatal(err)
	}
	var fixture map[string]any
	if err := json.Unmarshal(fixtureBytes, &fixture); err != nil {
		t.Fatal(err)
	}
	compiler := jsonschema.NewCompiler()
	if err := compiler.AddResource("events.raw.schema.json", bytes.NewReader(schemaBytes)); err != nil {
		t.Fatal(err)
	}
	schema, err := compiler.Compile("events.raw.schema.json")
	if err != nil {
		t.Fatal(err)
	}
	if err := schema.Validate(fixture); err != nil {
		t.Fatal(err)
	}
}
