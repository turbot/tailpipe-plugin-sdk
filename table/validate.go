package table

import (
	"github.com/stretchr/testify/assert"
	"testing"
)

func Validate(t *testing.T, ctor func() Collector) {
	c := ctor()

	// identifier
	t.Run("TestIdentifier", func(t *testing.T) {
		TestIdentifier(t, c)
	})
	// get  row schema
	t.Run("TestSchema", func(t *testing.T) {
		TestSchema(t, c)
	})
}

// ValidateCustomTable runs the same checks as Validate on a custom table: a snake case name
// and a schema that builds and passes validation
func ValidateCustomTable(t *testing.T, ctor func() CustomTable) {
	c := ctor()

	t.Run("TestIdentifier", func(t *testing.T) {
		testIdentifier(t, c.Identifier())
	})
	t.Run("TestSchema", func(t *testing.T) {
		TestCustomTableSchema(t, c)
	})
}

// TestCustomTableSchema builds the schema of a custom table the way the factory does when it describes the
// plugin (the table's own definition, merged with the common fields, on its default format) and validates it
func TestCustomTableSchema(t *testing.T, c CustomTable) {
	def := c.GetTableDefinition()
	if !assert.NotNil(t, def, "custom table has no table definition, so it has no schema to describe") {
		return
	}
	if !assert.Nil(t, c.Initialize(c.GetDefaultFormat(), def)) {
		return
	}
	rowSchema := c.GetSchema()
	if !assert.NotNil(t, rowSchema) {
		return
	}
	assert.Nil(t, rowSchema.Validate())
}

func TestIdentifier(t *testing.T, c Collector) {
	testIdentifier(t, c.Identifier())
}

func testIdentifier(t *testing.T, id string) {
	assert.NotEmpty(t, id)

	// Assert it's a snake case string in lowercase.
	// Rules:
	// - must start with a lowercase letter
	// - can only contain lowercase letters, numbers, and underscores
	// - max 1 underscore character at a time
	// - must not end with an underscore
	assert.Regexp(t, "^[a-z]+(_[a-z0-9]+)*$", id)
}

func TestSchema(t *testing.T, c Collector) {
	rowSchema, err := c.GetSchema()
	assert.Nil(t, err)
	assert.NotNil(t, rowSchema)
	err = rowSchema.Validate()
	assert.Nil(t, err)
}
