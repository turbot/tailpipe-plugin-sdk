package plugin

import (
	"os"
	"os/exec"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/turbot/tailpipe-plugin-sdk/schema"
	"github.com/turbot/tailpipe-plugin-sdk/table"
	"github.com/turbot/tailpipe-plugin-sdk/types"
)

// fakeCustomTable is a plugin table with a predefined schema, like the access log tables of the nginx plugin
type fakeCustomTable struct {
	table.CustomTableImpl
	name string
	def  *schema.TableSchema
}

func (f *fakeCustomTable) Identifier() string { return f.name }

func (f *fakeCustomTable) GetSourceMetadata() ([]*table.SourceMetadata[*types.DynamicRow], error) {
	return nil, nil
}

func (f *fakeCustomTable) GetTableDefinition() *schema.TableSchema { return f.def }

func validDef(name string) *schema.TableSchema {
	return &schema.TableSchema{
		Name:    name,
		Columns: []*schema.ColumnSchema{{ColumnName: "status", Type: "integer"}},
	}
}

func customTables(tables ...*fakeCustomTable) map[string]func() table.CustomTable {
	res := make(map[string]func() table.CustomTable)
	for _, f := range tables {
		res[f.name] = func() table.CustomTable { return f }
	}
	return res
}

// fakeCustomTableOnly is registered through the real API, as a plugin with only custom tables does
type fakeCustomTableOnly struct{ fakeCustomTable }

func (f *fakeCustomTableOnly) Identifier() string { return "fake_access_log" }

func (f *fakeCustomTableOnly) GetTableDefinition() *schema.TableSchema {
	return validDef("fake_access_log")
}

// A plugin whose only tables are custom tables passes TestTables.
// The factory holds nothing but the custom table, as it does for the nginx and apache plugins.
func TestTables_OnlyCustomTable(t *testing.T) {
	table.RegisterCustomTable[*fakeCustomTableOnly]()
	require.Empty(t, table.Factory.GetCollectorMap())
	require.Len(t, table.Factory.GetCustomTableMap(), 1)

	TestTables(t, nil)
}

// The unhappy paths: each runs the checks in a child run of this test binary, which must fail.
func TestTables_Fails(t *testing.T) {
	cases := map[string]func(t *testing.T){
		"no table at all": func(t *testing.T) {
			validateTables(t, nil, nil)
		},
		"custom table with a name that is not snake case": func(t *testing.T) {
			validateTables(t, nil, customTables(&fakeCustomTable{name: "Access-Log", def: validDef("Access-Log")}))
		},
		"custom table with a schema that does not validate": func(t *testing.T) {
			def := &schema.TableSchema{Name: "bad_schema", Columns: []*schema.ColumnSchema{{ColumnName: "status", Type: "not_a_type"}}}
			validateTables(t, nil, customTables(&fakeCustomTable{name: "bad_schema", def: def}))
		},
		"custom table with no table definition": func(t *testing.T) {
			validateTables(t, nil, customTables(&fakeCustomTable{name: "no_definition"}))
		},
	}

	for name, run := range cases {
		t.Run(name, func(t *testing.T) {
			if os.Getenv("TEST_TABLES_FAILS_CASE") == name {
				run(t)
				return
			}
			cmd := exec.Command(os.Args[0], "-test.run=^TestTables_Fails$/^"+strings.ReplaceAll(name, " ", "_")+"$") //nolint:gosec // re-runs this test binary with a case name from the table above
			cmd.Env = append(os.Environ(), "TEST_TABLES_FAILS_CASE="+name)
			out, err := cmd.CombinedOutput()
			require.Error(t, err, "expected the table checks to fail, got:\n%s", out)
			// a failed assertion, not a crash or a missing test
			require.Contains(t, string(out), "--- FAIL: TestTables_Fails/")
			require.Contains(t, string(out), "Error Trace:", "expected a failed assertion, got:\n%s", out)
		})
	}
}

// A custom table that is correct passes next to the checks above, so they fail for the right reason
func TestTables_CustomTableAccepted(t *testing.T) {
	validateTables(t, nil, customTables(&fakeCustomTable{name: "fake_access_log", def: validDef("fake_access_log")}))
}
