package table

import "testing"

// a factory holding only a custom table is initialized, as one holding only collectors is
func TestFactoryInitialized(t *testing.T) {
	f := newTableFactory()
	if f.Initialized() {
		t.Fatal("an empty factory must not be initialized")
	}
	f.registerCustomTable("fake_access_log", func() CustomTable { return nil })
	if !f.Initialized() {
		t.Fatal("a factory holding a custom table must be initialized")
	}
}
