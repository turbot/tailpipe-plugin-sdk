package plugin_test

import (
	"bytes"
	"debug/elf"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/hashicorp/go-hclog"
	goplugin "github.com/hashicorp/go-plugin"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	sdkgrpc "github.com/turbot/tailpipe-plugin-sdk/grpc"
	"github.com/turbot/tailpipe-plugin-sdk/grpc/proto"
	"github.com/turbot/tailpipe-plugin-sdk/grpc/shared"
)

// These tests build testdata/rawfileplugin, a plugin on this SDK, with cgo off, then start it and collect from it
// over GRPC, as the CLI does.

const testPluginName = "rawfile"

// buildTestPlugin builds the test plugin with cgo off for the given OS and architecture
func buildTestPlugin(t *testing.T, goos, goarch string) string {
	t.Helper()
	out := filepath.Join(t.TempDir(), "rawfileplugin")
	cmd := exec.Command("go", "build", "-o", out, "./testdata/rawfileplugin") //nolint:gosec // test code: builds into the test's own temp dir
	cmd.Env = append(os.Environ(), "CGO_ENABLED=0", "GOOS="+goos, "GOARCH="+goarch)
	output, err := cmd.CombinedOutput()
	require.NoError(t, err, "building the plugin with cgo off failed:\n%s", output)
	return out
}

// A plugin built on the SDK with cgo off builds as a static Linux binary: it has no program interpreter
// (the dynamic loader) and needs no shared library, so it runs whatever the system's glibc.
func TestPluginBuiltWithCgoOff_LinuxBinaryIsStatic(t *testing.T) {
	for _, arch := range []string{"amd64", "arm64"} {
		t.Run(arch, func(t *testing.T) {
			bin := buildTestPlugin(t, "linux", arch)

			f, err := elf.Open(bin)
			require.NoError(t, err)
			defer func() { _ = f.Close() }()

			for _, p := range f.Progs {
				assert.NotEqual(t, elf.PT_INTERP, p.Type, "the binary names a program interpreter, so it is dynamically linked")
			}
			libs, err := f.ImportedLibraries()
			require.NoError(t, err)
			assert.Empty(t, libs, "the binary needs shared libraries")
		})
	}
}

// startTestPlugin starts the plugin binary as the CLI does, and returns its client
func startTestPlugin(t *testing.T, bin string) *sdkgrpc.PluginClient {
	t.Helper()
	// the plugin's log, shown when the test fails
	var log syncBuffer
	t.Cleanup(func() {
		if t.Failed() {
			t.Logf("plugin log:\n%s", log.String())
		}
	})
	client := goplugin.NewClient(&goplugin.ClientConfig{
		HandshakeConfig:  shared.Handshake,
		Plugins:          map[string]goplugin.Plugin{testPluginName: &shared.TailpipeGRPCPlugin{}},
		Cmd:              exec.Command(bin), //nolint:gosec // test code: runs the plugin the test built
		AllowedProtocols: []goplugin.Protocol{goplugin.ProtocolGRPC},
		Logger:           hclog.New(&hclog.LoggerOptions{Output: &log, Level: hclog.Debug}),
		StartTimeout:     30 * time.Second,
	})
	t.Cleanup(client.Kill)
	pluginClient, err := sdkgrpc.NewPluginClient(client, testPluginName)
	require.NoError(t, err, "the plugin did not start")
	return pluginClient
}

// syncBuffer is a buffer that the plugin's log can be written to while the test reads it
type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

type collectResult struct {
	// the collection temp dir: the plugin writes its JSONL files in its "source" folder
	tempDir string
	resp    *proto.CollectResponse
	err     error
	chunks  []*proto.EventChunkWritten
	done    *proto.EventComplete
}

// collect collects a table from the plugin as the CLI does: it attaches an event stream, calls Collect, then reads
// events until the collection completes
func collect(t *testing.T, client *sdkgrpc.PluginClient, tableName, dataDir string, cliConvertsRawFiles bool) collectResult {
	t.Helper()
	stream, err := client.AddObserver()
	require.NoError(t, err)

	tempDir := t.TempDir()
	executionId := fmt.Sprintf("exec_%s", tableName)
	req := &proto.CollectRequest{
		TableName:           tableName,
		PartitionName:       "p1",
		ExecutionId:         executionId,
		CollectionTempDir:   tempDir,
		CollectionStatePath: filepath.Join(tempDir, "state.json"),
		SourceData: &proto.ConfigData{
			Target: "source.files_dir",
			Hcl:    []byte(fmt.Sprintf("dir = %q\n", dataDir)),
			Range:  &proto.Range{Filename: "test.tpc", Start: &proto.Pos{Line: 1}, End: &proto.Pos{Line: 1}},
		},
		CliConvertsRawFiles: cliConvertsRawFiles,
	}

	res := collectResult{tempDir: tempDir}
	res.resp, res.err = client.Collect(req)
	if res.err != nil {
		return res
	}

	events := make(chan *proto.Event)
	go func() {
		defer close(events)
		for {
			e, err := stream.Recv()
			if err != nil {
				return
			}
			events <- e
		}
	}()

	deadline := time.After(60 * time.Second)
	for {
		select {
		case e, ok := <-events:
			require.True(t, ok, "the event stream closed before the collection completed")
			if c := e.GetChunkWrittenEvent(); c != nil {
				res.chunks = append(res.chunks, c)
			}
			if c := e.GetCompleteEvent(); c != nil {
				res.done = c
				return res
			}
		case <-deadline:
			t.Fatalf("collection of %s did not complete within 60s", tableName)
		}
	}
}

// writeFile writes a file into a new folder of its own, and returns the folder
func writeFile(t *testing.T, name, content string) string {
	t.Helper()
	dir := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(dir, name), []byte(content), 0600))
	return dir
}

// With a CLI that says it converts, a CSV or JSONL collection hands over the raw file, its format's read options and
// the source details for its rows, and no converted data.
func TestPluginBuiltWithCgoOff_HandsRawFilesToCliThatConverts(t *testing.T) {
	bin := buildTestPlugin(t, runtime.GOOS, runtime.GOARCH)
	client := startTestPlugin(t, bin)

	tests := []struct {
		table       string
		file        string
		content     string
		formatType  string
		readOptions []string
	}{
		{
			table:       "rawfile_csv",
			file:        "a.csv",
			content:     "time;user\n2026-12-11T10:00:00Z;alice\n2026-12-11T11:00:00Z;bob\n",
			formatType:  "delimited",
			readOptions: []string{"delim=';'", "header=true"},
		},
		{
			table:       "rawfile_jsonl",
			file:        "a.jsonl",
			content:     `{"time":"2026-12-11T10:00:00Z","user":"alice"}` + "\n",
			formatType:  "jsonl",
			readOptions: []string{"sample_size=-1"},
		},
	}
	for _, tc := range tests {
		t.Run(tc.table, func(t *testing.T) {
			dataDir := writeFile(t, tc.file, tc.content)
			res := collect(t, client, tc.table, dataDir, true)
			require.NoError(t, res.err)
			require.NotNil(t, res.done)
			assert.Empty(t, res.done.Error)

			// one chunk: the raw file, with what the CLI needs to convert it
			require.Len(t, res.chunks, 1)
			assert.Equal(t, int32(1), res.done.ChunkCount)
			raw := res.chunks[0].RawFile
			require.NotNil(t, raw, "the chunk is not a raw file")
			assert.Equal(t, int32(0), res.chunks[0].ChunkNumber)
			path := filepath.Join(dataDir, tc.file)
			assert.Equal(t, path, raw.Path)
			assert.Equal(t, path, raw.OriginalName)
			assert.Equal(t, tc.formatType, raw.FormatType)
			assert.Equal(t, tc.readOptions, raw.ReadOptions)
			require.NotNil(t, raw.SourceEnrichment)
			assert.Equal(t, "files_dir", raw.SourceEnrichment.CommonFields["tp_source_type"])
			assert.Equal(t, path, raw.SourceEnrichment.CommonFields["tp_source_location"])
			assert.Equal(t, dataDir, raw.SourceEnrichment.CommonFields["tp_source_name"])

			// the raw file is handed over where it is, unchanged
			content, err := os.ReadFile(raw.Path) //nolint:gosec // test code: a file the test wrote
			require.NoError(t, err)
			assert.Equal(t, tc.content, string(content))

			// no converted data: the plugin wrote no JSONL file and counted no rows
			assert.Equal(t, int64(0), res.done.RowCount)
			written, err := os.ReadDir(filepath.Join(res.tempDir, "source"))
			require.NoError(t, err)
			assert.Empty(t, written, "the plugin wrote converted data")

			// the schema keeps each column's source name and transform, for the CLI to apply
			columns := map[string]*proto.ColumnSchema{}
			for _, c := range res.resp.Schema.Columns {
				columns[c.ColumnName] = c
			}
			require.Contains(t, columns, "tp_timestamp")
			assert.Equal(t, "time", columns["tp_timestamp"].SourceName)
			require.Contains(t, columns, "user_name")
			assert.Equal(t, "user", columns["user_name"].SourceName)
			require.Contains(t, columns, "upper_user")
			assert.Equal(t, `upper("user")`, columns["upper_user"].Transform)
		})
	}
}

// With a CLI that does not say it converts, a CSV or JSONL collection stops with an error telling the user to
// upgrade Tailpipe, naming no version, and the plugin's other tables still collect.
func TestPluginBuiltWithCgoOff_CliThatDoesNotConvertIsToldToUpgrade(t *testing.T) {
	bin := buildTestPlugin(t, runtime.GOOS, runtime.GOARCH)
	client := startTestPlugin(t, bin)

	for _, tc := range []struct{ table, file, content, formatName string }{
		{"rawfile_csv", "a.csv", "time;user\n2026-12-11T10:00:00Z;alice\n", "CSV"},
		{"rawfile_jsonl", "a.jsonl", `{"time":"2026-12-11T10:00:00Z","user":"alice"}` + "\n", "JSONL"},
	} {
		dataDir := writeFile(t, tc.file, tc.content)
		res := collect(t, client, tc.table, dataDir, false)
		require.Error(t, res.err, "%s collected with a CLI that does not convert", tc.table)
		msg := res.err.Error()
		assert.Contains(t, msg, "upgrade Tailpipe")
		assert.Contains(t, msg, tc.table)
		assert.Contains(t, msg, tc.formatName+" files")
		assert.NotRegexp(t, `v?\d+\.\d+`, msg, "the error names a version")
	}

	// the plugin's other tables still collect, in the same plugin process
	dataDir := writeFile(t, "a.log", "2026-12-11T10:00:00Z alice\n2026-12-11T11:00:00Z bob\n")
	res := collect(t, client, "rawfile_regex", dataDir, false)
	require.NoError(t, res.err)
	require.NotNil(t, res.done)
	assert.Empty(t, res.done.Error)
	assert.Equal(t, int64(2), res.done.RowCount)
	require.Len(t, res.chunks, 1)
	assert.Nil(t, res.chunks[0].RawFile, "a table the plugin enriches itself sent a raw file")

	// the rows are in the JSONL file the plugin wrote
	jsonl, err := os.ReadFile(filepath.Join(res.tempDir, "source", "exec_rawfile_regex-0.jsonl")) //nolint:gosec // test code: a file in the test's temp dir
	require.NoError(t, err)
	lines := strings.Split(strings.TrimSpace(string(jsonl)), "\n")
	require.Len(t, lines, 2)
	assert.Contains(t, lines[0]+lines[1], `"user_name":"alice"`)
	assert.Contains(t, lines[0]+lines[1], `"user_name":"bob"`)
}
