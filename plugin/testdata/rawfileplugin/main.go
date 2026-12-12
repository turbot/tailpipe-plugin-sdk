// Command rawfileplugin is a plugin built on the SDK for the tests in static_plugin_test.go.
// It has a CSV table, a JSONL table and a regex table (whose rows the plugin enriches itself), all reading the files
// in the folder named by the files_dir source's dir property.
package main

import (
	"context"
	"fmt"
	"os"
	"path/filepath"

	"github.com/turbot/tailpipe-plugin-sdk/artifact_source"
	"github.com/turbot/tailpipe-plugin-sdk/artifact_source_config"
	"github.com/turbot/tailpipe-plugin-sdk/formats"
	"github.com/turbot/tailpipe-plugin-sdk/plugin"
	"github.com/turbot/tailpipe-plugin-sdk/row_source"
	"github.com/turbot/tailpipe-plugin-sdk/schema"
	"github.com/turbot/tailpipe-plugin-sdk/table"
	"github.com/turbot/tailpipe-plugin-sdk/types"
)

const pluginName = "rawfile"

func init() {
	row_source.RegisterRowSource[*filesDirSource]()
	table.RegisterCustomTable[*csvTable]()
	table.RegisterCustomTable[*jsonlTable]()
	table.RegisterCustomTable[*regexTable]()
}

func main() {
	err := plugin.Serve(&plugin.ServeOpts{
		PluginFunc: func() (plugin.TailpipePlugin, error) {
			p := plugin.NewPluginImpl(pluginName)
			return &p, nil
		},
	})
	if err != nil {
		fmt.Fprintln(os.Stderr, err) //nolint:forbidigo // a test plugin reports its startup error
		os.Exit(1)
	}
}

// filesDirConfig is the config of the files_dir source
type filesDirConfig struct {
	artifact_source_config.ArtifactSourceConfigImpl
	// the folder to read every file of
	Dir string `hcl:"dir"`
}

func (c *filesDirConfig) Identifier() string { return "files_dir" }

// filesDirSource discovers every file in the folder its config names
type filesDirSource struct {
	artifact_source.ArtifactSourceImpl[*filesDirConfig, *artifact_source.EmptyConnection]
}

func (s *filesDirSource) Identifier() string { return "files_dir" }

func (s *filesDirSource) DiscoverArtifacts(ctx context.Context) error {
	dir := s.Config.Dir
	entries, err := os.ReadDir(dir)
	if err != nil {
		return err
	}
	for _, e := range entries {
		path := filepath.Join(dir, e.Name())
		// the source details for the file's rows, as a file source sets them
		enrichment := schema.NewSourceEnrichment(map[string]string{
			"tp_source_type":     s.Identifier(),
			"tp_source_name":     dir,
			"tp_source_location": path,
		})
		// no timestamp: the files have no time layout, as a source with no file_layout time fields
		info := &types.ArtifactInfo{Name: path, SourceEnrichment: enrichment}
		// as the SDK's own walk does, ask the collection state first
		if !s.CollectionState.ShouldCollect(info.Identifier(), info.Timestamp) {
			continue
		}
		if err := s.OnArtifactDiscovered(ctx, info); err != nil {
			return err
		}
	}
	return nil
}

// DownloadArtifact uses the file where it is, as a local file source does
func (s *filesDirSource) DownloadArtifact(ctx context.Context, info *types.ArtifactInfo) error {
	stat, err := os.Stat(info.Name)
	if err != nil {
		return err
	}
	return s.OnArtifactDownloaded(ctx, types.NewDownloadedArtifactInfo(info, info.Name, stat.Size()))
}

// the custom schema the CSV and JSONL tables share: a mapped column, a transformed one and tp_timestamp
func fileTableDefinition(name string) *schema.TableSchema {
	return &schema.TableSchema{
		Name:      name,
		MapFields: []string{"*"},
		Columns: []*schema.ColumnSchema{
			{ColumnName: "tp_timestamp", SourceName: "time", Type: "timestamp"},
			{ColumnName: "user_name", SourceName: "user", Type: "varchar"},
			{ColumnName: "upper_user", Transform: "upper(\"user\")", Type: "varchar"},
		},
	}
}

func fileSourceMetadata() ([]*table.SourceMetadata[*types.DynamicRow], error) {
	return []*table.SourceMetadata[*types.DynamicRow]{{SourceName: "files_dir"}}, nil
}

type csvTable struct{ table.CustomTableImpl }

func (t *csvTable) Identifier() string { return "rawfile_csv" }
func (t *csvTable) GetSourceMetadata() ([]*table.SourceMetadata[*types.DynamicRow], error) {
	return fileSourceMetadata()
}
func (t *csvTable) GetTableDefinition() *schema.TableSchema {
	return fileTableDefinition(t.Identifier())
}
func (t *csvTable) GetDefaultFormat() formats.Format {
	delimiter := ";"
	return &formats.Delimited{Delimiter: &delimiter}
}

type jsonlTable struct{ table.CustomTableImpl }

func (t *jsonlTable) Identifier() string { return "rawfile_jsonl" }
func (t *jsonlTable) GetSourceMetadata() ([]*table.SourceMetadata[*types.DynamicRow], error) {
	return fileSourceMetadata()
}
func (t *jsonlTable) GetTableDefinition() *schema.TableSchema {
	return fileTableDefinition(t.Identifier())
}
func (t *jsonlTable) GetDefaultFormat() formats.Format {
	sampleSize := -1
	return &formats.JsonLines{SampleSize: &sampleSize}
}

// regexTable is a table whose rows the plugin reads and enriches itself, writing JSONL
type regexTable struct{ table.CustomTableImpl }

func (t *regexTable) Identifier() string { return "rawfile_regex" }
func (t *regexTable) GetSourceMetadata() ([]*table.SourceMetadata[*types.DynamicRow], error) {
	// the plugin reads the file line by line and maps each line with the format's regex
	mapper, err := t.Format.GetMapper()
	if err != nil {
		return nil, err
	}
	return []*table.SourceMetadata[*types.DynamicRow]{{
		SourceName: "files_dir",
		Mapper:     mapper,
		Options:    []row_source.RowSourceOption{artifact_source.WithRowPerLine()},
	}}, nil
}
func (t *regexTable) GetTableDefinition() *schema.TableSchema {
	return &schema.TableSchema{
		Name:      t.Identifier(),
		MapFields: []string{"*"},
		Columns: []*schema.ColumnSchema{
			{ColumnName: "tp_timestamp", SourceName: "time", Type: "timestamp"},
			{ColumnName: "user_name", SourceName: "user", Type: "varchar"},
		},
	}
}
func (t *regexTable) GetDefaultFormat() formats.Format {
	return &formats.Regex{Name: "line", Layout: `^(?P<time>\S+) (?P<user>\S+)$`}
}
