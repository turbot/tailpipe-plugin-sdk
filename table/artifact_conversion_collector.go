package table

import (
	"context"
	"fmt"
	"log/slog"
	"sync"
	"sync/atomic"

	"github.com/turbot/tailpipe-plugin-sdk/artifact_loader"
	"github.com/turbot/tailpipe-plugin-sdk/artifact_source"
	"github.com/turbot/tailpipe-plugin-sdk/constants"
	"github.com/turbot/tailpipe-plugin-sdk/context_values"
	"github.com/turbot/tailpipe-plugin-sdk/events"
	"github.com/turbot/tailpipe-plugin-sdk/filepaths"
	"github.com/turbot/tailpipe-plugin-sdk/formats"
	"github.com/turbot/tailpipe-plugin-sdk/row_source"
	"github.com/turbot/tailpipe-plugin-sdk/schema"
	"github.com/turbot/tailpipe-plugin-sdk/types"
)

// ArtifactConversionCollector is the collector for a custom table in a format the CLI converts itself:
// CSV (delimited) and JSONL. It does not read the files: for each artifact the source downloads, it hands the
// CLI the raw file, the format's read options and the source details for its rows, in a chunk event.
// The CLI must say in the collect request that it converts these files: if it does not, Init fails with an error
// telling the user to upgrade Tailpipe.
type ArtifactConversionCollector struct {
	CollectorImpl[*types.DynamicRow]

	table CustomTable

	// the read options for the table's format, the same for every file
	readOptions []string

	// raw files are handed over one at a time, so their chunk numbers follow the order of their events
	chunkMut sync.Mutex
}

func NewArtifactConversionCollector(table CustomTable) *ArtifactConversionCollector {
	return &ArtifactConversionCollector{
		table: table,
	}
}

func (c *ArtifactConversionCollector) Init(ctx context.Context, req *types.CollectRequest) error {
	// store request
	c.req = req

	format := c.table.GetFormat()

	// a CLI which does not convert raw files would get no rows: stop before the source collects anything
	if !req.CliConvertsRawFiles {
		return cliDoesNotConvertError(req.TableName, format)
	}

	readOptions, err := getReadOptions(format)
	if err != nil {
		return err
	}
	c.readOptions = readOptions

	// get the source metadata for this source type
	// (this returns an error if the source is not supported by the table)
	sourceMetadata := c.getSourceMetadata()

	// create the source
	if err := c.initSource(ctx, req, sourceMetadata); err != nil {
		return err
	}

	// add ourselves as an observer to our source
	if err := c.source.AddObserver(c); err != nil {
		return err
	}

	// ensure the JSONL path exists - we write nothing there, but the temp dir size check reads it
	jsonPath, err := filepaths.EnsureJSONLPath(req.CollectionTempDir)
	if err != nil {
		return fmt.Errorf("error getting JSONL path: %w", err)
	}
	c.jsonPath = jsonPath
	return nil
}

func (c *ArtifactConversionCollector) Identifier() string {
	return c.table.Identifier()
}

// GetSchema returns the full schema of the table.
// Each column keeps its source name and transform: the CLI maps and transforms the columns of the raw files itself.
func (c *ArtifactConversionCollector) GetSchema() (*schema.TableSchema, error) {
	return c.table.GetSchema(), nil
}

// Notify implements observable.Observer
// it handles all events which collectorFuncMap may receive (these will all come from the source)
func (c *ArtifactConversionCollector) Notify(ctx context.Context, event events.Event) error {
	// update the status counts
	c.updateStatus(ctx, event)

	switch e := event.(type) {
	case *events.ArtifactDownloaded:
		return c.handleArtifactDownloaded(ctx, e)
	// NOTE: we do not pass error events to CLI - we have added to the status instead
	default:
		// ignore
		return nil
	}
}

func (c *ArtifactConversionCollector) getSourceMetadata() *SourceMetadata[*types.DynamicRow] {
	return &SourceMetadata[*types.DynamicRow]{
		SourceName: constants.ArtifactSourceIdentifier,
		// set a null loader so we don't receive row events - instead we handle the artifact downloaded event
		// to hand the raw artifact to the CLI
		Options: []row_source.RowSourceOption{artifact_source.WithArtifactLoader(artifact_loader.NewNullLoader())},
	}
}

// handleArtifactDownloaded hands the downloaded artifact to the CLI as a raw file chunk
func (c *ArtifactConversionCollector) handleArtifactDownloaded(ctx context.Context, e *events.ArtifactDownloaded) error {
	c.chunkMut.Lock()
	defer c.chunkMut.Unlock()

	// increment the collection wait group
	c.collectionWg.Add(1)
	defer c.collectionWg.Done()

	executionId, err := context_values.ExecutionIdFromContext(ctx)
	if err != nil {
		return err
	}

	rawFile := &events.RawFile{
		Path:             e.Info.LocalName,
		OriginalName:     e.Info.Name,
		FormatType:       c.table.GetFormat().Identifier(),
		ReadOptions:      c.readOptions,
		SourceEnrichment: e.Info.SourceEnrichment,
	}

	// the chunk number is the count of chunks before this one
	chunkNumber := atomic.AddInt32(&c.chunkCount, 1) - 1

	slog.Info("ArtifactConversionCollector: handing raw file to the CLI", "artifact", e.Info.Name, "path", e.Info.LocalName, "chunkNumber", chunkNumber)

	// count the artifact as extracted in the status (its rows are counted by the CLI, which reads them)
	if err := c.Notify(ctx, events.NewArtifactConvertedEvent(executionId, e.Info, 0)); err != nil {
		return fmt.Errorf("error notifying observers of extracted artifact: %w", err)
	}

	return c.notifyChunk(ctx, events.NewRawFileChunkEvent(executionId, chunkNumber, rawFile))
}

// getReadOptions returns the options for DuckDB's read_csv or read_json for the format, each written as name=value
func getReadOptions(format formats.Format) ([]string, error) {
	switch f := format.(type) {
	case *formats.JsonLines:
		return f.GetReadJsonOpts(), nil
	case *formats.Delimited:
		return f.GetCsvOpts(), nil
	default:
		return nil, fmt.Errorf("ArtifactConversionCollector does not support format: %s", format.Identifier())
	}
}

// cliDoesNotConvertError is the error for a collection of a CSV or JSONL table from a CLI which does not convert
// raw files. It names no Tailpipe version: the SDK releases before the CLI which converts them.
func cliDoesNotConvertError(tableName string, format formats.Format) error {
	return fmt.Errorf("cannot collect table '%s': this plugin needs Tailpipe to read its %s files, and this version of Tailpipe does not - upgrade Tailpipe to the latest version, then collect again", tableName, formatDisplayName(format))
}

// formatDisplayName returns the name a user knows the format by
func formatDisplayName(format formats.Format) string {
	if format == nil {
		return "source"
	}
	switch format.Identifier() {
	case constants.SourceFormatDelimited:
		return "CSV"
	case constants.SourceFormatJsonl:
		return "JSONL"
	default:
		return format.Identifier()
	}
}
