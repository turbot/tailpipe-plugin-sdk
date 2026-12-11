package events

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/turbot/tailpipe-plugin-sdk/schema"
)

// A raw file chunk keeps the file, its format's read options and its source details through the proto event
func TestChunk_RawFileRoundTripsThroughProto(t *testing.T) {
	enrichment := schema.NewSourceEnrichment(map[string]string{"tp_source_location": "/data/a.csv", "account": "123"})
	e := NewRawFileChunkEvent("exec_1", 3, &RawFile{
		Path:             "/data/a.csv",
		OriginalName:     "s3://bucket/a.csv",
		FormatType:       "delimited",
		ReadOptions:      []string{"delim=','", "header=true"},
		SourceEnrichment: enrichment,
	})

	got, ok := ChunkWrittenFromProto(e.ToProto()).(*Chunk)
	require.True(t, ok)
	assert.Equal(t, "exec_1", got.ExecutionId)
	assert.Equal(t, int32(3), got.ChunkNumber)
	require.NotNil(t, got.RawFile)
	assert.Equal(t, "/data/a.csv", got.RawFile.Path)
	assert.Equal(t, "s3://bucket/a.csv", got.RawFile.OriginalName)
	assert.Equal(t, "delimited", got.RawFile.FormatType)
	assert.Equal(t, []string{"delim=','", "header=true"}, got.RawFile.ReadOptions)
	require.NotNil(t, got.RawFile.SourceEnrichment)
	assert.Equal(t, "123", got.RawFile.SourceEnrichment.Metadata["account"])
	assert.Equal(t, "/data/a.csv", got.RawFile.SourceEnrichment.ResolveSourceLocation())
}

// A JSONL chunk the plugin wrote carries no raw file, and a raw file with no source details sends none
func TestChunk_WithoutRawFileOrEnrichment(t *testing.T) {
	got, ok := ChunkWrittenFromProto(NewChunkEvent("exec_1", 0).ToProto()).(*Chunk)
	require.True(t, ok)
	assert.Nil(t, got.RawFile)

	p := NewRawFileChunkEvent("exec_1", 0, &RawFile{Path: "/data/a.jsonl", FormatType: "jsonl"}).ToProto()
	assert.Nil(t, p.GetChunkWrittenEvent().RawFile.SourceEnrichment)
	got, ok = ChunkWrittenFromProto(p).(*Chunk)
	require.True(t, ok)
	require.NotNil(t, got.RawFile)
	assert.Nil(t, got.RawFile.SourceEnrichment)
}
