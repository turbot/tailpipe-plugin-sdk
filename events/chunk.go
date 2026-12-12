package events

import (
	"github.com/turbot/tailpipe-plugin-sdk/grpc/proto"
	"github.com/turbot/tailpipe-plugin-sdk/schema"
)

type Chunk struct {
	Base
	ExecutionId string
	ChunkNumber int32
	// RawFile is set when the chunk is a raw CSV (delimited) or JSONL file for the CLI to convert,
	// rather than a JSONL file the plugin wrote
	RawFile *RawFile
}

// RawFile is a raw CSV (delimited) or JSONL file which the CLI converts itself
type RawFile struct {
	// the path of the file on disk, as the source downloaded it
	Path string
	// the name of the artifact at its source
	OriginalName string
	// the format type (delimited or jsonl)
	FormatType string
	// the options for DuckDB's read_csv or read_json, each written as name=value
	ReadOptions []string
	// the source details for every row of the file
	SourceEnrichment *schema.SourceEnrichment
}

func NewChunkEvent(executionId string, chunkNumber int32) *Chunk {
	return &Chunk{
		ExecutionId: executionId,
		ChunkNumber: chunkNumber,
	}
}

// NewRawFileChunkEvent creates a chunk event for a raw file which the CLI converts itself
func NewRawFileChunkEvent(executionId string, chunkNumber int32, rawFile *RawFile) *Chunk {
	return &Chunk{
		ExecutionId: executionId,
		ChunkNumber: chunkNumber,
		RawFile:     rawFile,
	}
}

func ChunkWrittenFromProto(e *proto.Event) Event {
	event := e.GetChunkWrittenEvent()
	return &Chunk{
		ExecutionId: event.ExecutionId,
		ChunkNumber: event.ChunkNumber,
		RawFile:     rawFileFromProto(event.RawFile),
	}
}

// ToProto converts the event to a proto.Event
func (r *Chunk) ToProto() *proto.Event {
	return &proto.Event{
		Event: &proto.Event_ChunkWrittenEvent{
			ChunkWrittenEvent: &proto.EventChunkWritten{
				ExecutionId: r.ExecutionId,
				ChunkNumber: r.ChunkNumber,
				RawFile:     r.RawFile.toProto(),
			},
		},
	}
}

func (f *RawFile) toProto() *proto.RawFile {
	if f == nil {
		return nil
	}
	res := &proto.RawFile{
		Path:         f.Path,
		OriginalName: f.OriginalName,
		FormatType:   f.FormatType,
		ReadOptions:  f.ReadOptions,
	}
	if f.SourceEnrichment != nil {
		res.SourceEnrichment = f.SourceEnrichment.ToProto()
	}
	return res
}

func rawFileFromProto(p *proto.RawFile) *RawFile {
	if p == nil {
		return nil
	}
	res := &RawFile{
		Path:         p.Path,
		OriginalName: p.OriginalName,
		FormatType:   p.FormatType,
		ReadOptions:  p.ReadOptions,
	}
	if p.SourceEnrichment != nil {
		res.SourceEnrichment = schema.SourceEnrichmentFromProto(p.SourceEnrichment)
	}
	return res
}
