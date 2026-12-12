package parse

import (
	"strings"
	"testing"

	"github.com/hashicorp/hcl/v2"
	"github.com/turbot/tailpipe-plugin-sdk/types"
)

//
//func TestParseConfig(t *testing.T) {
//	hclBytes := []byte(`layout = <<EOT
//%%{TIMESTAMP_ISO8601:time_local} - %%{NUMBER:event_id} - %%{WORD:user} - \[%%{DATA:location}\] "%%{DATA:message}" %%{WORD:severity} "%%{DATA:additional_info}"
//EOT`)
//
//	_, diags := hclsyntax.ParseConfig(hclBytes, "filename", hcl.Pos{Line: 1, Column: 1})
//	slog.Info("diags", "diags", diags)
//
//}
//
//type customFormat struct {
//	// the layout of the log line
//	// NOTE that as will contain grok patterns, this property is included in constants.GrokConfigProperties
//	// meaning and '{' will be auto-escaped in the hcl
//	Layout string `hcl:"layout"`
//
//	// grok patterns to add to the grok parser used to parse the layout
//	Patterns map[string]string `hcl:"patterns,optional"`
//
//	// the roq schema must at the minimum provide mapping for the tp_timestamp field
//	Schema *schema.TableSchema `hcl:"schema,block"`
//}
//
//func (c customFormat) Validate() error {
//	return nil
//}
//
//func (c customFormat) Identifier() string {
//	return "custom"
//}
//
//func TestParseFormat(t *testing.T) {
//	type args struct {
//		hclBytes []byte
//	}
//	type testCase struct {
//		name    string
//		args    args
//		want    customFormat
//		wantErr bool
//	}
//	tests := []testCase{
//		{
//			name: "Test 1",
//			args: args{
//				hclBytes: []byte(`layout = "%%{TIMESTAMP_ISO8601:time_local} - %%{NUMBER:event_id} - %%{WORD:user} - \\[%%{DATA:location}\\] \"%%{DATA:message}\" %%{WORD:severity} \"%%{DATA:additional_info}\""`),
//			},
//			want: customFormat{
//				Layout: `%{TIMESTAMP_ISO8601:time_local} - %{NUMBER:event_id} - %{WORD:user} - \[%{DATA:location}\] "%{DATA:message}" %{WORD:severity} "%{DATA:additional_info}"`,
//			},
//		},
//	}
//	for _, tt := range tests {
//		t.Run(tt.name, func(t *testing.T) {
//			configData := &types.FormatConfigData{
//				ConfigDataImpl: &types.ConfigDataImpl{
//					Hcl:          tt.args.hclBytes,
//					InstanceType: "custom",
//				},
//			}
//			got, err := ParseConfig[*customFormat](configData)
//			if (err != nil) != tt.wantErr {
//				t.Errorf("ParseConfig() error = %v, wantErr %v", err, tt.wantErr)
//				return
//			}
//			if !reflect.DeepEqual(got, tt.want) {
//				t.Errorf("ParseConfig() got = %v, want %v", got, tt.want)
//			}
//		})
//	}
//}

//
//func Test_decodeHclBodyWithNestedStructs(t *testing.T) {
//	type args struct {
//		body     hcl.Body
//		evalCtx  *hcl.EvalContext
//		resource any
//	}
//	tests := []struct {
//		name      string
//		args      args
//		wantDiags hcl.Diagnostics
//	}{
//		// TODO: Add test cases.
//	}
//	for _, tt := range tests {
//		t.Run(tt.name, func(t *testing.T) {
//			if gotDiags := decodeHclBodyWithNestedStructs(tt.args.body, tt.args.evalCtx, tt.args.resource); !reflect.DeepEqual(gotDiags, tt.wantDiags) {
//				t.Errorf("decodeHclBodyWithNestedStructs() = %v, want %v", gotDiags, tt.wantDiags)
//			}
//		})
//	}
//}

// EmbeddedConfig stands in for a config struct embedded in a plugin's own, as ArtifactSourceConfigImpl is
type EmbeddedConfig struct {
	Remain     hcl.Body `hcl:",remain"`
	FileLayout *string  `hcl:"file_layout,optional"`
}

type testSourceConfig struct {
	// required to allow partial decoding
	Remain hcl.Body `hcl:",remain"`
	EmbeddedConfig
	Paths []string `hcl:"paths,optional"`
	Auth  *struct {
		Token string `hcl:"token"`
	} `hcl:"auth,block"`
}

func (c *testSourceConfig) Validate() error    { return nil }
func (c *testSourceConfig) Identifier() string { return "test" }

// testRequiredConfig has a required field, as the file source's paths is
type testRequiredConfig struct {
	Remain hcl.Body `hcl:",remain"`
	EmbeddedConfig
	Paths []string `hcl:"paths"`
}

func (c *testRequiredConfig) Validate() error    { return nil }
func (c *testRequiredConfig) Identifier() string { return "test" }

func TestParseConfigMisspeltRequiredField(t *testing.T) {
	data := types.NewSourceConfigData([]byte(`pathz = ["a"]`), hcl.Range{Filename: "config.tpc", Start: hcl.Pos{Line: 3, Column: 1}}, "test")
	_, err := ParseConfig[*testRequiredConfig](data)
	if err == nil {
		t.Fatal("ParseConfig() expected an error")
	}
	for _, want := range []string{`"pathz"`, "config.tpc:3"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("error %q does not contain %q", err, want)
		}
	}
}

func TestParseConfigUnknownFields(t *testing.T) {
	hclRange := hcl.Range{Filename: "config.tpc", Start: hcl.Pos{Line: 3, Column: 1, Byte: 0}}
	tests := []struct {
		name    string
		hcl     string
		wantErr []string
	}{
		{name: "valid fields", hcl: `paths = ["a"]`},
		{name: "valid field of an embedded struct", hcl: "paths = [\"a\"]\nfile_layout = \"x\""},
		{name: "valid block", hcl: "auth {\n token = \"t\"\n}"},
		{name: "no fields", hcl: ``},
		{name: "unknown field", hcl: `pathz = ["a"]`, wantErr: []string{`"pathz"`, "config.tpc:3"}},
		{
			name:    "unknown field beside valid ones",
			hcl:     "paths = [\"a\"]\nfile_layout = \"x\"\nbogus = 1",
			wantErr: []string{`"bogus"`, "config.tpc:5"},
		},
		{name: "unknown block", hcl: "extra {\n}", wantErr: []string{`"extra"`, "config.tpc:3"}},
		{name: "every unknown field is reported", hcl: "one = 1\ntwo = 2", wantErr: []string{`"one"`, `"two"`}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			data := types.NewSourceConfigData([]byte(tt.hcl), hclRange, "test")
			got, err := ParseConfig[*testSourceConfig](data)
			if len(tt.wantErr) == 0 {
				if err != nil {
					t.Fatalf("ParseConfig() unexpected error: %v", err)
				}
				if tt.hcl != "" && got == nil {
					t.Fatal("ParseConfig() returned no config")
				}
				return
			}
			if err == nil {
				t.Fatalf("ParseConfig() expected an error naming %v", tt.wantErr)
			}
			for _, want := range tt.wantErr {
				if !strings.Contains(err.Error(), want) {
					t.Errorf("error %q does not contain %q", err, want)
				}
			}
		})
	}
}

func TestParseConfigUnknownFieldsInConnectionAndFormat(t *testing.T) {
	for _, data := range []types.ConfigData{
		types.NewConnectionConfigData([]byte(`pathz = 1`), hcl.Range{Filename: "c.tpc"}, "test"),
		types.NewFormatConfigData([]byte(`pathz = 1`), hcl.Range{Filename: "c.tpc"}, "test"),
	} {
		err := ParseConfigIntoTarget(data, &testSourceConfig{})
		if err == nil || !strings.Contains(err.Error(), `"pathz"`) {
			t.Errorf("%s: expected an error naming pathz, got %v", data.GetConfigType(), err)
		}
	}
}
