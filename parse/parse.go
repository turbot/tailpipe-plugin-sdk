package parse

import (
	"fmt"
	"sort"

	"github.com/hashicorp/hcl/v2"
	"github.com/hashicorp/hcl/v2/gohcl"
	"github.com/hashicorp/hcl/v2/hclsyntax"
	"github.com/turbot/go-kit/helpers"
	"github.com/turbot/pipe-fittings/v2/error_helpers"
	pf_parse "github.com/turbot/pipe-fittings/v2/parse"
	"github.com/turbot/pipe-fittings/v2/utils"
	"github.com/turbot/tailpipe-plugin-sdk/types"
	"github.com/zclconf/go-cty/cty"
	"github.com/zclconf/go-cty/cty/function"
	"log/slog"
)

// ParseConfig parses the HCL config and returns the struct
// Config is an interface that all configuration structs must implement
func ParseConfig[T types.Config](configData types.ConfigData) (T, error) {
	// Create a new instance of the target struct
	target := utils.InstanceOf[T]()
	// verify this config is of correct type
	// this ensures that the ConfigData type (the Identifier) matches the target type (the Identifier of the target)
	id := target.Identifier()
	if id != configData.Identifier() {
		return target, fmt.Errorf("invalid %s type '%s': expected '%s'", configData.GetConfigType(), configData.Identifier(), id)
	}
	err := ParseConfigIntoTarget(configData, target)
	return target, err
}

func ParseConfigIntoTarget(configData types.ConfigData, target types.Config) error {
	// Parse the config
	declRange := configData.GetRange()

	hclBytes := configData.GetHcl()

	file, diags := hclsyntax.ParseConfig(hclBytes, declRange.Filename, declRange.Start)
	if diags != nil && diags.HasErrors() {
		slog.Warn("failed to parse config", "config type", configData.GetConfigType(), "hcl", hclBytes)
		return fmt.Errorf("failed to parse %s config: %s", configData.GetConfigType(), diags)
	}

	// Create empty eval context
	evalCtx := &hcl.EvalContext{
		Variables: make(map[string]cty.Value),
		Functions: make(map[string]function.Function),
	}

	decodeDiags := decodeHclBodyWithNestedStructs(file.Body, evalCtx, target)
	diags = append(diags, decodeDiags...)
	// the config structs carry a `remain` field (so each nested struct can decode the same body),
	// which means gohcl does not reject a field that no struct has: check for those here.
	// This runs even when decoding failed: a misspelt required field fails the decode as "missing",
	// and the user needs to see the field they actually wrote
	diags = append(diags, unknownFieldDiags(file.Body, target)...)
	if diags.HasErrors() {
		return error_helpers.HclDiagsToError(fmt.Sprintf("Failed to decode %s config", configData.GetConfigType()), diags)
	}

	return nil
}

// decodeHclBodyWithNestedStructs decodes the hcl body into the target resource, also decoding into any nested structs
func decodeHclBodyWithNestedStructs(body hcl.Body, evalCtx *hcl.EvalContext, resource any) (diags hcl.Diagnostics) {
	defer func() {
		if r := recover(); r != nil {
			diags = append(diags, &hcl.Diagnostic{
				Severity: hcl.DiagError,
				Summary:  "unexpected error in decodeHclBodyWithNestedStructs",
				Detail:   helpers.ToError(r).Error()})
		}
	}()

	nestedStructs, moreDiags := pf_parse.GetNestedStructValsRecursive(resource)
	diags = append(diags, moreDiags...)

	moreDiags = gohcl.DecodeBody(body, evalCtx, resource)
	diags = append(diags, moreDiags...)

	for _, nestedStruct := range nestedStructs {
		moreDiags := gohcl.DecodeBody(body, evalCtx, nestedStruct)
		diags = append(diags, moreDiags...)
	}

	return diags
}

// unknownFieldDiags returns an error for each attribute or block in the body which matches no field of the resource
// or of any struct nested in it. The body is decoded once per struct, so a field is only unknown if none of them has it.
func unknownFieldDiags(body hcl.Body, resource any) (diags hcl.Diagnostics) {
	defer func() {
		if r := recover(); r != nil {
			diags = append(diags, &hcl.Diagnostic{
				Severity: hcl.DiagError,
				Summary:  "unexpected error in unknownFieldDiags",
				Detail:   helpers.ToError(r).Error()})
		}
	}()

	syntaxBody, ok := body.(*hclsyntax.Body)
	if !ok {
		// cannot list the fields of any other kind of body
		return nil
	}

	nestedStructs, moreDiags := pf_parse.GetNestedStructValsRecursive(resource)
	diags = append(diags, moreDiags...)

	known := make(map[string]struct{})
	for _, s := range append([]any{resource}, nestedStructs...) {
		schema, _ := gohcl.ImpliedBodySchema(s)
		for _, a := range schema.Attributes {
			known[a.Name] = struct{}{}
		}
		for _, b := range schema.Blocks {
			known[b.Type] = struct{}{}
		}
	}

	// the attributes are a map: report them in the order they appear in the file
	var unknown hcl.Diagnostics
	for _, a := range syntaxBody.Attributes {
		if _, ok := known[a.Name]; !ok {
			unknown = append(unknown, unknownFieldDiag("An argument", "argument", a.Name, a.NameRange))
		}
	}
	for _, b := range syntaxBody.Blocks {
		if _, ok := known[b.Type]; !ok {
			unknown = append(unknown, unknownFieldDiag("A block", "block", b.Type, b.TypeRange))
		}
	}
	sort.SliceStable(unknown, func(i, j int) bool {
		return unknown[i].Subject.Start.Byte < unknown[j].Subject.Start.Byte
	})
	return append(diags, unknown...)
}

func unknownFieldDiag(article, kind, name string, rng hcl.Range) *hcl.Diagnostic {
	return &hcl.Diagnostic{
		Severity: hcl.DiagError,
		Summary:  fmt.Sprintf("Unsupported %s", kind),
		Detail:   fmt.Sprintf("%s named \"%s\" is not expected here.", article, name),
		Subject:  &rng,
	}
}
