package http

import (
	"os"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gopkg.in/yaml.v3"

	"github.com/BCBP-SOLUTIONS-FZC-LLC/platform-gincommon/v2/pkg/problem"
)

type specSchemas struct {
	Components struct {
		Schemas map[string]any `yaml:"schemas"`
	} `yaml:"components"`
}

func loadSpecSchemas(t *testing.T, raw []byte) map[string]any {
	t.Helper()
	var doc specSchemas
	require.NoError(t, yaml.Unmarshal(raw, &doc))
	return doc.Components.Schemas
}

func TestOpenAPI_ProblemSchemasAreTheSharedLibraryCopy(t *testing.T) {
	shared := loadSpecSchemas(t, problem.OpenAPIComponents())
	raw, err := os.ReadFile(openAPISpec)
	require.NoError(t, err)
	schemas := loadSpecSchemas(t, raw)

	for _, name := range []string{"ProblemDetails", "ValidationError"} {
		require.Contains(t, shared, name)
		assert.Equal(t, shared[name], schemas[name], "%s must be platform-gincommon's copy", name)
	}
}

func TestOpenAPI_EveryErrorResponseIsTheSharedProblem(t *testing.T) {
	raw, err := os.ReadFile(openAPISpec)
	require.NoError(t, err)
	var doc struct {
		Paths map[string]map[string]struct {
			Responses map[string]struct {
				Content map[string]struct {
					Schema struct {
						Ref string `yaml:"$ref"`
					} `yaml:"schema"`
				} `yaml:"content"`
			} `yaml:"responses"`
		} `yaml:"paths"`
	}
	require.NoError(t, yaml.Unmarshal(raw, &doc))

	for path, ops := range doc.Paths {
		for method, op := range ops {
			for status, resp := range op.Responses {
				if status < "400" {
					continue
				}
				assert.Len(t, resp.Content, 1, "%s %s %s has one media type", method, path, status)
				media, ok := resp.Content["application/problem+json"]
				if assert.True(t, ok, "%s %s %s is application/problem+json", method, path, status) {
					assert.Equal(t, "#/components/schemas/ProblemDetails", media.Schema.Ref, "%s %s %s", method, path, status)
				}
			}
		}
	}
}
