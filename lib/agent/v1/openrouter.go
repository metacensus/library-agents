package agent

import (
	"net/http"
	"regexp"
	"strings"
	"time"

	"github.com/anthropics/anthropic-sdk-go/option"
)

// openRouterProvider is the name of the provider serving Anthropic's models
// through OpenRouter's Messages endpoint.
const openRouterProvider = "openrouter"

const openRouterBaseURL = "https://openrouter.ai/api"

// keyLimitSource is error.metadata.limit_source of the refusal OpenRouter
// answers when the call's key has spent its own limit, with 402 or 403.
const keyLimitSource = "openrouter_key_limit"

// openRouterPin is the request's provider field. It holds the request on
// Anthropic as the upstream, with no fallback: tool use is only guaranteed there.
var openRouterPin = map[string]any{"order": []string{"anthropic"}, "allow_fallbacks": false}

// NewOpenRouter is the provider for Anthropic's models served by OpenRouter,
// named openrouter. Its models are named by their maker's id, as in
// claude-opus-5-5, or as OpenRouter names them, as in anthropic/claude-opus-5.5,
// which is sent as it is. Its key is OpenRouter's, sent as a bearer token.
func NewOpenRouter() *Anthropic {
	return newOpenRouter(callTimeout)
}

func newOpenRouter(timeout time.Duration, opts ...option.RequestOption) *Anthropic {
	return newRouted(route{
		name:       openRouterProvider,
		auth:       option.WithAuthToken,
		request:    []option.RequestOption{option.WithJSONSet("provider", openRouterPin)},
		spent:      openRouterSpent,
		modelNamed: anthropicModel,
		wireModel:  openRouterModel,
	}, timeout, append([]option.RequestOption{option.WithBaseURL(openRouterBaseURL)}, opts...)...)
}

// openRouterSpent is a refusal from a spent budget: any 402, the key's limit
// or an account out of credit alike, which no retry lifts; a 403 only when it
// names the key limit.
func openRouterSpent(status int, body apiErrorBody) bool {
	return status == http.StatusPaymentRequired ||
		status == http.StatusForbidden && body.Metadata.LimitSource == keyLimitSource
}

var makerID = regexp.MustCompile(`^(claude-[a-z]+)-(\d+)(?:-(\d{1,2}))?(-\d{8})?$`)

// openRouterModel is OpenRouter's spelling of a model: the maker's id
// claude-opus-5-5 as anthropic/claude-opus-5.5 and claude-opus-4 as
// anthropic/claude-opus-4, and any other id as it is.
func openRouterModel(model string) string {
	m := makerID.FindStringSubmatch(model)
	if m == nil {
		return model
	}
	version := m[2]
	if m[3] != "" {
		version += "." + m[3]
	}
	return "anthropic/" + m[1] + "-" + version + m[4]
}

// anthropicModel is a model's Anthropic id, whether OpenRouter's
// anthropic/claude-opus-5.5 or the claude-opus-5-5 it answers with.
func anthropicModel(model string) string {
	return strings.ReplaceAll(strings.TrimPrefix(model, "anthropic/"), ".", "-")
}
