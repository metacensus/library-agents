package agent

import (
	"cmp"
	"encoding/json"
	"fmt"
	"net/http"
	"regexp"
	"strings"
	"time"

	"github.com/anthropics/anthropic-sdk-go"
	"github.com/anthropics/anthropic-sdk-go/option"
)

// openRouterProvider is the name of the provider serving Anthropic's models
// through OpenRouter's Messages endpoint. A second key is a second provider
// of the same adapter, named openrouter- and a suffix.
const openRouterProvider = "openrouter"

// isOpenRouter is whether name is openrouter or a second key's openrouter-<suffix>.
func isOpenRouter(name string) bool {
	return name == openRouterProvider || len(name) > len(openRouterProvider)+1 && strings.HasPrefix(name, openRouterProvider+"-") && providerName.MatchString(name)
}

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
//
// A call of a route marked zdr asks OpenRouter for strict zero data retention:
// only the route's endpoint, or anthropic where it names none, with no
// fallback and no data collection; the call fails as ModelMismatch where
// another endpoint served it, or where the reply names none.
func NewOpenRouter() *Anthropic {
	return newOpenRouter(callTimeout)
}

// NewOpenRouterAs is the same provider under another name, so a second key
// with its own key file serves routes cleared for fewer data classes. The
// name is openrouter- and a suffix of letters, digits, - and _.
func NewOpenRouterAs(name string) (*Anthropic, error) {
	if !isOpenRouter(name) || name == openRouterProvider {
		return nil, fmt.Errorf("openrouter provider %q: a name is openrouter- and a suffix of letters, digits, - and _", name)
	}
	p := newOpenRouter(callTimeout)
	p.via.name = name
	return p, nil
}

func newOpenRouter(timeout time.Duration, opts ...option.RequestOption) *Anthropic {
	return newRouted(route{
		name:       openRouterProvider,
		strict:     openRouterStrict,
		servedBy:   openRouterServedBy,
		auth:       option.WithAuthToken,
		request:    []option.RequestOption{option.WithJSONSet("provider", openRouterPin)},
		spent:      openRouterSpent,
		modelNamed: anthropicModel,
		wireModel:  openRouterModel,
	}, timeout, append([]option.RequestOption{option.WithBaseURL(openRouterBaseURL)}, opts...)...)
}

// upstream is the endpoint a call goes to where its route names none.
const upstream = "anthropic"

// openRouterStrict is the request's provider field for a zdr route: the one
// endpoint, no fallback, only endpoints with zero data retention, no data
// collection.
func openRouterStrict(endpoint string) option.RequestOption {
	tag := cmp.Or(endpoint, upstream)
	return option.WithJSONSet("provider", map[string]any{
		"order": []string{tag}, "only": []string{tag}, "allow_fallbacks": false, "zdr": true, "data_collection": "deny",
	})
}

// openRouterServedBy is the endpoint that served a reply, in OpenRouter's
// provider field; empty where the reply names none.
func openRouterServedBy(resp *anthropic.Message) string {
	var name string
	if raw, ok := resp.JSON.ExtraFields["provider"]; ok {
		_ = json.Unmarshal([]byte(raw.Raw()), &name) //nolint:errcheck // a field that is no string names no endpoint
	}
	return name
}

// endpointTag spells an endpoint's name as its tag: lower case, spaces as -.
func endpointTag(name string) string {
	return strings.ReplaceAll(strings.ToLower(strings.TrimSpace(name)), " ", "-")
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
