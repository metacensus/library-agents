package agent

import (
	"bytes"
	"cmp"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/metacensus/library-api/go/kit"
	"go.temporal.io/sdk/temporal"

	pb "github.com/metacensus/library-agents/gen/agent/v1"
)

// openAIProvider is the name of the provider serving OpenAI's models through
// its Chat Completions endpoint.
const openAIProvider = "openai"

const openAIBaseURL = "https://api.openai.com"

// insufficientQuota is error.code of the 429 OpenAI answers when the account
// is out of quota or credit, which no retry lifts.
const insufficientQuota = "insufficient_quota"

// openAIMaxRead bounds the reply a call reads.
const openAIMaxRead = 32 << 20

// OpenAI serves OpenAI's models through Chat Completions, one stateless
// request per call with the key it is given sent as a bearer token. It reads
// nothing from the environment.
type OpenAI struct {
	client *http.Client
	name   string
	// baseURL and path make the endpoint a call posts to.
	baseURL, path string
	// refuseZdr fails a zdr route, where the host's retention is unknown.
	refuseZdr bool
	// timeout bounds a call whose route sets none.
	timeout time.Duration
}

// NewOpenAI is the provider named openai. A model is named by its maker's id,
// as in gpt-5, sent as it is; effort is sent as reasoning_effort, with max as
// xhigh, and maxOutput as max_completion_tokens.
func NewOpenAI() *OpenAI {
	return newOpenAI(callTimeout, openAIBaseURL)
}

func newOpenAI(timeout time.Duration, baseURL string) *OpenAI {
	return &OpenAI{client: kit.NewClient(maxCallTimeout), name: openAIProvider, baseURL: baseURL, path: "/v1/chat/completions", timeout: timeout}
}

// NewOpenAICompatibleAs is a provider of any host serving Chat Completions,
// such as OpenRouter at https://openrouter.ai/api/v1, under its own name and
// so its own key file. The call posts to baseURL and /chat/completions, and
// sends the key as a bearer token. The name is letters, digits, - and _, and
// is none of anthropic, openai, openrouter or openrouter- and a suffix, in any
// case, with - and _ alike, as its key file variable spells them;
// baseURL is https with a host and no userinfo, query or fragment.
//
// A reply is never followed to another URL, since the key would go with it: a
// redirect fails, unretried, as Rejected. A route marked zdr is refused, as
// BadRoute, since the adapter cannot know what the host retains. Its reply
// names a model and no endpoint, so served.endpoint is empty.
func NewOpenAICompatibleAs(name, baseURL string) (*OpenAI, error) {
	return newOpenAICompatible(name, baseURL, callTimeout, kit.NewClient(maxCallTimeout))
}

func newOpenAICompatible(name, baseURL string, timeout time.Duration, client *http.Client) (*OpenAI, error) {
	key := strings.ToUpper(strings.ReplaceAll(name, "-", "_"))
	if !providerName.MatchString(name) || key == "ANTHROPIC" || key == "OPENAI" || key == "OPENROUTER" || strings.HasPrefix(key, "OPENROUTER_") {
		return nil, fmt.Errorf("openai-compatible provider %q: a name is letters, digits, - and _, and none of anthropic, openai, openrouter or openrouter-<suffix>", name)
	}
	u, err := url.Parse(baseURL)
	if err != nil || u.Scheme != "https" || u.Hostname() == "" || u.User != nil || u.RawQuery != "" || u.ForceQuery || u.Fragment != "" || strings.Contains(baseURL, "#") {
		return nil, fmt.Errorf("openai-compatible provider %q: the base URL is https with a host and no userinfo, query or fragment", name)
	}
	c := *client
	c.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	return &OpenAI{client: &c, name: name, baseURL: strings.TrimRight(baseURL, "/"), path: "/chat/completions", refuseZdr: true, timeout: timeout}, nil
}

func (o *OpenAI) Name() string { return o.name }

type oaiRequest struct {
	Model               string       `json:"model"`
	Messages            []oaiMessage `json:"messages"`
	Tools               []oaiTool    `json:"tools,omitempty"`
	ReasoningEffort     string       `json:"reasoning_effort,omitempty"`
	MaxCompletionTokens int64        `json:"max_completion_tokens"`
}

type oaiMessage struct {
	Role       string        `json:"role"`
	Content    any           `json:"content,omitempty"`
	ToolCalls  []oaiToolCall `json:"tool_calls,omitempty"`
	ToolCallID string        `json:"tool_call_id,omitempty"`
}

type oaiPart struct {
	Type     string    `json:"type"`
	Text     string    `json:"text,omitempty"`
	ImageURL *oaiImage `json:"image_url,omitempty"`
}

type oaiImage struct {
	URL string `json:"url"`
}

type oaiToolCall struct {
	ID       string `json:"id"`
	Type     string `json:"type"`
	Function struct {
		Name      string `json:"name"`
		Arguments string `json:"arguments"`
	} `json:"function"`
}

type oaiTool struct {
	Type     string `json:"type"`
	Function struct {
		Name        string         `json:"name"`
		Description string         `json:"description"`
		Parameters  map[string]any `json:"parameters"`
	} `json:"function"`
}

type oaiResponse struct {
	Model   string `json:"model"`
	Choices []struct {
		FinishReason string `json:"finish_reason"`
		Message      struct {
			Content   string        `json:"content"`
			Refusal   string        `json:"refusal"`
			ToolCalls []oaiToolCall `json:"tool_calls"`
		} `json:"message"`
	} `json:"choices"`
	Usage struct {
		PromptTokens        int64 `json:"prompt_tokens"`
		CompletionTokens    int64 `json:"completion_tokens"`
		PromptTokensDetails struct {
			CachedTokens int64 `json:"cached_tokens"`
		} `json:"prompt_tokens_details"`
	} `json:"usage"`
}

// CallModel sends the whole context and returns the next assistant message,
// once: the workflow owns the loop and its retries. OpenAI caches a repeated
// prefix by itself, so the request asks for nothing.
func (o *OpenAI) CallModel(ctx context.Context, key string, req *pb.CallModelInput) (*pb.CallModelOutput, error) {
	messages, err := oaiMessages(req.GetContext())
	if err != nil {
		return nil, temporal.NewNonRetryableApplicationError("bad context", "BadContext", err)
	}
	tools, err := oaiTools(req.GetTools())
	if err != nil {
		return nil, temporal.NewNonRetryableApplicationError("bad tools", "BadTools", err)
	}
	effort := req.GetEffort()
	if effort == "max" {
		effort = "xhigh"
	}
	body, err := json.Marshal(oaiRequest{
		Model: req.GetModel(), Messages: messages, Tools: tools, ReasoningEffort: effort,
		MaxCompletionTokens: int64(cmp.Or(req.GetMaxOutput(), defaultMaxOutput)),
	})
	if err != nil {
		return nil, temporal.NewNonRetryableApplicationError("bad request", "BadContext", err)
	}
	if o.refuseZdr && req.GetZdr() {
		return nil, temporal.NewNonRetryableApplicationError(
			fmt.Sprintf("%s cannot enforce zero data retention", o.name), "BadRoute", nil)
	}
	bounded, cancel := context.WithTimeout(ctx, attemptBound(req, o.timeout))
	defer cancel()
	httpReq, err := http.NewRequestWithContext(bounded, http.MethodPost, o.baseURL+o.path, bytes.NewReader(body))
	if err != nil {
		return nil, temporal.NewNonRetryableApplicationError("bad request", "BadContext", err)
	}
	httpReq.Header.Set("Authorization", "Bearer "+key)
	httpReq.Header.Set("Content-Type", "application/json")
	resp, err := o.client.Do(httpReq)
	if err != nil {
		if ctx.Err() != nil {
			return nil, err
		}
		return nil, temporal.NewApplicationErrorWithOptions("model unreachable", UnavailableType, temporal.ApplicationErrorOptions{Cause: err})
	}
	defer resp.Body.Close() //nolint:errcheck // the reply is read
	raw, err := kit.ReadAll(resp.Body, openAIMaxRead)
	if err != nil {
		if ctx.Err() != nil {
			return nil, err
		}
		return nil, temporal.NewApplicationErrorWithOptions("model unreachable", UnavailableType, temporal.ApplicationErrorOptions{Cause: err})
	}
	if resp.StatusCode >= 300 && resp.StatusCode < 400 {
		return nil, temporal.NewNonRetryableApplicationError(
			fmt.Sprintf("%s redirected the call: %s", o.name, resp.Status), "Rejected", nil)
	}
	if resp.StatusCode != http.StatusOK {
		return nil, oaiStatusError(o.name, resp, raw)
	}
	var out oaiResponse
	if err := json.Unmarshal(raw, &out); err != nil || len(out.Choices) == 0 {
		return nil, temporal.NewNonRetryableApplicationError("reply unreadable", "Rejected", cmp.Or(err, errors.New("no choice")))
	}
	if suffix, ok := strings.CutPrefix(out.Model, req.GetModel()); !ok || !openAISnapshot.MatchString(suffix) {
		return nil, temporal.NewNonRetryableApplicationError(
			fmt.Sprintf("model served: %s, not %s", out.Model, req.GetModel()), "ModelMismatch", nil)
	}
	choice := out.Choices[0]
	switch {
	case choice.Message.Refusal != "" || choice.FinishReason == "content_filter":
		return nil, temporal.NewNonRetryableApplicationError(
			fmt.Sprintf("model refused: %s", choice.Message.Refusal), "Refusal", nil, Refusal{})
	case choice.FinishReason != "stop" && choice.FinishReason != "tool_calls":
		return nil, temporal.NewNonRetryableApplicationError(
			fmt.Sprintf("model stopped: %s", choice.FinishReason), "Truncated", nil)
	}
	reply := &pb.Message{Role: "assistant", Content: choice.Message.Content}
	for _, c := range choice.Message.ToolCalls {
		reply.ToolCalls = append(reply.ToolCalls, &pb.ToolCall{Id: c.ID, Name: c.Function.Name, Input: c.Function.Arguments})
	}
	cached := min(max(out.Usage.PromptTokensDetails.CachedTokens, 0), max(out.Usage.PromptTokens, 0))
	return &pb.CallModelOutput{Reply: reply, Served: &pb.Served{Model: out.Model}, Usage: &pb.Usage{
		InputTokens:          uint64(max(out.Usage.PromptTokens, 0) - cached),
		CacheReadInputTokens: uint64(cached),
		OutputTokens:         uint64(max(out.Usage.CompletionTokens, 0)),
	}}, nil
}

// openAISnapshot is what follows a model's id in the id a reply names: nothing,
// or the snapshot's date, as gpt-5-2025-08-07.
var openAISnapshot = regexp.MustCompile(`^(-\d{4}-\d{2}-\d{2})?$`)

// oaiStatusError decides by status, as requestError does: a spent quota
// fails at once, a 429 or 5xx is retryable, a 401, 403 or 404 rejects the route.
func oaiStatusError(name string, resp *http.Response, raw []byte) error {
	var body struct {
		Error struct {
			Code    any    `json:"code"`
			Message string `json:"message"`
		} `json:"error"`
	}
	_ = json.Unmarshal(raw, &body) //nolint:errcheck // a body not of this shape holds no code
	err := fmt.Errorf("%s: %s: %s", name, resp.Status, body.Error.Message)
	status := resp.StatusCode
	switch {
	case status == http.StatusTooManyRequests && body.Error.Code == insufficientQuota:
		return temporal.NewNonRetryableApplicationError("spend limit reached", SpendLimitType, err)
	case status == http.StatusTooManyRequests || status >= http.StatusInternalServerError:
		seconds, _ := strconv.Atoi(resp.Header.Get("Retry-After")) //nolint:errcheck // a Retry-After that is absent or not seconds gives no hint, zero
		return temporal.NewApplicationErrorWithOptions("model unavailable", UnavailableType, temporal.ApplicationErrorOptions{
			Cause: err, NextRetryDelay: time.Duration(seconds) * time.Second,
		})
	case status == http.StatusUnauthorized || status == http.StatusForbidden || status == http.StatusNotFound:
		return temporal.NewNonRetryableApplicationError("route rejected", RouteRejectedType, err)
	default:
		return temporal.NewNonRetryableApplicationError("request rejected", "Rejected", err)
	}
}

// oaiMessages maps the agent's context onto Chat Completions turns: system
// messages as system, tool turns as tool messages, and a tool output's image
// as a user turn after them, as a tool message holds text alone.
func oaiMessages(c *pb.Context) ([]oaiMessage, error) {
	var messages []oaiMessage
	for _, m := range c.GetMessages() {
		switch m.GetRole() {
		case "system", "user":
			messages = append(messages, oaiMessage{Role: m.GetRole(), Content: m.GetContent()})
		case "assistant":
			msg := oaiMessage{Role: "assistant", Content: m.GetContent()}
			for _, call := range m.GetToolCalls() {
				tc := oaiToolCall{ID: call.GetId(), Type: "function"}
				tc.Function.Name, tc.Function.Arguments = call.GetName(), call.GetInput()
				msg.ToolCalls = append(msg.ToolCalls, tc)
			}
			messages = append(messages, msg)
		case "tool":
			var images []oaiPart
			for _, out := range m.GetToolOutputs() {
				text := out.GetOutput()
				if out.GetError() {
					text = "error: " + text
				}
				messages = append(messages, oaiMessage{Role: "tool", ToolCallID: out.GetToolCallId(), Content: text})
				if img := out.GetImage(); img != nil {
					images = append(images, oaiPart{Type: "image_url", ImageURL: &oaiImage{
						URL: "data:" + img.GetMediaType() + ";base64," + base64.StdEncoding.EncodeToString(img.GetData()),
					}})
				}
			}
			if len(images) > 0 {
				messages = append(messages, oaiMessage{Role: "user", Content: images})
			}
		default:
			return nil, fmt.Errorf("unknown role %q", m.GetRole())
		}
	}
	return messages, nil
}

func oaiTools(t *pb.Tools) ([]oaiTool, error) {
	var tools []oaiTool
	for _, tool := range t.GetTools() {
		var schema map[string]any
		if err := json.Unmarshal([]byte(tool.GetInputSchema()), &schema); err != nil {
			return nil, fmt.Errorf("tool %s: %w", tool.GetName(), err)
		}
		for _, keyword := range []string{"oneOf", "anyOf", "allOf"} {
			if _, ok := schema[keyword]; ok {
				return nil, fmt.Errorf("tool %s: the API refuses a top-level %s", tool.GetName(), keyword)
			}
		}
		schema["type"] = "object"
		ot := oaiTool{Type: "function"}
		ot.Function.Name, ot.Function.Description, ot.Function.Parameters = tool.GetName(), tool.GetDescription(), schema
		tools = append(tools, ot)
	}
	return tools, nil
}
