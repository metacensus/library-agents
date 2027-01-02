package agent

import (
	"cmp"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/anthropics/anthropic-sdk-go"
	"github.com/anthropics/anthropic-sdk-go/option"
	"github.com/anthropics/anthropic-sdk-go/packages/param"
	"github.com/metacensus/library-api/go/kit"
	"go.temporal.io/sdk/temporal"

	pb "github.com/metacensus/library-agents/gen/agent/v1"
)

// Anthropic is the built-in provider. Its client reads nothing from the
// environment: each call carries the key it is given.
type Anthropic struct {
	client anthropic.Client
	via    route
	// timeout bounds a call whose route sets none.
	timeout time.Duration
	// beat is told each event of a streaming reply as it arrives.
	beat func(context.Context)
}

// route is what a provider serving Anthropic's Messages API differs in: its
// name, how it sends the key, what it adds to each request, which of its
// refusals are a spent key limit, how it spells a model it serves, and how it
// spells the maker's id in a request. Where strict is set, a zdr call adds
// its option, and the call fails unless servedBy names the endpoint it asked for.
type route struct {
	name       string
	auth       func(key string) option.RequestOption
	request    []option.RequestOption
	spent      func(status int, body apiErrorBody) bool
	modelNamed func(string) string
	wireModel  func(string) string
	strict     func(endpoint string) option.RequestOption
	servedBy   func(*anthropic.Message) string
}

func anthropicRoute() route {
	return route{
		name:       builtinProvider,
		auth:       option.WithAPIKey,
		spent:      anthropicSpent,
		modelNamed: func(m string) string { return m },
		wireModel:  func(m string) string { return m },
	}
}

// callTimeout fails a call the API never answers before CallModel's
// schedule-to-close (proto/agent/v1/agent.proto), above the SDK's
// non-streaming estimate for MaxTokens. A non-streaming reply arrives whole,
// so the bound on the call is the bound on its answer. A route that sets a
// timeout replaces it, and one past it is served by a streaming request.
const callTimeout = 9 * time.Minute

func NewAnthropic() *Anthropic {
	return newAnthropic(callTimeout)
}

func newAnthropic(timeout time.Duration, opts ...option.RequestOption) *Anthropic {
	return newRouted(anthropicRoute(), timeout, opts...)
}

func newRouted(via route, timeout time.Duration, opts ...option.RequestOption) *Anthropic {
	return &Anthropic{via: via, timeout: timeout, beat: beatInActivity, client: anthropic.NewClient(append([]option.RequestOption{
		option.WithoutEnvironmentDefaults(),
		// Each call is bounded by its own context, so the client's bound is the longest a route may set.
		option.WithHTTPClient(kit.NewClient(maxCallTimeout)),
	}, opts...)...)}
}

func (a *Anthropic) Name() string { return a.via.name }

var snapshotSuffix = regexp.MustCompile(`^(-\d{8})?$`)

// defaultMaxOutput is the most tokens a reply may hold where a route sets none.
const defaultMaxOutput = 16000

// CallModel sends the whole context and returns the next assistant message.
// The workflow owns the loop and its retries, so this is one request, sent
// once, never a tool runner.
//
// The request asks for automatic caching: one top-level cache_control, which
// the API moves to the last cacheable block, so each turn of a growing
// conversation reads the turns before it from cache. The prefix renders as
// tools, system, then messages, all from req alone, so nothing that varies
// per call sits ahead of the breakpoint.
func (a *Anthropic) CallModel(ctx context.Context, key string, req *pb.CallModelInput) (*pb.CallModelOutput, error) {
	system, messages, err := toMessages(req.GetContext())
	if err != nil {
		return nil, temporal.NewNonRetryableApplicationError("bad context", "BadContext", err)
	}
	tools, err := toTools(req.GetTools())
	if err != nil {
		return nil, temporal.NewNonRetryableApplicationError("bad tools", "BadTools", err)
	}
	params := anthropic.MessageNewParams{
		Model:        a.via.wireModel(req.GetModel()),
		MaxTokens:    int64(cmp.Or(req.GetMaxOutput(), defaultMaxOutput)),
		System:       system,
		Messages:     messages,
		Tools:        tools,
		CacheControl: anthropic.NewCacheControlEphemeralParam(),
	}
	if req.GetEffort() != "" {
		params.OutputConfig = anthropic.OutputConfigParam{Effort: anthropic.OutputConfigEffort(req.GetEffort())}
	}
	opts := append([]option.RequestOption{a.via.auth(key), option.WithMaxRetries(0)}, a.via.request...)
	strict := req.GetZdr() && a.via.strict != nil
	if strict {
		opts = append(opts, a.via.strict(req.GetEndpoint()))
	}
	limit := attemptBound(req, a.timeout)
	bounded, cancel := context.WithTimeout(ctx, limit)
	defer cancel()
	var resp *anthropic.Message
	if limit > callTimeout {
		resp, err = a.stream(bounded, params, opts)
	} else {
		if req.GetMaxOutput() > 0 {
			// A route's own bound may pass what the SDK sends non-streaming; the call's bound is the bound on the call.
			opts = append(opts, option.WithRequestTimeout(limit))
		}
		resp, err = a.client.Messages.New(bounded, params, opts...)
	}
	if err != nil {
		// The call's own bound is no cancellation: another attempt may answer.
		return nil, a.requestError(ctx, err)
	}
	served := &pb.Served{Model: resp.Model}
	if a.via.servedBy != nil {
		served.Endpoint = a.via.servedBy(resp)
	}
	if suffix, ok := strings.CutPrefix(a.via.modelNamed(resp.Model), a.via.modelNamed(req.GetModel())); !ok || !snapshotSuffix.MatchString(suffix) {
		return nil, temporal.NewNonRetryableApplicationError(
			fmt.Sprintf("model served: %s, not %s", resp.Model, req.GetModel()), "ModelMismatch", nil)
	}

	if strict {
		if got, want := endpointTag(served.GetEndpoint()), endpointTag(cmp.Or(req.GetEndpoint(), upstream)); got != want {
			return nil, temporal.NewNonRetryableApplicationError(
				fmt.Sprintf("endpoint served: %q, not %s", got, want), "ModelMismatch", nil)
		}
	}

	reply := &pb.Message{Role: "assistant"}
	var text []string
	for _, block := range resp.Content {
		switch b := block.AsAny().(type) {
		case anthropic.TextBlock:
			text = append(text, b.Text)
		case anthropic.ToolUseBlock:
			reply.ToolCalls = append(reply.ToolCalls, &pb.ToolCall{Id: b.ID, Name: b.Name, Input: b.JSON.Input.Raw()})
		}
	}
	reply.Content = strings.Join(text, "\n")

	switch resp.StopReason {
	case anthropic.StopReasonToolUse, anthropic.StopReasonEndTurn:
		return &pb.CallModelOutput{Reply: reply, Served: served, Usage: &pb.Usage{
			InputTokens:              uint64(max(resp.Usage.InputTokens, 0)),
			CacheCreationInputTokens: uint64(max(resp.Usage.CacheCreationInputTokens, 0)),
			CacheReadInputTokens:     uint64(max(resp.Usage.CacheReadInputTokens, 0)),
			OutputTokens:             uint64(max(resp.Usage.OutputTokens, 0)),
		}}, nil
	case anthropic.StopReasonRefusal:
		return nil, temporal.NewNonRetryableApplicationError(
			fmt.Sprintf("model refused: %s", resp.StopDetails.Explanation), "Refusal", nil,
			Refusal{Category: string(resp.StopDetails.Category)})
	default:
		return nil, temporal.NewNonRetryableApplicationError(
			fmt.Sprintf("model stopped: %s", resp.StopReason), "Truncated", nil)
	}
}

// stream is one streaming request, read to its message_stop, heartbeating for
// each event as the reply arrives. A stream that ends without one is a dropped
// connection.
func (a *Anthropic) stream(ctx context.Context, params anthropic.MessageNewParams, opts []option.RequestOption) (*anthropic.Message, error) {
	events := a.client.Messages.NewStreaming(ctx, params, opts...)
	defer events.Close() //nolint:errcheck // the reply is read
	var msg anthropic.Message
	stopped := false
	for events.Next() {
		event := events.Current()
		if err := msg.Accumulate(event); err != nil {
			return nil, err
		}
		a.beat(ctx)
		stopped = stopped || event.Type == "message_stop"
	}
	if err := events.Err(); err != nil {
		return nil, err
	}
	if !stopped {
		return nil, io.ErrUnexpectedEOF
	}
	return &msg, nil
}

// spendLimitCode is error.details.error_code of the 429 the API answers when
// the organization's spend cap is reached. The SDK exposes no accessor for it.
const spendLimitCode = "enforced_spend_limit_reached"

// setLimitPrefix begins the message of the 400 the API answers at a spend
// limit set on the organization or a workspace, which carries no error code.
const setLimitPrefix = "You have reached your specified"

// requestError decides by status, and a call ended by its context stays the context's error, as a proxy's 5xx may carry no Anthropic error type.
// A spent budget does not recover by retrying, so it fails at once under a type of its own.
func (a *Anthropic) requestError(ctx context.Context, err error) error {
	var apiErr *anthropic.Error
	if !errors.As(err, &apiErr) {
		if ctx.Err() != nil {
			return err
		}
		// A dropped connection or the call's own timeout: another attempt may answer.
		return temporal.NewApplicationErrorWithOptions("model unreachable", UnavailableType, temporal.ApplicationErrorOptions{Cause: err})
	}
	body := errorBody(apiErr)
	switch {
	case a.via.spent(apiErr.StatusCode, body):
		return temporal.NewNonRetryableApplicationError("spend limit reached", SpendLimitType, err)
	case apiErr.StatusCode == http.StatusTooManyRequests || apiErr.StatusCode >= http.StatusInternalServerError:
		seconds, _ := strconv.Atoi(apiErr.Response.Header.Get("Retry-After")) //nolint:errcheck // a Retry-After that is absent or not seconds gives no hint, zero
		return temporal.NewApplicationErrorWithOptions("model unavailable", UnavailableType, temporal.ApplicationErrorOptions{
			Cause: err, NextRetryDelay: time.Duration(seconds) * time.Second,
		})
	case apiErr.StatusCode == http.StatusUnauthorized || apiErr.StatusCode == http.StatusForbidden || apiErr.StatusCode == http.StatusNotFound:
		return temporal.NewNonRetryableApplicationError("route rejected", RouteRejectedType, err)
	default:
		return temporal.NewNonRetryableApplicationError("request rejected", "Rejected", err)
	}
}

func anthropicSpent(status int, body apiErrorBody) bool {
	return status == http.StatusTooManyRequests && body.Details.ErrorCode == spendLimitCode ||
		status == http.StatusBadRequest && body.Type == "invalid_request_error" && strings.HasPrefix(body.Message, setLimitPrefix)
}

type apiErrorBody struct {
	Type    string `json:"type"`
	Message string `json:"message"`
	Details struct {
		ErrorCode string `json:"error_code"`
	} `json:"details"`
	Metadata struct {
		LimitSource string `json:"limit_source"`
	} `json:"metadata"`
}

func errorBody(apiErr *anthropic.Error) apiErrorBody {
	var body struct {
		Error apiErrorBody `json:"error"`
	}
	_ = json.Unmarshal([]byte(apiErr.RawJSON()), &body) //nolint:errcheck // a body not of this shape holds no type, message or code
	return body.Error
}

// toMessages maps the agent's context onto API turns: the system message to
// the system prompt, assistant turns with tool_use blocks, tool turns as
// user turns of tool_result blocks, an output's image after its text.
func toMessages(c *pb.Context) ([]anthropic.TextBlockParam, []anthropic.MessageParam, error) {
	var system []anthropic.TextBlockParam
	var messages []anthropic.MessageParam
	for _, m := range c.GetMessages() {
		switch m.GetRole() {
		case "system":
			system = append(system, anthropic.TextBlockParam{Text: m.GetContent()})
		case "user":
			messages = append(messages, anthropic.NewUserMessage(anthropic.NewTextBlock(m.GetContent())))
		case "assistant":
			var blocks []anthropic.ContentBlockParamUnion
			if m.GetContent() != "" {
				blocks = append(blocks, anthropic.NewTextBlock(m.GetContent()))
			}
			for _, call := range m.GetToolCalls() {
				blocks = append(blocks, anthropic.NewToolUseBlock(call.GetId(), json.RawMessage(call.GetInput()), call.GetName()))
			}
			messages = append(messages, anthropic.NewAssistantMessage(blocks...))
		case "tool":
			var blocks []anthropic.ContentBlockParamUnion
			for _, out := range m.GetToolOutputs() {
				blocks = append(blocks, toolResult(out))
			}
			messages = append(messages, anthropic.NewUserMessage(blocks...))
		default:
			return nil, nil, fmt.Errorf("unknown role %q", m.GetRole())
		}
	}
	return system, messages, nil
}

func toolResult(out *pb.ToolOutput) anthropic.ContentBlockParamUnion {
	block := anthropic.NewToolResultBlock(out.GetToolCallId(), out.GetOutput(), out.GetError())
	if img := out.GetImage(); img != nil {
		block.OfToolResult.Content = append(block.OfToolResult.Content, anthropic.ToolResultBlockParamContentUnion{
			OfImage: anthropic.NewImageBlockBase64(img.GetMediaType(), base64.StdEncoding.EncodeToString(img.GetData())).OfImage,
		})
	}
	return block
}

func toTools(t *pb.Tools) ([]anthropic.ToolUnionParam, error) {
	var tools []anthropic.ToolUnionParam
	for _, tool := range t.GetTools() {
		var schema map[string]json.RawMessage
		if err := json.Unmarshal([]byte(tool.GetInputSchema()), &schema); err != nil {
			return nil, fmt.Errorf("tool %s: %w", tool.GetName(), err)
		}
		for _, keyword := range []string{"oneOf", "anyOf", "allOf"} {
			if _, ok := schema[keyword]; ok {
				return nil, fmt.Errorf("tool %s: the API refuses a top-level %s", tool.GetName(), keyword)
			}
		}
		schema["type"] = json.RawMessage(`"object"`)
		tools = append(tools, anthropic.ToolUnionParam{OfTool: &anthropic.ToolParam{
			Name:        tool.GetName(),
			Description: anthropic.String(tool.GetDescription()),
			InputSchema: param.Override[anthropic.ToolInputSchemaParam](schema),
		}})
	}
	return tools, nil
}
