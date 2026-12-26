// Package ai asks a language model for the trend of a pair. It speaks the
// OpenAI chat completions protocol, which most providers offer.
package ai

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"
)

const (
	timeout   = 4 * time.Minute // reasoning models can take minutes
	maxReply  = 4 << 20
	maxReason = 200
)

// Config selects the provider and model.
type Config struct {
	BaseURL         string // without /chat/completions
	APIKey          string
	Model           string
	ReasoningEffort string // sent as is; empty = the provider's default
}

// Trend is the model's opinion.
type Trend struct {
	Direction  string  `json:"direction"`  // long, short, neutral
	Confidence float64 `json:"confidence"` // 0 to 1
	Reason     string  `json:"reason"`
}

// Client sends requests to one provider.
type Client struct {
	cfg  Config
	http *http.Client
}

// New creates a Client.
func New(cfg Config) *Client {
	cfg.BaseURL = strings.TrimRight(cfg.BaseURL, "/")
	return &Client{cfg: cfg, http: &http.Client{Timeout: timeout}}
}

// Model is the name of the model in use.
func (c *Client) Model() string { return c.cfg.Model }

const instructions = `你是加密货币永续合约的趋势分析员。根据用户给出的行情数据判断未来几小时到一天的趋势，供网格策略决定做多、做空还是双向。
要求：
- 只依据给出的数据，不要假设任何新闻或数据之外的信息。
- 切换方向会产生平仓成本。证据不充分，或多个周期互相矛盾时，选 neutral 或给出较低的 confidence。
- confidence 是 0 到 1 的小数，表示判断的把握；低于 0.6 时程序按双向处理。
只输出一个 JSON 对象：{"direction":"long|short|neutral","confidence":0.0,"reason":"不超过 80 字的中文理由"}`

const gridInstructions = `你是加密货币永续合约网格策略的参数顾问。根据用户给出的行情数据和统计，为新开的网格推荐参数。
要求：
- 只依据给出的数据，不要假设任何新闻或数据之外的信息。
- 网格靠价格来回波动赚钱，怕单边行情。横盘用 both；方向明确才用 long 或 short；不确定用 auto（由程序持续判断）。
- 以程序算出的参数为基准，有理由才调整。间距要明显高于来回手续费 0.04%。杠杆不能超过基准值。
- 清算区是模型估算值，只作参考。
只输出一个 JSON 对象：{"direction":"both|long|short|auto","spacing_pct":0.0,"levels":0,"leverage":0,"reason":"不超过 100 字的中文理由"}`

// Suggestion holds grid settings proposed by the model.
type Suggestion struct {
	Direction  string  `json:"direction"` // auto, both, long, short
	SpacingPct float64 `json:"spacing_pct"`
	Levels     int     `json:"levels"`
	Leverage   int     `json:"leverage"`
	Reason     string  `json:"reason"`
}

// Analyze returns the trend for the market data in prompt.
func (c *Client) Analyze(ctx context.Context, prompt string) (Trend, error) {
	content, err := c.ask(ctx, instructions, prompt)
	if err != nil {
		return Trend{}, err
	}
	return parse(content)
}

// Suggest returns grid settings for the market data in prompt.
func (c *Client) Suggest(ctx context.Context, prompt string) (Suggestion, error) {
	content, err := c.ask(ctx, gridInstructions, prompt)
	if err != nil {
		return Suggestion{}, err
	}
	var s Suggestion
	if err := decode(content, &s); err != nil {
		return Suggestion{}, err
	}
	s.Direction = strings.ToLower(strings.TrimSpace(s.Direction))
	switch s.Direction {
	case "auto", "both", "long", "short":
	default:
		return Suggestion{}, fmt.Errorf("模型返回的方向无效: %q", clean(s.Direction))
	}
	if s.SpacingPct <= 0 || s.Levels <= 0 || s.Leverage <= 0 {
		return Suggestion{}, errors.New("模型返回的参数不完整")
	}
	s.Reason = clean(s.Reason)
	return s, nil
}

// ask sends one question and returns the text of the answer.
func (c *Client) ask(ctx context.Context, system, prompt string) (string, error) {
	type message struct {
		Role    string `json:"role"`
		Content string `json:"content"`
	}
	body := map[string]interface{}{
		"model":           c.cfg.Model,
		"messages":        []message{{"system", system}, {"user", prompt}},
		"response_format": map[string]string{"type": "json_object"},
	}
	if c.cfg.ReasoningEffort != "" {
		body["reasoning_effort"] = c.cfg.ReasoningEffort
	}
	data, err := json.Marshal(body)
	if err != nil {
		return "", err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.cfg.BaseURL+"/chat/completions", bytes.NewReader(data))
	if err != nil {
		return "", err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+c.cfg.APIKey)
	resp, err := c.http.Do(req)
	if err != nil {
		return "", fmt.Errorf("请求模型失败: %w", err)
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(io.LimitReader(resp.Body, maxReply))
	if err != nil {
		return "", fmt.Errorf("读取模型回复失败: %w", err)
	}

	var reply struct {
		Choices []struct {
			FinishReason string  `json:"finish_reason"`
			Message      message `json:"message"`
		} `json:"choices"`
		Error *struct {
			Code    interface{} `json:"code"` // a string or a number, depending on the provider
			Message string      `json:"message"`
		} `json:"error"`
	}
	parseErr := json.Unmarshal(raw, &reply)
	if reply.Error != nil {
		return "", fmt.Errorf("模型接口报错（HTTP %d，代码 %v）: %s", resp.StatusCode, reply.Error.Code, clean(reply.Error.Message))
	}
	if resp.StatusCode != http.StatusOK {
		return "", fmt.Errorf("模型接口返回 HTTP %d", resp.StatusCode)
	}
	if parseErr != nil || len(reply.Choices) == 0 {
		return "", errors.New("模型接口的回复格式无法识别")
	}
	choice := reply.Choices[0]
	if choice.FinishReason != "" && choice.FinishReason != "stop" {
		return "", fmt.Errorf("模型没有完成回答（%s）", choice.FinishReason)
	}
	return choice.Message.Content, nil
}

// parse is strict: an answer that is not clearly valid must not move money.
func parse(content string) (Trend, error) {
	var t struct {
		Direction  string   `json:"direction"`
		Confidence *float64 `json:"confidence"`
		Reason     string   `json:"reason"`
	}
	if err := decode(content, &t); err != nil {
		return Trend{}, err
	}
	t.Direction = strings.ToLower(strings.TrimSpace(t.Direction))
	switch t.Direction {
	case "long", "short", "neutral":
	default:
		return Trend{}, fmt.Errorf("模型返回的方向无效: %q", clean(t.Direction))
	}
	if t.Confidence == nil || *t.Confidence < 0 || *t.Confidence > 1 {
		return Trend{}, errors.New("模型返回的把握程度无效")
	}
	return Trend{Direction: t.Direction, Confidence: *t.Confidence, Reason: clean(t.Reason)}, nil
}

func decode(content string, v interface{}) error {
	// Some models wrap the object in a code fence
	i, j := strings.Index(content, "{"), strings.LastIndex(content, "}")
	if i < 0 || j < i {
		return errors.New("模型没有返回 JSON")
	}
	if err := json.Unmarshal([]byte(content[i:j+1]), v); err != nil {
		return errors.New("模型返回的 JSON 无效")
	}
	return nil
}

// clean makes text from outside fit for logs and Telegram's HTML messages.
func clean(s string) string {
	s = strings.NewReplacer("<", "＜", ">", "＞", "&", "＆").Replace(strings.Join(strings.Fields(s), " "))
	if r := []rune(s); len(r) > maxReason {
		s = string(r[:maxReason]) + "…"
	}
	return s
}
