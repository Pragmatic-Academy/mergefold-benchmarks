package chain

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"time"
)

// LLM calls llmstub (../llmstub), the stub LLM a step requests in place of
// its 10 ms sleep when LLM_URL is set: one POST to its Claude endpoint,
// /v1/messages, reading the reply's text. llmstub answers at once, so the
// step's time is the round trip.
type LLM struct {
	url    string
	client *http.Client
}

// NewLLM returns a client for the llmstub at url, keeping up to
// 256 connections to it open between requests, more than the worker's
// activity slots.
func NewLLM(url string) *LLM {
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.MaxIdleConns = 256
	transport.MaxIdleConnsPerHost = 256
	return &LLM{url: url + "/v1/messages", client: &http.Client{Transport: transport, Timeout: 15 * time.Second}}
}

type llmRequest struct {
	Model     string       `json:"model"`
	MaxTokens int          `json:"max_tokens"`
	Messages  []llmMessage `json:"messages"`
}

type llmMessage struct {
	Role    string `json:"role"`
	Content string `json:"content"`
}

type llmReply struct {
	Content []struct {
		Type string `json:"type"`
		Text string `json:"text"`
	} `json:"content"`
}

// Complete asks llmstub about step and returns its reply's text.
func (l *LLM) Complete(step string) (string, error) {
	body, _ := json.Marshal(llmRequest{
		Model:     "llmstub",
		MaxTokens: 256,
		Messages:  []llmMessage{{Role: "user", Content: "Classify the ticket of step " + step}},
	})
	resp, err := l.client.Post(l.url, "application/json", bytes.NewReader(body))
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(resp.Body)
	if err != nil {
		return "", err
	}
	if resp.StatusCode != http.StatusOK {
		return "", fmt.Errorf("llmstub: %s: %s", resp.Status, data)
	}
	var reply llmReply
	if err := json.Unmarshal(data, &reply); err != nil {
		return "", err
	}
	if len(reply.Content) == 0 || reply.Content[0].Type != "text" {
		return "", fmt.Errorf("llmstub: no text block: %s", data)
	}
	return reply.Content[0].Text, nil
}
