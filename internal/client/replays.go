package client

import (
	"context"
	"net/url"
	"strconv"

	"github.com/CinarAksoy/Compute-Fabric/internal/eval"
)

type CreateReplayRequest struct {
	SourceType  string             `json:"source_type"`
	SourceID    string             `json:"source_id"`
	SideEffects string             `json:"side_effects"`
	Policy      *eval.ReplayPolicy `json:"policy,omitempty"`
}

type ListReplaysOptions struct {
	SourceType string
	SourceID   string
	Subject    string
	Limit      int
}

func (c *AgentClient) CreateReplay(ctx context.Context, idempotencyKey string, req CreateReplayRequest) (*eval.EvalReport, error) {
	if req.SideEffects == "" {
		req.SideEffects = eval.SideEffectsDisabled
	}
	var out eval.EvalReport
	if err := c.doJSON(ctx, "POST", "/v1/replays", idempotencyKey, req, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

func (c *AgentClient) ListReplays(ctx context.Context, opts ListReplaysOptions) (*eval.ReplayList, error) {
	params := url.Values{}
	if opts.SourceType != "" {
		params.Set("source_type", opts.SourceType)
	}
	if opts.SourceID != "" {
		params.Set("source_id", opts.SourceID)
	}
	if opts.Subject != "" {
		params.Set("subject", opts.Subject)
	}
	if opts.Limit > 0 {
		params.Set("limit", strconv.Itoa(opts.Limit))
	}
	path := "/v1/replays"
	if enc := params.Encode(); enc != "" {
		path += "?" + enc
	}
	var out eval.ReplayList
	if err := c.doJSON(ctx, "GET", path, "", nil, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

func (c *AgentClient) GetReplay(ctx context.Context, replayID string) (*eval.EvalReport, error) {
	var out eval.EvalReport
	if err := c.doJSON(ctx, "GET", "/v1/replays/"+replayID, "", nil, &out); err != nil {
		return nil, err
	}
	return &out, nil
}
