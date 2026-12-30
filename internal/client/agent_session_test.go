package client

import (
	"encoding/json"
	"testing"
)

func TestUpdateAgentSessionRequestStateJSONEncoding(t *testing.T) {
	cases := []struct {
		name string
		req  UpdateAgentSessionRequest
		want string
	}{
		{"unchanged state omits state_json", UpdateAgentSessionRequest{ExpectedVersion: 3}, `{"expected_version":3}`},
		{"empty map clears state_json", UpdateAgentSessionRequest{ExpectedVersion: 3, StateJSON: map[string]any{}}, `{"expected_version":3,"state_json":{}}`},
		{"replacement state", UpdateAgentSessionRequest{ExpectedVersion: 4, State: "IDLE", StateJSON: map[string]any{"stage": "done"}}, `{"expected_version":4,"state":"IDLE","state_json":{"stage":"done"}}`},
	}
	for _, tc := range cases {
		raw, err := json.Marshal(tc.req)
		if err != nil {
			t.Fatal(err)
		}
		if string(raw) != tc.want {
			t.Errorf("%s: got %s want %s", tc.name, raw, tc.want)
		}
	}
}
