package main

import (
	"encoding/json"
	"testing"

	"github.com/metacubex/mihomo/adapter/outboundgroup"
)

func TestHandleAvoidedProxies(t *testing.T) {
	outboundgroup.ClearAvoidedProxies()
	defer outboundgroup.ClearAvoidedProxies()

	if errMsg := handleSetProxyAvoided(`{"proxy-name":"HK-01","avoided":true}`); errMsg != "" {
		t.Fatalf("handleSetProxyAvoided add failed: %s", errMsg)
	}

	var list []string
	if err := json.Unmarshal([]byte(handleGetAvoidedProxies()), &list); err != nil {
		t.Fatalf("unmarshal avoided list failed: %v", err)
	}
	if len(list) != 1 || list[0] != "HK-01" {
		t.Fatalf("avoided list = %v, want [HK-01]", list)
	}

	if errMsg := handleSetProxyAvoided(`{"proxy-name":"HK-01","avoided":false}`); errMsg != "" {
		t.Fatalf("handleSetProxyAvoided remove failed: %s", errMsg)
	}
	if len(outboundgroup.AvoidedProxies()) != 0 {
		t.Fatalf("expected empty avoided list after removal, got %v", outboundgroup.AvoidedProxies())
	}
}
