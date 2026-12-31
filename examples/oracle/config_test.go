package main

import (
	"context"
	"encoding/json"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/Takapu-Labs/takapu-protocol-sdk/v2/pkg/oracle"
)

func TestExampleConfig(t *testing.T) {
	b, err := os.ReadFile("config.example.json")
	if err != nil {
		t.Fatal(err)
	}
	var c config
	if err = json.Unmarshal(b, &c); err != nil {
		t.Fatal(err)
	}
	if c.Schedule.BufferMS != 20 || c.GasPool.Size != 8 || c.GasPool.TrustDeadline {
		t.Fatal("unexpected scheduling or payer defaults")
	}
	t.Setenv("MAKER_FRAME_KEY", strings.Repeat("11", 32))
	t.Setenv("MAKER_GAS_MNEMONIC", "")
	cfg, err := c.publisherConfig(false, "", false)
	if err != nil || cfg.WSURL != c.WSURL || len(cfg.GasPool.Payers) != 0 {
		t.Fatal("invalid preview configuration", err)
	}
	c.GasPool.Minimum = "invalid"
	if _, err := c.publisherConfig(false, "", true); err == nil {
		t.Fatal("invalid minimum accepted")
	}
	t.Setenv("MAKER_GAS_MNEMONIC", strings.Repeat("abandon ", 11)+"about")
	c.GasPool.Minimum = "123"
	c.GasPool.TrustDeadline = true
	c.Schedule = oracle.Schedule{IntervalMS: 450, CutoffMS: 200, BufferMS: 20, ValidBlocks: 1}
	cfg, err = c.publisherConfig(false, "", true)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.APIKey != c.APIKey || !cfg.GasPool.TrustRelayerDeadline || cfg.GasPool.MinBalance.Int64() != 123 || len(cfg.GasPool.Payers) != c.GasPool.Size {
		t.Fatal("lost session or payer configuration")
	}
	if w := cfg.Schedule.Next(time.UnixMilli(179), 10); w.CutoffMS != 180 || w.Deadline != 11 {
		t.Fatal(w)
	}
}

func TestNullIsNotZero(t *testing.T) {
	err := consume(context.Background(), strings.NewReader("{\"slot\":1,\"ticks\":{\"1\":null}}"), new(oracle.Publisher))
	if err == nil || !strings.Contains(err.Error(), "null tick") {
		t.Fatal(err)
	}
}
