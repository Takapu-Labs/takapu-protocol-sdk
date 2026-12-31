package main

import (
	"fmt"
	"log"
	"strings"
	"testing"

	"github.com/Takapu-Labs/takapu-protocol-sdk/v2/pkg/oracle"
	"github.com/ethereum/go-ethereum/common"
)

func TestReportGasBatch(t *testing.T) {
	var out strings.Builder
	report := gasReporter(log.New(&out, "", 0), false, 1)
	status := oracle.GasStatus{Address: common.Address{9}, State: "ready", Nonce: 5, Outcome: "included"}
	for i := range uint64(4) {
		outcome := "reverted"
		if i == 3 {
			outcome = "included"
		}
		status.Consumed = append(status.Consumed, oracle.Consumption{Nonce: i + 1, Execution: oracle.Execution{TxHash: common.Hash{byte(10 + i)}, BlockHash: common.Hash{byte(40 + i)}, Height: 23 + i, Outcome: outcome}})
	}
	status.Corrections = []oracle.ExecutionCorrection{{Nonce: 0, Previous: oracle.Execution{TxHash: common.Hash{1}, Outcome: "included"}, Canonical: oracle.Execution{TxHash: common.Hash{2}, Height: 22, Outcome: "reverted"}}}
	report(0, 26, status)
	lines := strings.Split(strings.TrimSpace(out.String()), "\n")
	if len(lines) != 6 || !strings.Contains(lines[0], "gas reorg account=0") || !strings.Contains(lines[0], "oldResult=included") || !strings.Contains(lines[0], "newResult=reverted") {
		t.Fatal(lines)
	}
	for i, tx := range status.Consumed {
		want := fmt.Sprintf("gas execution account=0 address=%s consumedNonce=%d tx=%s block=%d/%s result=%s", status.Address, i+1, tx.TxHash, tx.Height, tx.BlockHash, tx.Outcome)
		if !strings.HasSuffix(lines[i+1], want) {
			t.Fatal(lines[i+1], want)
		}
	}
}
