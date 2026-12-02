package history

import (
	"bytes"
	"math"
	"reflect"
	"strings"
	"testing"
)

func TestBank(t *testing.T) {
	ops := []OpRecord{
		{Op: OpTransfer, Status: StatusOK, From: "a0", To: "a1", Amount: 5, CallNS: 1, ReturnNS: 2},
		{Op: OpReadAll, Status: StatusOK, Balances: map[string]int64{"a1": 255, "a0": 245}, CallNS: 3, ReturnNS: 4},
		{Op: OpReadAll, Status: StatusInfo, CallNS: 5, ReturnNS: 6},
	}
	if v := CheckBank(ops, 2, 250, false); v != nil {
		t.Fatalf("valid history: %+v", v)
	}
	body, err := WriteJSONL(ops)
	if err != nil {
		t.Fatal(err)
	}
	decoded, err := ReadJSONL(bytes.NewReader(body))
	if err != nil || !reflect.DeepEqual(decoded, ops) {
		t.Fatalf("round trip: %+v, %v", decoded, err)
	}
	edn := string(WriteEDN(ops, nil))
	for _, want := range []string{
		`:f :transfer, :value {:from "a0", :to "a1", :amount 5}`,
		`:type :invoke, :f :read_all, :value nil`,
		`:type :ok, :f :read_all, :value {"a0" 245, "a1" 255}`,
	} {
		if !strings.Contains(edn, want) {
			t.Errorf("EDN missing %s:\n%s", want, edn)
		}
	}
}

func TestBank_Buggy(t *testing.T) {
	for _, tc := range []struct {
		name     string
		balances map[string]int64
		sum      string
		reason   string
	}{
		{"fractured read", map[string]int64{"a0": 250, "a1": 260}, "510", "bank_conservation"},
		{"overdraft", map[string]int64{"a0": -10, "a1": 510}, "500", "bank_negative"},
		{"missing account", map[string]int64{"a0": 500}, "500", "bank_conservation"},
		{"extra account", map[string]int64{"a0": 250, "a1": 250, "extra": 0}, "500", "bank_conservation"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ops := []OpRecord{{Op: OpReadAll, Status: StatusOK, Target: "node-0", Balances: tc.balances}}
			v := CheckBank(ops, 2, 250, false)
			if v == nil || v.Reason != tc.reason || v.ObservedSum.String() != tc.sum ||
				v.ExpectedSum.String() != "500" || !reflect.DeepEqual(v.Op, ops[0]) {
				t.Fatalf("violation: %+v", v)
			}
			if tc.reason == "bank_negative" {
				if v.NegativeAccount == nil || *v.NegativeAccount != "a0" {
					t.Fatalf("negative account: %+v", v)
				}
				if v := CheckBank(ops, 2, 250, true); v != nil {
					t.Fatalf("overdraft allowed: %+v", v)
				}
			}
		})
	}
}

func TestBankSumDoesNotWrap(t *testing.T) {
	ops := []OpRecord{{Op: OpReadAll, Status: StatusOK, Balances: map[string]int64{"a0": -1, "a1": -1}}}
	v := CheckBank(ops, 2, math.MaxInt64, true)
	if v == nil || v.Reason != "bank_conservation" || v.ExpectedSum.String() != "18446744073709551614" {
		t.Fatalf("violation: %+v", v)
	}
}
