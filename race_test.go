package fencing

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"slices"
	"testing"
	"time"
)

const (
	takeovers = 3000
	maxPause  = 300 * time.Microsecond // requested pause between check and insert
	maxDelay  = 4 * time.Millisecond   // the new owner starts at a random moment
)

type result struct {
	oldCommitted int
	broken       int
	pauses       []time.Duration // what the sleeps really took
}

// race lets an old owner (token 42) write in a loop while a new owner (token 43)
// takes over. A takeover is broken if the log then holds an old record that was
// not in the tail the new owner read, a repeated seq, or a last seq other than
// tail+3.
func race(t *testing.T, v Variant, n int) (r result) {
	t.Helper()
	ctx := context.Background()
	old, owner := connect(t), connect(t)
	for i := range n {
		res := fmt.Sprintf("race-%s-%d-%d", v.Name, time.Now().UnixNano(), i)
		exec1(t, owner, "INSERT INTO fence VALUES ($1, 42)", res)
		done := make(chan error, 1)
		go func() {
			for seq := int64(1); ; seq++ {
				err := Write(ctx, old, res, 42, seq, v.Lock, func() {
					start := time.Now()
					time.Sleep(rand.N(maxPause))
					r.pauses = append(r.pauses, time.Since(start))
				})
				if err != nil {
					done <- err
					return
				}
			}
		}()
		time.Sleep(rand.N(maxDelay))
		tail, err := v.Takeover.Run(ctx, owner, res, 43)
		if err != nil {
			t.Fatalf("takeover %d: %v", i, err)
		}
		for k := int64(1); k <= 3; k++ {
			if err := Write(ctx, owner, res, 43, tail+k, v.Lock, nil); err != nil {
				t.Fatalf("takeover %d, the new owner's write: %v", i, err)
			}
		}
		if err := <-done; !errors.Is(err, ErrRefused) {
			t.Fatalf("takeover %d: the old owner ended with %v, want a refusal", i, err)
		}
		var all, distinct, last, olds int64
		if err := owner.QueryRow(ctx, `SELECT count(*), count(DISTINCT seq), max(seq), count(*) FILTER (WHERE token = 42)
			FROM log WHERE resource_id = $1`, res).Scan(&all, &distinct, &last, &olds); err != nil {
			t.Fatal(err)
		}
		r.oldCommitted += int(olds)
		if olds != tail || all != distinct || last != tail+3 {
			r.broken++
		}
	}
	return r
}

func TestRace(t *testing.T) {
	var rows []string
	for _, v := range Variants {
		t.Run(v.Name, func(t *testing.T) {
			start := time.Now()
			r := race(t, v, takeovers)
			slices.Sort(r.pauses)
			rows = append(rows, fmt.Sprintf("| %s | %s | %d | %d | %d |", v.Name, v.Desc, takeovers, r.oldCommitted, r.broken))
			t.Logf("%d takeovers, %d old transactions committed, %d broken; pause p50 %v p99 %v; %v",
				takeovers, r.oldCommitted, r.broken, pct(r.pauses, 50), pct(r.pauses, 99), time.Since(start).Round(time.Second))
			// A must break, or the race proves nothing. C and E must not break.
			// B and D are reported as they come out.
			switch {
			case v.Name == "A" && r.broken == 0:
				t.Error("the race never happened without a lock: this run proves nothing")
			case (v.Name == "C" || v.Name == "E") && r.broken != 0:
				t.Errorf("%d broken takeovers", r.broken)
			}
		})
	}
	fmt.Println("\n| Run | Variant | Takeovers | Old transactions committed | Broken takeovers |\n|---|---|---|---|---|")
	for _, row := range rows {
		fmt.Println(row)
	}
}

func pct(sorted []time.Duration, p int) time.Duration {
	if len(sorted) == 0 {
		return 0
	}
	return sorted[(len(sorted)-1)*p/100].Round(time.Microsecond)
}
