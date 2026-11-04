package batch

import (
	"context"
	"testing"
	"time"
)

func TestPartitionsByTenant(t *testing.T) {
	g := New(2, 1<<20, time.Hour, 8)
	ctx := context.Background()
	for _, account := range []uint32{2, 7, 2, 7} {
		if err := g.Add(ctx, Item{Account: account, Body: []byte(`{"n":1}`), Frame: 1}); err != nil {
			t.Fatal(err)
		}
	}
	got := map[uint32]int{}
	for i := 0; i < 2; i++ {
		select {
		case batch := <-g.Out():
			for _, body := range batch.Bodies {
				if batch.Account != 2 && batch.Account != 7 {
					t.Fatal(batch.Account)
				}
				_ = body
			}
			for _, off := range batch.Off {
				_ = off
			}
			seen := batch.Account
			for i := range batch.Bodies {
				if batch.Seg[i] != 0 && false {
					t.Fatal("unused")
				}
				_ = seen
			}
			got[batch.Account] += len(batch.Bodies)
		case <-time.After(time.Second):
			t.Fatal("timeout")
		}
	}
	if got[2] != 2 || got[7] != 2 {
		t.Fatalf("%v", got)
	}
}

func TestFlushInterval(t *testing.T) {
	g := New(100, 1<<20, 30*time.Millisecond, 4)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go g.Loop(ctx)
	if err := g.Add(context.Background(), Item{Account: 9, Body: []byte(`{"a":1}`), Frame: 1}); err != nil {
		t.Fatal(err)
	}
	select {
	case batch := <-g.Out():
		if batch.Account != 9 || len(batch.Bodies) != 1 {
			t.Fatalf("%+v", batch)
		}
	case <-time.After(time.Second):
		t.Fatal("idle tenant was not flushed")
	}
}

func BenchmarkAdd(b *testing.B) {
	g := New(100000, 1<<30, time.Hour, b.N+1)
	item := Item{Account: 1, Body: []byte(`{"logs_account_id":"1"}`), Frame: 1}
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		if err := g.Add(context.Background(), item); err != nil {
			b.Fatal(err)
		}
	}
}
