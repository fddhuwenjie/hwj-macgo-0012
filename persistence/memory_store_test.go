package persistence

import (
	"context"
	"testing"
)

func TestMemoryStorePutGet(t *testing.T) {
	store := NewMemoryStore()
	ctx := context.Background()
	if err := store.Put(ctx, "test", "key", "value"); err != nil {
		t.Fatal(err)
	}
	val, err := store.Get(ctx, "test", "key")
	if err != nil {
		t.Fatal(err)
	}
	if val != "value" {
		t.Fatalf("expected value, got %v", val)
	}
}

func TestMemoryStoreTransaction(t *testing.T) {
	store := NewMemoryStore()
	ctx := context.Background()
	tx, err := store.BeginTx(ctx)
	if err != nil {
		t.Fatal(err)
	}
	tx.Put(ctx, "test", "k", "v")
	// 未提交前父存储无数据
	val, _ := store.Get(ctx, "test", "k")
	if val != nil {
		t.Fatalf("expected nil before commit, got %v", val)
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	val, _ = store.Get(ctx, "test", "k")
	if val != "v" {
		t.Fatalf("expected v after commit, got %v", val)
	}
	// Rollback
	tx2, _ := store.BeginTx(ctx)
	tx2.Put(ctx, "test", "k2", "v2")
	tx2.Rollback()
	val, _ = store.Get(ctx, "test", "k2")
	if val != nil {
		t.Fatalf("expected nil after rollback, got %v", val)
	}
}
