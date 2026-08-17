package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/benzhi/rule-driven-event-archive/application/service"
	"github.com/benzhi/rule-driven-event-archive/audit"
	"github.com/benzhi/rule-driven-event-archive/domain"
	"github.com/benzhi/rule-driven-event-archive/persistence"
	"github.com/benzhi/rule-driven-event-archive/recovery"
	"github.com/benzhi/rule-driven-event-archive/repository"
	"github.com/benzhi/rule-driven-event-archive/scheduler"
	"github.com/benzhi/rule-driven-event-archive/web"
)

func main() {
	addr := flag.String("addr", ":8080", "HTTP listen address")
	selfCheck := flag.Bool("self-check", false, "run self-check and exit")
	flag.Parse()

	if *selfCheck {
		if err := runSelfCheck(); err != nil {
			fmt.Fprintf(os.Stderr, "self-check failed: %v\n", err)
			os.Exit(1)
		}
		fmt.Println("self-check passed")
		return
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	memStore := persistence.NewMemoryStore()
	if err := memStore.Open(ctx); err != nil {
		log.Fatalf("store open failed: %v", err)
	}
	if err := seedDefaultRule(ctx, memStore); err != nil {
		log.Fatalf("seed default rule failed: %v", err)
	}
	log.Printf("persistence durability: %s", memStore.Durability())
	if err := memStore.IntegrityCheck(ctx); err != nil {
		log.Fatalf("integrity check failed: %v", err)
	}

	repos := repository.NewRepositories(memStore)

	auditLogger := audit.NewAuditLogger(repos.Audit)

	recoveryMgr := recovery.NewManager(memStore)
	if err := recoveryMgr.Recover(ctx); err != nil {
		log.Fatalf("recovery failed: %v", err)
	}

	sched := scheduler.NewScheduler(repos, memStore, auditLogger)
	go sched.Start(ctx)

	svc := service.NewArchiveService(repos, auditLogger, sched, memStore)

	handler := web.NewHandler(svc, repos, memStore, auditLogger)
	srv := &http.Server{
		Addr:    *addr,
		Handler: handler,
	}

	go func() {
		<-ctx.Done()
		shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer shutdownCancel()
		if err := srv.Shutdown(shutdownCtx); err != nil {
			log.Printf("graceful shutdown error: %v", err)
		}
	}()

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
	go func() {
		<-sigCh
		cancel()
	}()

	log.Printf("starting server on %s", *addr)
	if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
		log.Fatalf("server error: %v", err)
	}
}

func runSelfCheck() error {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	memStore := persistence.NewMemoryStore()
	if err := memStore.Open(ctx); err != nil {
		return err
	}
	if err := seedDefaultRule(ctx, memStore); err != nil {
		return err
	}
	repos := repository.NewRepositories(memStore)
	auditLogger := audit.NewAuditLogger(repos.Audit)
	sched := scheduler.NewScheduler(repos, memStore, auditLogger)
	go sched.Start(ctx)
	svc := service.NewArchiveService(repos, auditLogger, sched, memStore)

	rawEvent := `{"sensor_id":"sensor-1","type":"temperature","value":23.5,"timestamp":"2025-01-01T00:00:00Z"}`
	batchID, err := svc.ReceiveEvent(ctx, rawEvent)
	if err != nil {
		return fmt.Errorf("receive event: %w", err)
	}
	if batchID == "" {
		return fmt.Errorf("empty batch id")
	}
	batch, err := svc.QueryBatch(ctx, batchID)
	if err != nil {
		return fmt.Errorf("query batch: %w", err)
	}
	if batch.State != "Collecting" {
		return fmt.Errorf("unexpected batch state: %s", batch.State)
	}
	return nil
}

func seedDefaultRule(ctx context.Context, store domain.Store) error {
	return store.Put(ctx, "rules", "rule-1", &domain.Rule{
		ID: "rule-1", Name: "default", Version: 1, WindowSeconds: 60,
		MaxBatchSize: 10, MinBatchSize: 2, RetentionDays: 7, Enabled: true,
		CreatedAt: time.Now().UTC(), UpdatedAt: time.Now().UTC(),
	})
}
