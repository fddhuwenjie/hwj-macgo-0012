# Architecture

## Overview

The service is a single-process, in-memory event archive orchestrator. It receives sensor events, groups them into batches according to versioned rules, and manages the batch lifecycle through defined state transitions.

## Packages

- `domain`: core entities, state machine, and repository interfaces.
- `application/service`: business orchestration (event intake, sealing, compression, recovery).
- `repository`: concrete persistence repositories over a generic store.
- `persistence`: in-memory store with transaction simulation and recoverable signals (open, durability, integrity).
- `recovery`: startup recovery for incomplete batches.
- `scheduler`: background jobs for window expiry, compression, and retries.
- `query`: read-side query service.
- `audit`: audit logging.
- `web`: HTTP handler and static frontend page.

## Persistence Signals

The memory store exposes three recoverable signals:
- `Open(ctx)`: ensures the store is initialized and ready.
- `Durability()`: reports the durability level (currently `volatile`).
- `IntegrityCheck(ctx)`: verifies internal data structure consistency.

These signals are invoked at startup in both the root and `cmd/server` entrypoints.

## State Machine

Batch states: `Pending`, `Collecting`, `Sealed`, `Compressing`, `Stored`, `Purged`, `Failed`, `Terminated`.
Transitions are validated by `domain.CanTransition`.
# 运行说明

根目录和 `cmd/server` 都提供 `--self-check`，用于在无网络环境中验证默认规则、事件接收和批次查询链路。
