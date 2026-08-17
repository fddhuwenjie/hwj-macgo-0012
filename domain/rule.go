package domain

import (
	"errors"
	"time"
)

// Rule 归档规则
type Rule struct {
	ID            string    `json:"id"`
	Name          string    `json:"name"`
	Version       int       `json:"version"`
	WindowSeconds int       `json:"window_seconds"`
	MaxBatchSize  int       `json:"max_batch_size"`
	MinBatchSize  int       `json:"min_batch_size"`
	RetentionDays int       `json:"retention_days"`
	Enabled       bool      `json:"enabled"`
	CreatedAt     time.Time `json:"created_at"`
	UpdatedAt     time.Time `json:"updated_at"`
}

// RuleVersion 规则版本快照
type RuleVersion struct {
	RuleID        string    `json:"rule_id"`
	Version       int       `json:"version"`
	WindowSeconds int       `json:"window_seconds"`
	MaxBatchSize  int       `json:"max_batch_size"`
	MinBatchSize  int       `json:"min_batch_size"`
	RetentionDays int       `json:"retention_days"`
	ActivatedAt   time.Time `json:"activated_at"`
}

var (
	ErrRuleNotFound     = errors.New("rule not found")
	ErrRuleVersionInvalid = errors.New("rule version invalid")
)
