package repository

import (
	"context"
	"errors"

	"github.com/benzhi/rule-driven-event-archive/domain"
)

const ruleCollection = "rules"

type RuleRepository struct {
	store domain.Store
	idGen domain.IDGenerator
}

func NewRuleRepository(store domain.Store, idGen domain.IDGenerator) *RuleRepository {
	return &RuleRepository{store: store, idGen: idGen}
}

func (r *RuleRepository) GetLatestEnabled(ctx context.Context, name string) (*domain.Rule, error) {
	all, err := r.store.GetAll(ctx, ruleCollection)
	if err != nil {
		return nil, err
	}
	var latest *domain.Rule
	for _, v := range all {
		rule, ok := v.(*domain.Rule)
		if !ok {
			continue
		}
		if rule.Name == name && rule.Enabled {
			if latest == nil || rule.Version > latest.Version {
				latest = rule
			}
		}
	}
	if latest == nil {
		return nil, domain.ErrRuleNotFound
	}
	return latest, nil
}

func (r *RuleRepository) GetVersion(ctx context.Context, ruleID string, version int) (*domain.RuleVersion, error) {
	val, err := r.store.Get(ctx, ruleCollection, ruleID+"_v"+string(rune(version)))
	if err != nil {
		return nil, err
	}
	if val == nil {
		return nil, domain.ErrRuleVersionInvalid
	}
	rv, ok := val.(*domain.RuleVersion)
	if !ok {
		return nil, errors.New("invalid rule version")
	}
	return rv, nil
}
