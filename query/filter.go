package query

import "github.com/benzhi/rule-driven-event-archive/domain"

// FilterOptions 查询过滤选项
type FilterOptions struct {
	State    *domain.BatchState
	RuleID   string
	StartTime interface{}
	EndTime   interface{}
}
