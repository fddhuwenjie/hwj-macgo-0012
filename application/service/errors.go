package service

import "errors"

// 服务层哨兵错误。web 层通过 errors.Is 将这些错误统一映射到
// 对应的 HTTP 状态码与稳定错误码，避免把失败响应写成成功语义。
//
// 约定：ReceiveEvent 返回 err != nil 时，必然没有创建/更新批次
// （batchID == ""），保证响应与持久化状态一致。
var (
	// ErrParseEvent 解析事件载荷失败（JSON 非法或字段缺失），属客户端错误。
	ErrParseEvent = errors.New("parse event")
	// ErrInvalidTimestamp 时间戳非法或缺失，属客户端错误。
	ErrInvalidTimestamp = errors.New("invalid timestamp")
	// ErrDuplicateEvent 事件与已归档事件去重键重复，属冲突。
	ErrDuplicateEvent = errors.New("duplicate event")
	// ErrIdempotentConflict 幂等键对应的请求已被处理过，属冲突。
	ErrIdempotentConflict = errors.New("idempotent request already processed")
)
