package scheduler

import "errors"

// TerminalError 终止错误，表示不再重试
var ErrTerminal = errors.New("terminal error")

// IsTerminal 判断是否为终止错误
func IsTerminal(err error) bool {
	return errors.Is(err, ErrTerminal)
}
