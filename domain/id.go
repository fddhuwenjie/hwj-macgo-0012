package domain

import (
	"crypto/rand"
	"fmt"
	"time"
)

// UUIDGenerator 生成UUID
type UUIDGenerator struct{}

func NewUUIDGenerator() *UUIDGenerator {
	return &UUIDGenerator{}
}

func (g *UUIDGenerator) Generate() string {
	b := make([]byte, 16)
	_, _ = rand.Read(b)
	return fmt.Sprintf("%x-%x-%x-%x-%x", b[0:4], b[4:6], b[6:8], b[8:10], b[10:16])
}

// TimeClock 系统时钟
type TimeClock struct{}

func (c TimeClock) Now() time.Time {
	return time.Now().UTC()
}
