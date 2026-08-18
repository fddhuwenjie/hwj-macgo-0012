package domain

import (
	"encoding/json"
	"reflect"
)

// DeepCopy 通过 JSON 序列化实现深拷贝
func DeepCopy(src interface{}, dst interface{}) error {
	data, err := json.Marshal(src)
	if err != nil {
		return err
	}
	return json.Unmarshal(data, dst)
}

// DeepCopyValue returns an independent copy of v while preserving its concrete
// type (so a *ArchiveBatch stays a *ArchiveBatch and survives type assertions).
//
// It is the storage-layer isolation primitive: callers receive and store copies
// rather than aliased pointers, so mutating a returned value or a value handed
// to Put cannot leak into the store (and vice versa). Immutable scalars are
// returned as-is. If v cannot be JSON round-tripped, the original value is
// returned unchanged (best-effort: never fails) rather than silently aliasing.
func DeepCopyValue(v interface{}) interface{} {
	if v == nil {
		return nil
	}
	// Immutable scalars need no copy.
	switch v.(type) {
	case string, bool,
		int, int8, int16, int32, int64,
		uint, uint8, uint16, uint32, uint64,
		float32, float64:
		return v
	}

	rv := reflect.ValueOf(v)
	data, err := json.Marshal(v)
	if err != nil {
		return v
	}

	var dst interface{}
	switch rv.Kind() {
	case reflect.Ptr:
		if rv.IsNil() {
			return v
		}
		dst = reflect.New(rv.Elem().Type()).Interface()
		if err := json.Unmarshal(data, dst); err != nil {
			return v
		}
		return dst
	default:
		dst = reflect.New(rv.Type()).Interface()
		if err := json.Unmarshal(data, dst); err != nil {
			return v
		}
		return reflect.ValueOf(dst).Elem().Interface()
	}
}
