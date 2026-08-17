package domain

import "encoding/json"

// DeepCopy 通过 JSON 序列化实现深拷贝
func DeepCopy(src interface{}, dst interface{}) error {
	data, err := json.Marshal(src)
	if err != nil {
		return err
	}
	return json.Unmarshal(data, dst)
}
