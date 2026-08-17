package query

// PageRequest 分页请求
type PageRequest struct {
	Page     int    `json:"page"`
	PageSize int    `json:"page_size"`
	State    string `json:"state,omitempty"`
}

// PageResponse 分页响应
type PageResponse struct {
	Items interface{} `json:"items"`
	Total int         `json:"total"`
	Page  int         `json:"page"`
	Size  int         `json:"size"`
}
