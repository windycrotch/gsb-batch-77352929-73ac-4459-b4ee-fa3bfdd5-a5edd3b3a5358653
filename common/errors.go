package common

import "fmt"

type Errors struct {
	Code    string
	Message string
}

func (e Errors) Error() string {
	return fmt.Sprintf("code: %v: %v", e.Code, e.Message)
}
