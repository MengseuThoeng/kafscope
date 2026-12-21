package service

// Code tells the API layer which kind of error this is.
type Code string

const (
	CodeInvalid     Code = "invalid_input"
	CodeNotFound    Code = "cluster_not_found"
	CodeNameTaken   Code = "name_taken"
	CodeManaged     Code = "cluster_managed"
	CodeUnreachable Code = "cluster_unreachable"
)

// Error is an expected failure with a message for the user.
type Error struct {
	Code    Code
	Message string
	// Field names the input that caused the error, if there is one.
	Field string
}

func (e *Error) Error() string { return e.Message }
