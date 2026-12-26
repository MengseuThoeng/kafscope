package service

// Code tells the API layer which kind of error this is.
type Code string

const (
	CodeInvalid           Code = "invalid_input"
	CodeNotFound          Code = "cluster_not_found"
	CodeNameTaken         Code = "name_taken"
	CodeManaged           Code = "cluster_managed"
	CodeUnreachable       Code = "cluster_unreachable"
	CodeReadOnly          Code = "read_only"
	CodeNotAllowed        Code = "not_allowed"
	CodeTopicNotFound     Code = "topic_not_found"
	CodeTopicExists       Code = "topic_exists"
	CodeGroupNotFound     Code = "group_not_found"
	CodeGroupActive       Code = "group_active"
	CodeConnectorNotFound Code = "connector_not_found"
	CodeConnectorExists   Code = "connector_exists"
	CodeConnect           Code = "connect_error"
	CodeNoRegistry        Code = "no_schema_registry"
	CodeSchemaNotFound    Code = "schema_not_found"
	CodeSchemaExists      Code = "schema_exists"
	CodeRegistry          Code = "schema_registry_error"
	CodeACLsOff           Code = "acls_off"
	CodeMessageNotFound   Code = "message_not_found"
	CodeTooManyTails      Code = "too_many_tails"
	CodeTooManyExports    Code = "too_many_exports"
	CodeKafka             Code = "kafka_error"
	CodeBrokerNotFound    Code = "broker_not_found"
	CodeSignedOut         Code = "signed_out"
	CodeSignIn            Code = "wrong_login"
	CodeTooManySignIns    Code = "too_many_sign_ins"
	CodeLoginOn           Code = "login_on"
	CodeUserNotFound      Code = "user_not_found"
	CodeRuleNotFound      Code = "rule_not_found"
	CodeNotSent           Code = "not_sent"
	CodeLastAdmin         Code = "last_admin"
	CodeBrokerOffline     Code = "broker_offline"
)

// Error is an expected failure with a message for the user.
type Error struct {
	Code    Code
	Message string
	// Field names the input that caused the error, if there is one.
	Field string
}

func (e *Error) Error() string { return e.Message }
