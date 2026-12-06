package workerwire

const (
	QuarantineQueue      = "workflow.v1.quarantine"
	MaxNotificationBytes = 1024
)

func ReadyQueue(taskType string) string {
	return "workflow.v1.ready." + taskType
}
