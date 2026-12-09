package workerwire

const MaxNotificationBytes = 1024

func ReadyQueue(tenantID, definitionVersionID string) string {
	return "workflow.v1.ready." + tenantID + "." + definitionVersionID
}

func QuarantineQueue(tenantID string) string {
	return "workflow.v1.quarantine." + tenantID
}

func DeadLetterExchange(tenantID string) string {
	return "workflow.v1.dlx." + tenantID
}
