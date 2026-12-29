package appservice

import "strings"

// ToolSchemaQueuedDisplay describes a trusted host decision, not tool output.
const ToolSchemaQueuedDisplay = "正在准备工具定义，本次调用未执行。"

// ToolResultSucceeded preserves the legacy error prefix for old events and
// contradictory results. No output string can promote a non-success status.
func ToolResultSucceeded(status, output string) bool {
	if status != "" && status != "ok" {
		return false
	}
	return !strings.HasPrefix(strings.ToLower(strings.TrimSpace(output)), "error:")
}
