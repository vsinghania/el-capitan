//go:build integration && reliability

package integration

import (
	"testing"

	"github.com/vsinghania/el-capitan/internal/integrationtest"
)

func TestPhaseFourWorkerProcess(t *testing.T) {
	integrationtest.RunWorkerProcess(t)
}
