package garage_test

import (
	"testing"

	"github.com/kriyanshii/fuss/internal/engine"
)

func TestScenariosLoad(t *testing.T) {
	for _, name := range []string{
		"scenario_garage_3node.yaml",
		"scenario_garage_3node_read_eio.yaml",
		"scenario_garage_3node_corrupt_read.yaml",
		"scenario_garage_3node_slow_disk_power_cut.yaml",
	} {
		t.Run(name, func(t *testing.T) {
			if _, err := engine.LoadYAMLTarget(name); err != nil {
				t.Fatal(err)
			}
		})
	}
}
