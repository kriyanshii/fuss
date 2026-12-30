package rustfs_test

import (
	"testing"

	"github.com/kriyanshii/fuss/internal/engine"
)

func TestScenariosLoad(t *testing.T) {
	for _, name := range []string{
		"scenario_rustfs_2node.yaml",
		"scenario_rustfs_4node.yaml",
		"scenario_rustfs_2node_strict.yaml",
		"scenario_rustfs_2node_power_cut.yaml",
		"scenario_rustfs_4node_read_eio.yaml",
		"scenario_rustfs_4node_slow_disk.yaml",
		"scenario_rustfs_4node_corrupt_xlmeta.yaml",
		"scenario_rustfs_4node_corrupt_part.yaml",
		"scenario_rustfs_storage_faults.yaml",
	} {
		t.Run(name, func(t *testing.T) {
			if _, err := engine.LoadYAMLTarget(name); err != nil {
				t.Fatal(err)
			}
		})
	}
}
