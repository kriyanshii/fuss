package engine

import (
	"bytes"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
)

const matrixCellCovered = "covered"

// FaultMatrix is the per-repo coverage of catalog faults under one directory.
type FaultMatrix struct {
	Dir    string            `json:"dir"`
	Faults []string          `json:"faults"`
	Repos  []FaultMatrixRepo `json:"repos"`
}

// FaultMatrixRepo is one examples/<repo> row.
type FaultMatrixRepo struct {
	Name  string            `json:"name"`
	Cells map[string]string `json:"cells"`
}

// BuildFaultMatrix scans dir for top-level scenario YAML files in each
// <repo>/ folder and aggregates coverage. Nested directories are skipped.
func BuildFaultMatrix(dir string) (FaultMatrix, error) {
	dir = filepath.Clean(dir)
	info, err := os.Stat(dir)
	if err != nil {
		return FaultMatrix{}, err
	}
	if !info.IsDir() {
		return FaultMatrix{}, fmt.Errorf("%s is not a directory", dir)
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		return FaultMatrix{}, err
	}

	columns := matrixFaultColumns()
	matrix := FaultMatrix{
		Dir:    dir,
		Faults: columns,
		Repos:  make([]FaultMatrixRepo, 0),
	}
	for _, entry := range entries {
		if !entry.IsDir() {
			continue
		}
		repoDir := filepath.Join(dir, entry.Name())
		scenarios, err := listScenarioYAMLs(repoDir)
		if err != nil {
			// Unreadable temp or leftover directories are skipped.
			continue
		}
		if len(scenarios) == 0 {
			continue
		}
		row, err := aggregateRepoFaults(entry.Name(), scenarios, columns)
		if err != nil {
			return FaultMatrix{}, err
		}
		matrix.Repos = append(matrix.Repos, row)
	}
	sort.Slice(matrix.Repos, func(i, j int) bool {
		return matrix.Repos[i].Name < matrix.Repos[j].Name
	})
	return matrix, nil
}

func listScenarioYAMLs(repoDir string) ([]string, error) {
	entries, err := os.ReadDir(repoDir)
	if err != nil {
		return nil, err
	}
	var out []string
	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}
		name := entry.Name()
		if !strings.HasSuffix(name, ".yaml") && !strings.HasSuffix(name, ".yml") {
			continue
		}
		path := filepath.Join(repoDir, name)
		if _, err := LoadYAMLTarget(path); err != nil {
			// Non-scenario YAML in an example folder is ignored.
			continue
		}
		out = append(out, path)
	}
	sort.Strings(out)
	return out, nil
}

func aggregateRepoFaults(name string, scenarios, columns []string) (FaultMatrixRepo, error) {
	cells := make(map[string]string, len(columns))
	for _, col := range columns {
		cells[col] = string(FaultNA)
	}
	for _, path := range scenarios {
		report, err := EvaluateFaultsFile(path)
		if err != nil {
			return FaultMatrixRepo{}, err
		}
		for _, eval := range report.Faults {
			col := eval.Action
			cell := string(eval.Status)
			if eval.Covered {
				cell = matrixCellCovered
			}
			cells[col] = betterStatus(cells[col], cell)
		}
	}
	return FaultMatrixRepo{Name: name, Cells: cells}, nil
}

// FilterFaultMatrix keeps one repo and/or repos that still have a ready uncovered fault.
func FilterFaultMatrix(matrix FaultMatrix, repo string, missingOnly bool) (FaultMatrix, error) {
	repo = strings.TrimSpace(repo)
	if repo != "" {
		found := false
		filtered := make([]FaultMatrixRepo, 0, 1)
		for _, row := range matrix.Repos {
			if row.Name == repo {
				filtered = append(filtered, row)
				found = true
				break
			}
		}
		if !found {
			return FaultMatrix{}, fmt.Errorf("repo %q not found under %s", repo, matrix.Dir)
		}
		matrix.Repos = filtered
	}
	if missingOnly {
		filtered := make([]FaultMatrixRepo, 0, len(matrix.Repos))
		for _, row := range matrix.Repos {
			if repoHasReadyGap(row, matrix.Faults) {
				filtered = append(filtered, row)
			}
		}
		matrix.Repos = filtered
	}
	return matrix, nil
}

func repoHasReadyGap(row FaultMatrixRepo, columns []string) bool {
	for _, col := range columns {
		if row.Cells[col] == string(FaultReady) {
			return true
		}
	}
	return false
}

// FormatFaultReport renders a scenario report as text, Markdown, or JSON.
func FormatFaultReport(report FaultReport, format string) (string, error) {
	switch format {
	case "", "text":
		return formatFaultReportText(report, colorEnabled(false)), nil
	case "md":
		return formatFaultReportMarkdown(report), nil
	case "json":
		return formatJSON(report)
	default:
		return "", fmt.Errorf("unknown format %q", format)
	}
}

// FormatFaultMatrix renders a repo matrix as text, Markdown, or JSON.
func FormatFaultMatrix(matrix FaultMatrix, format string) (string, error) {
	switch format {
	case "", "text":
		return formatFaultMatrixText(matrix, colorEnabled(false)), nil
	case "md":
		return formatFaultMatrixMarkdown(matrix), nil
	case "json":
		return formatJSON(matrix)
	default:
		return "", fmt.Errorf("unknown format %q", format)
	}
}

func formatJSON(v any) (string, error) {
	b, err := json.MarshalIndent(v, "", "  ")
	if err != nil {
		return "", err
	}
	return string(b) + "\n", nil
}

func formatFaultReportText(report FaultReport, color bool) string {
	var prefix bytes.Buffer
	fmt.Fprintf(&prefix, "config: %s\nnodes: %d\ncrash_fs: %t\ncrash_fs_io_mode: %s\nproxy_enabled: %t\n\n",
		report.Config, report.Nodes, report.CrashFS, emptyDash(report.CrashFSIOMode), report.ProxyEnabled)
	var tableBuf bytes.Buffer
	w := newStatusTabWriter(&tableBuf)
	fmt.Fprintln(w, "ACTION\tCATEGORY\tSTATUS\tCOVERED\tREASON")
	rows := make([][]string, 0, len(report.Faults))
	for _, fault := range report.Faults {
		covered := faultsCoveredWord(fault.Covered)
		row := []string{faultDisplayName(fault), fault.Category, string(fault.Status), covered, fault.Reason}
		rows = append(rows, row)
		fmt.Fprintf(w, "%s\t%s\t%s\t%s\t%s\n", row[0], row[1], row[2], row[3], row[4])
	}
	_ = w.Flush()
	table := tableBuf.String()
	if color {
		table = colorizeAlignedCells(table, rows, func(_, col int, cell string) bool {
			return (col == 2 || col == 3) && statusColorCode(cell) != ""
		})
	}
	return prefix.String() + table
}

func formatFaultReportMarkdown(report FaultReport) string {
	var buf bytes.Buffer
	fmt.Fprintf(&buf, "config: `%s`  \nnodes: %d  \ncrash_fs: %t  \ncrash_fs_io_mode: %s  \nproxy_enabled: %t\n\n",
		report.Config, report.Nodes, report.CrashFS, emptyDash(report.CrashFSIOMode), report.ProxyEnabled)
	buf.WriteString("| Action | Category | Status | Covered | Reason |\n")
	buf.WriteString("| --- | --- | --- | --- | --- |\n")
	for _, fault := range report.Faults {
		fmt.Fprintf(&buf, "| %s | %s | %s | %t | %s |\n",
			faultDisplayName(fault), fault.Category, fault.Status, fault.Covered, fault.Reason)
	}
	return buf.String()
}

func formatFaultMatrixText(matrix FaultMatrix, color bool) string {
	var buf bytes.Buffer
	w := newStatusTabWriter(&buf)
	headers := append([]string{"REPO"}, matrix.Faults...)
	fmt.Fprintln(w, strings.Join(headers, "\t"))
	rows := make([][]string, 0, len(matrix.Repos))
	for _, row := range matrix.Repos {
		cells := make([]string, 0, 1+len(matrix.Faults))
		cells = append(cells, row.Name)
		for _, col := range matrix.Faults {
			cells = append(cells, matrixTableCell(row.Cells[col]))
		}
		rows = append(rows, cells)
		fmt.Fprintln(w, strings.Join(cells, "\t"))
	}
	_ = w.Flush()
	table := buf.String()
	if !color {
		return table
	}
	return colorizeAlignedCells(table, rows, func(_, col int, cell string) bool {
		return col > 0 && statusColorCode(cell) != ""
	})
}

func formatFaultMatrixMarkdown(matrix FaultMatrix) string {
	var buf bytes.Buffer
	headers := append([]string{"Repo"}, matrix.Faults...)
	buf.WriteString("| " + strings.Join(headers, " | ") + " |\n")
	seps := make([]string, len(headers))
	for i := range seps {
		seps[i] = "---"
	}
	buf.WriteString("| " + strings.Join(seps, " | ") + " |\n")
	for _, row := range matrix.Repos {
		cells := make([]string, 0, 1+len(matrix.Faults))
		cells = append(cells, row.Name)
		for _, col := range matrix.Faults {
			cells = append(cells, row.Cells[col])
		}
		buf.WriteString("| " + strings.Join(cells, " | ") + " |\n")
	}
	return buf.String()
}

func emptyDash(s string) string {
	if strings.TrimSpace(s) == "" {
		return "-"
	}
	return s
}
