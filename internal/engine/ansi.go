package engine

import (
	"io"
	"os"
	"strings"
	"text/tabwriter"
)

const (
	ansiReset  = "\033[0m"
	ansiGreen  = "\033[32m"
	ansiYellow = "\033[33m"
	ansiRed    = "\033[31m"
	ansiDim    = "\033[2m"
)

func fileIsTTY(f *os.File) bool {
	if f == nil {
		return false
	}
	fi, err := f.Stat()
	if err != nil {
		return false
	}
	return fi.Mode()&os.ModeCharDevice != 0
}

func colorEnabled(noColorFlag bool) bool {
	return colorEnabledFor(os.Stdout, noColorFlag)
}

func colorEnabledFor(stdout *os.File, noColorFlag bool) bool {
	_, noColorEnv := os.LookupEnv("NO_COLOR")
	return colorAllowed(noColorFlag, noColorEnv, os.Getenv("TERM"), fileIsTTY(stdout))
}

func colorAllowed(noColorFlag, noColorEnv bool, term string, tty bool) bool {
	if noColorFlag || noColorEnv || term == "dumb" || !tty {
		return false
	}
	return true
}

func wrapANSI(code, text string) string {
	esc := string([]byte{tabwriter.Escape})
	return esc + code + esc + text + esc + ansiReset + esc
}

func newStatusTabWriter(buf io.Writer) *tabwriter.Writer {
	return tabwriter.NewWriter(buf, 0, 0, 2, ' ', tabwriter.StripEscape)
}

func stripTabEscape(s string) string {
	return strings.ReplaceAll(s, string([]byte{tabwriter.Escape}), "")
}

// colorizeAlignedCells paints selected visible cells after tabwriter has
// already aligned the table. Current text/tabwriter counts escaped segment
// width, so ANSI is applied only after alignment.
func colorizeAlignedCells(table string, rows [][]string, colorCol func(row, col int, cell string) bool) string {
	if table == "" {
		return table
	}
	lines := strings.Split(strings.TrimSuffix(table, "\n"), "\n")
	if len(lines) == 0 {
		return table
	}
	var out strings.Builder
	out.WriteString(lines[0])
	out.WriteByte('\n')
	for i, cells := range rows {
		if i+1 >= len(lines) {
			break
		}
		out.WriteString(colorizeAlignedLine(lines[i+1], cells, func(col int, cell string) bool {
			return colorCol(i, col, cell)
		}))
		out.WriteByte('\n')
	}
	return out.String()
}

func colorizeAlignedLine(line string, cells []string, colorCol func(col int, cell string) bool) string {
	var out strings.Builder
	pos := 0
	for col, cell := range cells {
		if cell == "" {
			continue
		}
		idx := strings.Index(line[pos:], cell)
		if idx < 0 {
			return line
		}
		out.WriteString(line[pos : pos+idx])
		if colorCol(col, cell) {
			out.WriteString(stripTabEscape(wrapANSI(statusColorCode(cell), cell)))
		} else {
			out.WriteString(cell)
		}
		pos += idx + len(cell)
	}
	out.WriteString(line[pos:])
	return out.String()
}

func statusColorCode(text string) string {
	switch text {
	case "covered", "ready", "yes":
		return ansiGreen
	case "guarded":
		return ansiYellow
	case "missing":
		return ansiRed
	case "na", "no", "-":
		return ansiDim
	default:
		return ""
	}
}

func faultsCoveredWord(covered bool) string {
	if covered {
		return "yes"
	}
	return "no"
}

func matrixTableCell(cell string) string {
	if cell == string(FaultReady) {
		return "missing"
	}
	return cell
}
