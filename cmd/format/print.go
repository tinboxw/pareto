// Package format prints command output to standard error.
package format

import (
	"fmt"
	"os"
)

// PrintPerLine writes each argument on its own line with optional one-based numbering.
func PrintPerLine(showNumber bool, args ...string) {
	for i, arg := range args {
		if showNumber {
			fmt.Fprintln(os.Stderr, i+1, arg)
		} else {
			fmt.Fprintln(os.Stderr, arg)
		}
	}
}

// PrintOneLine writes each argument followed by a space, then a newline.
func PrintOneLine(args ...string) {
	for _, arg := range args {
		fmt.Fprint(os.Stderr, arg, " ")
	}

	fmt.Fprintln(os.Stderr)
}
