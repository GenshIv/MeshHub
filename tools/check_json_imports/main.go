// check_json_imports scans all Go source files in the repository and detects
// any direct imports of the encoding/json package. This enforces the MeshHub
// architectural rule that SilentJSON is the sole approved JSON implementation.
//
// Usage: go run tools/check_json_imports/main.go [directory]
// If no directory is specified, uses the current working directory.
//
// Exit codes:
//   0 - No encoding/json imports found
//   1 - One or more files import encoding/json

package main

import (
	"fmt"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
)

func main() {
	directory := "."
	if len(os.Args) > 1 {
		directory = os.Args[1]
	}

	fset := token.NewFileSet()
	violations := []string{}

	err := filepath.Walk(directory, func(path string, info os.FileInfo, err error) error {
		if err != nil {
			return err
		}
		if info.IsDir() {
			// Skip vendor directory
			if info.Name() == "vendor" {
				return filepath.SkipDir
			}
			return nil
		}

		// Only process Go source files
		if filepath.Ext(path) != ".go" {
			return nil
		}

		f, err := parser.ParseFile(fset, path, nil, 0)
		if err != nil {
			fmt.Fprintf(os.Stderr, "Warning: failed to parse %s: %v\n", path, err)
			return nil
		}

		for _, imp := range f.Imports {
			if imp.Path.Value == "\"encoding/json\"" {
				violations = append(violations, fmt.Sprintf("%s:%d", path, fset.Position(imp.Pos()).Line))
			}
		}

		return nil
	})

	if err != nil {
		fmt.Fprintf(os.Stderr, "Error walking directory: %v\n", err)
		os.Exit(1)
	}

	if len(violations) > 0 {
		fmt.Println("FAIL: encoding/json imports found:")
		for _, v := range violations {
			fmt.Printf("  %s\n", v)
		}
		fmt.Println("\nUse SilentJSON (github.com/GenshIv/silentjson/v2) instead.")
		os.Exit(1)
	}

	fmt.Println("PASS: No encoding/json imports found in repository.")
}
