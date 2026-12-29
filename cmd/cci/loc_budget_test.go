package main

import (
	"bytes"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

const maxGoSourceLines = 46065

func TestSourceLineBudget(t *testing.T) {
	dirs := []string{
		"client",
		"cmd",
		"cursorcloud",
		"e2e",
		"github",
		"internal",
		"scripts",
		"service",
		"trunk",
	}
	total := 0
	for _, dir := range dirs {
		root := filepath.Join("..", "..", dir)
		err := filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
			if err != nil {
				return err
			}
			if d.IsDir() {
				if d.Name() == "testdata" {
					return filepath.SkipDir
				}
				return nil
			}
			name := d.Name()
			if !strings.HasSuffix(name, ".go") || strings.HasSuffix(name, "_test.go") {
				return nil
			}
			data, err := os.ReadFile(path)
			if err != nil {
				return err
			}
			lines := bytes.Count(data, []byte{'\n'})
			if len(data) > 0 && data[len(data)-1] != '\n' {
				lines++
			}
			total += lines
			return nil
		})
		if err != nil {
			t.Fatalf("WalkDir(%s): %v", dir, err)
		}
	}
	if total > maxGoSourceLines {
		t.Fatalf("Go source lines = %d, exceeds cap %d (+%d); justify any cap raise in the commit message with \"LOC cap +N: why\"", total, maxGoSourceLines, total-maxGoSourceLines)
	}
}
