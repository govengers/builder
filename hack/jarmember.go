//go:build ignore

// Command jarmember writes the one .txz member of a jar (a zip archive) to a file: what
// hack/fetch-postgres.sh unpacks from the PostgreSQL jar after it verified the jar. The member's name
// and path are ignored, so nothing is written anywhere but the named file. Standard library only, so
// `go run hack/jarmember.go` works outside a module too (docker/sandbox.Dockerfile).
//
//	go run hack/jarmember.go <jar> <output>
package main

import (
	"archive/zip"
	"fmt"
	"io"
	"os"
	"strings"
)

func main() {
	if len(os.Args) != 3 {
		fmt.Fprintln(os.Stderr, "usage: go run hack/jarmember.go <jar> <output>")
		os.Exit(2)
	}
	if err := extract(os.Args[1], os.Args[2]); err != nil {
		fmt.Fprintf(os.Stderr, "jarmember: %v\n", err)
		os.Exit(1)
	}
}

func extract(jarPath, outputPath string) (err error) {
	jar, err := zip.OpenReader(jarPath)
	if err != nil {
		return err
	}
	defer func() { _ = jar.Close() }() // read-only
	member, err := onlyArchive(jar.File)
	if err != nil {
		return err
	}
	input, err := member.Open()
	if err != nil {
		return err
	}
	defer func() { _ = input.Close() }() // read-only
	output, err := os.OpenFile(outputPath, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return err
	}
	defer func() {
		if closeError := output.Close(); closeError != nil && err == nil {
			err = closeError
		}
	}()
	_, err = io.Copy(output, input)
	return err
}

func onlyArchive(members []*zip.File) (*zip.File, error) {
	var archives []*zip.File
	for _, member := range members {
		if strings.HasSuffix(member.Name, ".txz") {
			archives = append(archives, member)
		}
	}
	if len(archives) != 1 {
		return nil, fmt.Errorf("the jar holds %d .txz members, not one", len(archives))
	}
	return archives[0], nil
}
