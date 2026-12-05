// Command scratchdb creates an empty database on the PostgreSQL of POSTGRESTEST_URL (the
// postgrestest launcher's) and prints its URL: the browser journeys' server migrates it at start
// (ui/e2e/global-setup.ts). The name is random, so two runs on one server never share state.
package main

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"net/url"
	"os"
	"time"

	"github.com/jackc/pgx/v5"
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, "scratchdb:", err)
		os.Exit(1)
	}
}

func run() error {
	server := os.Getenv("POSTGRESTEST_URL")
	if server == "" {
		return errors.New("POSTGRESTEST_URL is not set: run under the postgrestest launcher")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	connection, err := pgx.Connect(ctx, server)
	if err != nil {
		return err
	}
	defer func() { _ = connection.Close(context.WithoutCancel(ctx)) }() // the database exists or the error says why
	suffix := make([]byte, 8)
	_, _ = rand.Read(suffix) // crypto/rand.Read never fails (Go 1.24)
	name := "ui_e2e_" + hex.EncodeToString(suffix)
	if _, err := connection.Exec(ctx, "CREATE DATABASE "+pgx.Identifier{name}.Sanitize()); err != nil {
		return fmt.Errorf("create database %s: %w", name, err)
	}
	address, err := url.Parse(server)
	if err != nil {
		return err
	}
	address.Path = "/" + name
	fmt.Println(address.String())
	return nil
}
