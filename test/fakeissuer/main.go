// Command fakeissuer serves internal/testissuer for the browser journeys of single sign-on: on a
// loopback port the system picks, which it prints as one line on stdout, until it is killed. Its
// one user is an admin.
package main

import (
	"context"
	"fmt"
	"net"
	"net/http"
	"os"
	"time"

	"github.com/govengers/builder/internal/testissuer"
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func run() error {
	listener, err := (&net.ListenConfig{}).Listen(context.Background(), "tcp", "127.0.0.1:0")
	if err != nil {
		return err
	}
	address := "http://" + listener.Addr().String()
	issuer, err := testissuer.New(address, testissuer.User{
		Subject: "alex-id", Username: "alex", Email: "alex@example.com", Roles: []string{"builder-admin"},
	})
	if err != nil {
		return err
	}
	fmt.Println(address)
	return (&http.Server{Handler: issuer, ReadHeaderTimeout: 5 * time.Second}).Serve(listener)
}
