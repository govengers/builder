//go:build journeys

package main

// partNeeds is on in the server the browser journeys run (just ui-e2e), so that they see what the
// page says of a part that needs another before the API takes `needs` (design B168).
const partNeeds = true
