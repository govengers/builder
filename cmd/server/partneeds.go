//go:build !journeys

package main

// partNeeds says whether the API takes recipes whose parts declare needs (design B168). It does not
// until the server does all of the decision.
const partNeeds = false
