package server

import (
	"net/http"

	"github.com/gin-gonic/gin"
	wideevent "github.com/govengers/wide-event-logger"
)

// NewReplicaRouter builds the router of the routes between replicas (design B166): a standby
// serves them as the leader does, so they stand beside the API's router. Their requests are signed,
// which register's routes check.
func NewReplicaRouter(emitter wideevent.Emitter, version string, register func(router gin.IRouter)) (http.Handler, error) {
	wideEvents, err := wideEventMiddleware(emitter, version)
	if err != nil {
		return nil, err
	}
	router := gin.New()
	router.Use(recovery(), wideEvents)
	router.NoRoute(notFound(nil))
	register(router)
	return router, nil
}
