package main

import (
	"context"

	"github.com/gin-gonic/gin"
	"github.com/redis/go-redis/v9"

	"github.com/BCBP-SOLUTIONS-FZC-LLC/platform-gincommon/v2/pkg/gincommon"

	sgHTTP "github.com/BCBP-SOLUTIONS-FZC-LLC/workflow-stream-gateway/internal/adapter/inbound/http"
	sgValkey "github.com/BCBP-SOLUTIONS-FZC-LLC/workflow-stream-gateway/internal/adapter/outbound/valkey"
	"github.com/BCBP-SOLUTIONS-FZC-LLC/workflow-stream-gateway/internal/config"
	"github.com/BCBP-SOLUTIONS-FZC-LLC/workflow-stream-gateway/internal/domain"
	"github.com/BCBP-SOLUTIONS-FZC-LLC/workflow-stream-gateway/internal/usecase"
)

func newRouter(stopping context.Context, cfg *config.Config, ginCfg gincommon.Config, client, streamClient *redis.Client, routes *domain.RoutingTable) *gin.Engine {
	ticketStore := sgValkey.NewTicketStore(client)
	ticketService := usecase.NewTicketService(ticketStore, cfg.TicketTTL, cfg.TicketMintRateMax, cfg.TicketMintRateWindow)
	ticketHandler := sgHTTP.NewTicketHandler(ticketService)

	eventStore := sgValkey.NewEventStore(client, cfg.StreamRetentionWindow, cfg.StreamKeyTTL)
	fanoutService := usecase.NewFanoutService(eventStore, routes, usecase.CallerCheck(cfg.CallerIdentityCheck))
	eventsHandler := sgHTTP.NewEventsHandler(fanoutService)

	streamStore := sgValkey.NewStreamStore(streamClient)
	connLimiter := sgValkey.NewConnectionLimiter(client)
	connCountTTL := cfg.TicketTTL + cfg.HeartbeatInterval
	streamService := usecase.NewStreamService(
		ticketService, streamStore, connLimiter,
		cfg.ConnectionCapPerUser, connCountTTL, cfg.HeartbeatInterval,
	)
	streamHandler := sgHTTP.NewStreamHandler(streamService, stopping)

	return sgHTTP.NewRouter(sgHTTP.RouterConfig{ //nolint:contextcheck // handlers take each request's own context; stopping only ends open streams
		GinConfig:    ginCfg,
		AppEnv:       cfg.AppEnv,
		ValkeyClient: client,

		InternalCallerRoles: cfg.InternalCallerRoles,
		TicketHandler:       ticketHandler,
		EventsHandler:       eventsHandler,
		StreamHandler:       streamHandler,
	})
}
