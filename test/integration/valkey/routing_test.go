//go:build integration

package valkey_test

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/BCBP-SOLUTIONS-FZC-LLC/workflow-stream-gateway/internal/adapter/outbound/routingfile"
	"github.com/BCBP-SOLUTIONS-FZC-LLC/workflow-stream-gateway/internal/adapter/outbound/valkey"
	"github.com/BCBP-SOLUTIONS-FZC-LLC/workflow-stream-gateway/internal/usecase"
)

func TestFanout_AnIngestedEventIsStoredUnderItsServicePrefixedName(t *testing.T) {
	client := newClient(t)
	routes, err := routingfile.Load("../../../config/routing.yaml")
	require.NoError(t, err)
	fanout := usecase.NewFanoutService(valkey.NewEventStore(client, 10*time.Minute, 15*time.Minute), routes, usecase.CallerCheckOff)
	streams := valkey.NewStreamStore(client)
	ctx := context.Background()

	name, err := fanout.Ingest(ctx, usecase.IngestInput{
		Source:      "workflow-execution-svc",
		EventType:   "WorkflowTaskCreated",
		TenantID:    "00000000-0000-4000-8000-0000000001f1",
		Payload:     []byte(`{"recipients":[{"kind":"user","id":"00000000-0000-4000-8000-0000000001a1"},{"kind":"department","id":"00000000-0000-4000-8000-0000000001d1"}]}`),
		RawEnvelope: []byte(`{"type":"WorkflowTaskCreated"}`),
	})
	require.NoError(t, err)
	assert.Equal(t, "workflow.WorkflowTaskCreated", name)

	for _, target := range []usecase.StreamTarget{
		{TenantID: "00000000-0000-4000-8000-0000000001f1", UserID: "00000000-0000-4000-8000-0000000001a1"},
		{TenantID: "00000000-0000-4000-8000-0000000001f1"},
		{TenantID: "00000000-0000-4000-8000-0000000001f1", DepartmentID: "00000000-0000-4000-8000-0000000001d1"},
	} {
		frames, err := streams.RangeSince(ctx, target, "0-0")
		require.NoError(t, err)
		require.Len(t, frames, 1, "%+v", target)
		assert.Equal(t, "workflow.WorkflowTaskCreated", frames[0].EventType, "the SSE event: line carries this name (%+v)", target)
	}
}

func TestFanout_AnLLMEventReachesItsRecipientsAndNotTheTenantTier(t *testing.T) {
	client := newClient(t)
	routes, err := routingfile.Load("../../../config/routing.yaml")
	require.NoError(t, err)
	fanout := usecase.NewFanoutService(valkey.NewEventStore(client, 10*time.Minute, 15*time.Minute), routes, usecase.CallerCheckOff)
	streams := valkey.NewStreamStore(client)
	ctx := context.Background()

	name, err := fanout.Ingest(ctx, usecase.IngestInput{
		Source:      "llm-retrieval-generation",
		EventType:   "GenerationProgressed",
		TenantID:    "00000000-0000-4000-8000-0000000002f1",
		Payload:     []byte(`{"recipients":[{"kind":"user","id":"00000000-0000-4000-8000-0000000002a1"},{"kind":"department","id":"00000000-0000-4000-8000-0000000002d1"}]}`),
		RawEnvelope: []byte(`{"type":"GenerationProgressed"}`),
	})
	require.NoError(t, err)
	assert.Equal(t, "llm.GenerationProgressed", name)

	for _, target := range []usecase.StreamTarget{
		{TenantID: "00000000-0000-4000-8000-0000000002f1", UserID: "00000000-0000-4000-8000-0000000002a1"},
		{TenantID: "00000000-0000-4000-8000-0000000002f1", DepartmentID: "00000000-0000-4000-8000-0000000002d1"},
	} {
		frames, err := streams.RangeSince(ctx, target, "0-0")
		require.NoError(t, err)
		require.Len(t, frames, 1, "%+v", target)
		assert.Equal(t, "llm.GenerationProgressed", frames[0].EventType, "%+v", target)
	}
	tenant, err := streams.RangeSince(ctx, usecase.StreamTarget{TenantID: "00000000-0000-4000-8000-0000000002f1"}, "0-0")
	require.NoError(t, err)
	assert.Empty(t, tenant, "LLM events do not reach the tenant administrators")
}

func TestFanout_ANotificationEventReachesOnlyTheUserItNames(t *testing.T) {
	client := newClient(t)
	routes, err := routingfile.Load("../../../config/routing.yaml")
	require.NoError(t, err)
	fanout := usecase.NewFanoutService(valkey.NewEventStore(client, 10*time.Minute, 15*time.Minute), routes, usecase.CallerCheckOff)
	streams := valkey.NewStreamStore(client)
	ctx := context.Background()
	const tenant = "00000000-0000-4000-8000-0000000003f1"
	const user = "00000000-0000-4000-8000-0000000003a1"
	const other = "00000000-0000-4000-8000-0000000003a2"

	name, err := fanout.Ingest(ctx, usecase.IngestInput{
		Source:      "notification-svc",
		EventType:   "NotificationCreated",
		TenantID:    tenant,
		Payload:     []byte(`{"user_id":"` + user + `","title":"t"}`),
		RawEnvelope: []byte(`{"type":"NotificationCreated"}`),
	})
	require.NoError(t, err)
	assert.Equal(t, "notification.NotificationCreated", name)

	frames, err := streams.RangeSince(ctx, usecase.StreamTarget{TenantID: tenant, UserID: user}, "0-0")
	require.NoError(t, err)
	require.Len(t, frames, 1)
	assert.Equal(t, "notification.NotificationCreated", frames[0].EventType)

	for _, target := range []usecase.StreamTarget{{TenantID: tenant, UserID: other}, {TenantID: tenant}} {
		frames, err := streams.RangeSince(ctx, target, "0-0")
		require.NoError(t, err)
		assert.Empty(t, frames, "%+v", target)
	}
}
