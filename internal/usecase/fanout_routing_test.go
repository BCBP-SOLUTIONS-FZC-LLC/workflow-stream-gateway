package usecase

import (
	"context"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/BCBP-SOLUTIONS-FZC-LLC/workflow-stream-gateway/internal/domain"
)

func twoServiceTable(t *testing.T) *domain.RoutingTable {
	t.Helper()
	yes, no := true, false
	table, err := domain.NewRoutingTable(domain.RoutingFile{
		Version: 1,
		Services: map[string]domain.ServiceRoutes{
			"workflow": {Source: workflowSource, Callers: []string{workflowCaller}, TenantAdmins: &yes, Events: []string{"Shared"}},
			"llm":      {Source: llmSource, Callers: []string{llmCaller}, TenantAdmins: &no, Events: []string{"Shared"}},
		},
	})
	require.NoError(t, err)
	return table
}

func TestFanoutService_Ingest_TheSameTypeUnderTwoServicesRoutesBySource(t *testing.T) {
	payload := recipients(users("00000000-0000-4000-8000-0000000000a1"), dept("00000000-0000-4000-8000-0000000000d0"))

	store := &fakeEventStore{}
	name, err := NewFanoutService(store, twoServiceTable(t), CallerCheckOff).Ingest(context.Background(),
		IngestInput{Source: llmSource, EventType: "Shared", TenantID: "00000000-0000-4000-8000-0000000000a1", Payload: payload})

	require.NoError(t, err)
	assert.Equal(t, "llm.Shared", name)
	require.Len(t, store.appended, 1)
	assert.Equal(t, "llm.Shared", store.appended[0].eventType)
	assert.Empty(t, store.broadcast, "the llm section does not reach tenant administrators")
	require.Len(t, store.department, 1)

	store = &fakeEventStore{}
	name, err = NewFanoutService(store, twoServiceTable(t), CallerCheckOff).Ingest(context.Background(),
		IngestInput{Source: workflowSource, EventType: "Shared", TenantID: "00000000-0000-4000-8000-0000000000a1", Payload: payload})

	require.NoError(t, err)
	assert.Equal(t, "workflow.Shared", name)
	require.Len(t, store.broadcast, 1)
	assert.Equal(t, "workflow.Shared", store.broadcast[0].eventType)
}

func TestFanoutService_Ingest_ATypeUnderAnotherSourceIsUnknown(t *testing.T) {
	store := &fakeEventStore{}

	name, err := NewFanoutService(store, workflowTable(t), CallerCheckOff).Ingest(context.Background(),
		IngestInput{Source: "tender-svc", EventType: eventTaskCreated, TenantID: "00000000-0000-4000-8000-0000000000a1", Payload: []byte(`{}`)})

	assert.ErrorIs(t, err, ErrUnknownEventType)
	assert.Empty(t, name)
	assert.Empty(t, store.appended)
	assert.Empty(t, store.broadcast)
}

func TestFanoutService_Ingest_ReadsTheRecipientList(t *testing.T) {
	for name, tc := range map[string]struct {
		payload   string
		wantUsers []string
		wantDepts []string
	}{
		"users and departments": {
			`{"recipients":[{"kind":"user","id":"00000000-0000-4000-8000-0000000000a1"},{"kind":"department","id":"00000000-0000-4000-8000-0000000000d1"},{"kind":"user","id":"00000000-0000-4000-8000-0000000000a2"},{"kind":"department","id":"00000000-0000-4000-8000-0000000000d2"}]}`,
			[]string{"00000000-0000-4000-8000-0000000000a1", "00000000-0000-4000-8000-0000000000a2"}, []string{"00000000-0000-4000-8000-0000000000d1", "00000000-0000-4000-8000-0000000000d2"},
		},
		"repeats are written once": {
			`{"recipients":[{"kind":"user","id":"00000000-0000-4000-8000-0000000000a1"},{"kind":"user","id":"00000000-0000-4000-8000-0000000000a1"},{"kind":"department","id":"00000000-0000-4000-8000-0000000000d1"},{"kind":"department","id":"00000000-0000-4000-8000-0000000000d1"}]}`,
			[]string{"00000000-0000-4000-8000-0000000000a1"}, []string{"00000000-0000-4000-8000-0000000000d1"},
		},
		"a user and a department with the same id are both written": {
			`{"recipients":[{"kind":"user","id":"00000000-0000-4000-8000-0000000000e1"},{"kind":"department","id":"00000000-0000-4000-8000-0000000000e1"}]}`,
			[]string{"00000000-0000-4000-8000-0000000000e1"}, []string{"00000000-0000-4000-8000-0000000000e1"},
		},
		"extra entry fields are ignored": {
			`{"recipients":[{"kind":"user","id":"00000000-0000-4000-8000-0000000000a1","label":"Ann"}]}`,
			[]string{"00000000-0000-4000-8000-0000000000a1"}, nil,
		},
		"empty list": {`{"recipients":[]}`, nil, nil},
	} {
		t.Run(name, func(t *testing.T) {
			store := &fakeEventStore{}

			_, err := NewFanoutService(store, workflowTable(t), CallerCheckOff).Ingest(context.Background(),
				IngestInput{Source: workflowSource, EventType: eventTaskCreated, TenantID: "00000000-0000-4000-8000-0000000000a1", Payload: []byte(tc.payload)})

			require.NoError(t, err)
			var gotUsers, gotDepts []string
			for _, e := range store.appended {
				gotUsers = append(gotUsers, e.userID)
			}
			for _, e := range store.department {
				gotDepts = append(gotDepts, e.departmentID)
			}
			assert.Equal(t, tc.wantUsers, gotUsers)
			assert.Equal(t, tc.wantDepts, gotDepts)
			assert.Len(t, store.broadcast, 1)
		})
	}
}

func TestFanoutService_Ingest_RefusesAPayloadOfTheWrongShape(t *testing.T) {
	for name, payload := range map[string]string{
		"not an object":           `["00000000-0000-4000-8000-0000000000a1"]`,
		"null":                    `null`,
		"not JSON":                `{`,
		"recipients missing":      `{"other":1}`,
		"recipients null":         `{"recipients":null}`,
		"recipients is a number":  `{"recipients":7}`,
		"recipients is a map":     `{"recipients":{"kind":"user","id":"00000000-0000-4000-8000-0000000000a1"}}`,
		"entry is a string":       `{"recipients":["00000000-0000-4000-8000-0000000000a1"]}`,
		"entry is null":           `{"recipients":[null]}`,
		"kind missing":            `{"recipients":[{"id":"00000000-0000-4000-8000-0000000000a1"}]}`,
		"kind unknown":            `{"recipients":[{"kind":"group","id":"00000000-0000-4000-8000-0000000000a1"}]}`,
		"kind is a number":        `{"recipients":[{"kind":1,"id":"00000000-0000-4000-8000-0000000000a1"}]}`,
		"id missing":              `{"recipients":[{"kind":"user"}]}`,
		"id empty":                `{"recipients":[{"kind":"user","id":""}]}`,
		"id is a number":          `{"recipients":[{"kind":"user","id":7}]}`,
		"id not a uuid":           `{"recipients":[{"kind":"user","id":"u1"}]}`,
		"id upper-case":           `{"recipients":[{"kind":"user","id":"` + strings.ToUpper(uuidA) + `"}]}`,
		"id with a key separator": `{"recipients":[{"kind":"user","id":"` + uuidA + `:x"}]}`,
		"one bad among good":      `{"recipients":[{"kind":"user","id":"00000000-0000-4000-8000-0000000000a1"},{"kind":"team","id":"t1"}]}`,
	} {
		t.Run(name, func(t *testing.T) {
			store := &fakeEventStore{}

			_, err := NewFanoutService(store, workflowTable(t), CallerCheckOff).Ingest(context.Background(),
				IngestInput{Source: workflowSource, EventType: eventTaskCreated, TenantID: "00000000-0000-4000-8000-0000000000a1", Payload: []byte(payload)})

			assert.ErrorIs(t, err, ErrInvalidPayload)
			assert.Empty(t, store.appended, "nothing is written for a payload that does not decode")
			assert.Empty(t, store.broadcast)
			assert.Empty(t, store.department)
		})
	}
}

const (
	workflowCaller = "workflow-app/workflow-events-consumer"
	llmCaller      = "llm/llm-retrieval-generation"
	uuidA          = "00000000-0000-4000-8000-0000000000a1"
)

func TestFanoutService_Ingest_ACallerPublishesOnlyForItsOwnSection(t *testing.T) {
	for name, tc := range map[string]struct {
		source, caller string
		allowed        bool
	}{
		"workflow consumer for workflow":  {workflowSource, workflowCaller, true},
		"llm consumer for llm":            {llmSource, llmCaller, true},
		"llm consumer posing as workflow": {workflowSource, llmCaller, false},
		"workflow consumer posing as llm": {llmSource, workflowCaller, false},
		"no caller identity":              {workflowSource, "", false},
		"unknown caller":                  {workflowSource, "other/sa", false},
	} {
		t.Run(name, func(t *testing.T) {
			store := &fakeEventStore{}

			_, err := NewFanoutService(store, twoServiceTable(t), CallerCheckOn).Ingest(context.Background(), IngestInput{
				Source: tc.source, EventType: "Shared", TenantID: "00000000-0000-4000-8000-0000000000a1", Caller: tc.caller,
				Payload: recipients(users(uuidA)),
			})

			if tc.allowed {
				require.NoError(t, err)
				assert.Len(t, store.appended, 1)
				return
			}
			assert.ErrorIs(t, err, ErrCallerNotAllowed)
			assert.Empty(t, store.appended, "nothing is written for a caller outside the section")
			assert.Empty(t, store.broadcast)
			assert.Empty(t, store.department)
		})
	}
}

func TestFanoutService_Ingest_AnUnlistedPairIsUnknownWhoeverTheCaller(t *testing.T) {
	_, err := NewFanoutService(&fakeEventStore{}, twoServiceTable(t), CallerCheckOn).Ingest(context.Background(),
		IngestInput{Source: "tender-svc", EventType: "Shared", TenantID: "00000000-0000-4000-8000-0000000000a1", Caller: "other/sa", Payload: []byte(`{}`)})

	assert.ErrorIs(t, err, ErrUnknownEventType)
}

func TestFanoutService_Ingest_WithTheCallerCheckOffAnyCallerIsAdmitted(t *testing.T) {
	store := &fakeEventStore{}

	_, err := NewFanoutService(store, twoServiceTable(t), CallerCheckOff).Ingest(context.Background(),
		IngestInput{Source: workflowSource, EventType: "Shared", TenantID: "00000000-0000-4000-8000-0000000000a1", Payload: recipients(users(uuidA))})

	require.NoError(t, err)
	assert.Len(t, store.appended, 1)
}

func TestFanoutService_Ingest_ARecipientFieldAddressesTheOneUserItNames(t *testing.T) {
	no := false
	table, err := domain.NewRoutingTable(domain.RoutingFile{Version: 1, Services: map[string]domain.ServiceRoutes{
		"notification": {Source: "notification-svc", Callers: []string{workflowCaller}, TenantAdmins: &no, RecipientField: "user_id", Events: []string{"NotificationCreated"}},
	}})
	require.NoError(t, err)
	in := IngestInput{Source: "notification-svc", EventType: "NotificationCreated", TenantID: "00000000-0000-4000-8000-0000000000a1"}

	store := &fakeEventStore{}
	svc := NewFanoutService(store, table, CallerCheckOff)
	in.Payload = []byte(`{"user_id":"00000000-0000-4000-8000-0000000000a2","title":"t"}`)
	name, err := svc.Ingest(context.Background(), in)
	require.NoError(t, err)
	assert.Equal(t, "notification.NotificationCreated", name)
	require.Len(t, store.appended, 1)
	assert.Empty(t, store.broadcast, "never to tenant administrators")

	for _, bad := range []string{`{}`, `{"user_id":"not-a-uuid"}`, `{"user_id":null}`, `{"recipients":[]}`} {
		in.Payload = []byte(bad)
		_, err = svc.Ingest(context.Background(), in)
		assert.ErrorIs(t, err, ErrInvalidPayload, bad)
	}
}

func TestNewRoutingTable_RecipientFieldMustBeSnakeCase(t *testing.T) {
	no := false
	_, err := domain.NewRoutingTable(domain.RoutingFile{Version: 1, Services: map[string]domain.ServiceRoutes{
		"n": {Source: "s", Callers: []string{workflowCaller}, TenantAdmins: &no, RecipientField: "User-Id", Events: []string{"E"}},
	}})
	assert.ErrorContains(t, err, "recipient_field")
}

func TestFanoutService_Ingest_WithheldFieldsReachNoTier(t *testing.T) {
	const user, department = "00000000-0000-4000-8000-0000000000a2", "00000000-0000-4000-8000-0000000000d0"
	names := string(recipients(users(user), dept(department)))
	payload := strings.TrimSuffix(names, "}") + `,"task_id":"t-1","count":12345678901234567890,"resolved_inputs":{"to":"a@example.com"},"output_mapping":[],"mapped_outputs":{"mail_id":"secret"}}`
	raw := `{"id":"e-1","type":"WorkflowTaskCompleted","data":` + payload + `}`
	store := &fakeEventStore{}

	_, err := NewFanoutService(store, workflowTable(t), CallerCheckOff).Ingest(context.Background(), IngestInput{
		Source: workflowSource, EventType: "WorkflowTaskCompleted", TenantID: "00000000-0000-4000-8000-0000000000a1",
		Payload: []byte(payload), RawEnvelope: []byte(raw),
	})

	require.NoError(t, err)
	require.Len(t, store.appended, 1)
	require.Len(t, store.broadcast, 1)
	require.Len(t, store.department, 1)
	want := `{"id":"e-1","type":"WorkflowTaskCompleted","data":` + strings.TrimSuffix(names, "}") + `,"task_id":"t-1","count":12345678901234567890}}`
	for tier, got := range map[string][]byte{
		"user": store.appended[0].rawEnvelope, "administrators": store.broadcast[0].rawEnvelope, "department": store.department[0].rawEnvelope,
	} {
		assert.JSONEq(t, want, string(got), tier)
		assert.Contains(t, string(got), "12345678901234567890", "a large number keeps its digits")
	}
}

func TestFanoutService_Ingest_AnEventWithoutWithheldFieldsIsStoredByteForByte(t *testing.T) {
	payload := recipients(users("00000000-0000-4000-8000-0000000000a2"))
	raw := []byte(`{ "type":"WorkflowTaskCompleted",  "data":` + string(payload) + ` }`)
	store := &fakeEventStore{}

	_, err := NewFanoutService(store, workflowTable(t), CallerCheckOff).Ingest(context.Background(), IngestInput{
		Source: workflowSource, EventType: "WorkflowTaskCompleted", TenantID: "00000000-0000-4000-8000-0000000000a1",
		Payload: payload, RawEnvelope: raw,
	})

	require.NoError(t, err)
	require.Len(t, store.appended, 1)
	assert.Equal(t, string(raw), string(store.appended[0].rawEnvelope))
}

func TestFanoutService_Ingest_AWithheldFieldInAnUnreadableEnvelopeIsRefused(t *testing.T) {
	payload := []byte(`{"recipients":[],"mapped_outputs":{}}`)
	for _, raw := range []string{`not json`, `null`} {
		store := &fakeEventStore{}

		_, err := NewFanoutService(store, workflowTable(t), CallerCheckOff).Ingest(context.Background(), IngestInput{
			Source: workflowSource, EventType: "WorkflowTaskCompleted", TenantID: "00000000-0000-4000-8000-0000000000a1",
			Payload: payload, RawEnvelope: []byte(raw),
		})

		assert.ErrorIs(t, err, ErrInvalidPayload, raw)
		assert.Zero(t, store.calls, raw)
	}
}

func TestNewRoutingTable_WithheldFieldsAreCheckedAgainstTheFieldsTheGatewayReads(t *testing.T) {
	no := false
	for name, tc := range map[string]struct {
		withheld       []string
		recipientField string
		want           string
	}{
		"not snake case":           {[]string{"Mapped-Outputs"}, "", "withheld_fields"},
		"listed twice":             {[]string{"a", "a"}, "", "listed twice"},
		"the recipients list":      {[]string{"recipients"}, "", "names the readers"},
		"the recipient field used": {[]string{"user_id"}, "user_id", "names the readers"},
	} {
		_, err := domain.NewRoutingTable(domain.RoutingFile{Version: 1, Services: map[string]domain.ServiceRoutes{
			"n": {Source: "s", Callers: []string{workflowCaller}, TenantAdmins: &no, RecipientField: tc.recipientField, WithheldFields: tc.withheld, Events: []string{"E"}},
		}})
		assert.ErrorContains(t, err, tc.want, name)
	}
}

func TestFanoutService_Ingest_AnExceptedSubjectsEventSkipsTheTenantAdmins(t *testing.T) {
	yes := true
	table, err := domain.NewRoutingTable(domain.RoutingFile{Version: 1, Services: map[string]domain.ServiceRoutes{
		"workflow": {
			Source: workflowSource, Callers: []string{workflowCaller}, TenantAdmins: &yes,
			TenantAdminsExceptSubjects: []string{"tender"}, Events: []string{eventTaskCreated},
		},
	}})
	require.NoError(t, err)
	list := `"recipients":[{"kind":"user","id":"` + uuidA + `"}]`

	for name, tc := range map[string]struct {
		payload   string
		broadcast int
		err       error
	}{
		"excepted":                     {`{"subject_type":"tender",` + list + `}`, 0, nil},
		"another subject":              {`{"subject_type":"project",` + list + `}`, 1, nil},
		"no subject type":              {`{` + list + `}`, 1, nil},
		"null subject type":            {`{"subject_type":null,` + list + `}`, 1, nil},
		"a subject type of wrong type": {`{"subject_type":["tender"],` + list + `}`, 0, ErrInvalidPayload},
	} {
		t.Run(name, func(t *testing.T) {
			store := &fakeEventStore{}

			_, err := NewFanoutService(store, table, CallerCheckOff).Ingest(context.Background(),
				IngestInput{Source: workflowSource, EventType: eventTaskCreated, TenantID: uuidA, Payload: []byte(tc.payload)})

			require.ErrorIs(t, err, tc.err)
			assert.Len(t, store.broadcast, tc.broadcast)
			if tc.err == nil {
				assert.Len(t, store.appended, 1)
			} else {
				assert.Zero(t, store.calls)
			}
		})
	}
}
