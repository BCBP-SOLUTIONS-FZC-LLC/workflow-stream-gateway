package usecase

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/BCBP-SOLUTIONS-FZC-LLC/workflow-stream-gateway/internal/domain"
)

var ErrUnknownEventType = errors.New("unknown event type")

var ErrInvalidPayload = errors.New("event payload does not match expected schema for its type")

var ErrCallerNotAllowed = errors.New("the caller may not publish for this source")

type CallerCheck bool

const (
	CallerCheckOn  CallerCheck = true
	CallerCheckOff CallerCheck = false
)

type target struct {
	users       []string
	departments []string
}

func resolveTarget(payload []byte, recipientField string) (target, error) {
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(payload, &fields); err != nil {
		return target{}, fmt.Errorf("%w: %v", ErrInvalidPayload, err)
	}
	if fields == nil {
		return target{}, fmt.Errorf("%w: the payload must be a JSON object", ErrInvalidPayload)
	}
	if recipientField != "" {
		return resolveSingleUser(fields, recipientField)
	}
	raw := fields["recipients"]
	if len(raw) == 0 || string(raw) == "null" {
		return target{}, fmt.Errorf("%w: recipients is required", ErrInvalidPayload)
	}
	var entries []*domain.Recipient
	if err := json.Unmarshal(raw, &entries); err != nil {
		return target{}, fmt.Errorf("%w: recipients must be a list of {kind, id}: %v", ErrInvalidPayload, err)
	}
	var t target
	seen := map[domain.Recipient]bool{}
	for i, entry := range entries {
		if entry == nil {
			return target{}, fmt.Errorf("%w: recipients[%d] must be an object", ErrInvalidPayload, i)
		}
		if err := entry.Validate(); err != nil {
			return target{}, fmt.Errorf("%w: recipients[%d]: %v", ErrInvalidPayload, i, err)
		}
		if seen[*entry] {
			continue
		}
		seen[*entry] = true
		if entry.Kind == domain.RecipientUser {
			t.users = append(t.users, entry.ID)
		} else {
			t.departments = append(t.departments, entry.ID)
		}
	}
	return t, nil
}

func resolveSingleUser(fields map[string]json.RawMessage, field string) (target, error) {
	var id string
	if err := json.Unmarshal(fields[field], &id); err != nil || !domain.IsCanonicalID(id) {
		return target{}, fmt.Errorf("%w: %s must be a UUID in lower-case canonical form", ErrInvalidPayload, field)
	}
	return target{users: []string{id}}, nil
}

func reachesTenantAdmins(route domain.Route, payload []byte) (bool, error) {
	if !route.TenantAdmins || len(route.TenantAdminsExceptSubjects) == 0 {
		return route.TenantAdmins, nil
	}
	var fields struct {
		SubjectType string `json:"subject_type"`
	}
	if err := json.Unmarshal(payload, &fields); err != nil {
		return false, fmt.Errorf("%w: subject_type must be a string: %v", ErrInvalidPayload, err)
	}
	return route.ReachesTenantAdmins(fields.SubjectType), nil
}

func withhold(rawEnvelope, payload []byte, names []string) ([]byte, error) {
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(payload, &fields); err != nil {
		return nil, fmt.Errorf("%w: %v", ErrInvalidPayload, err)
	}
	before := len(fields)
	for _, name := range names {
		delete(fields, name)
	}
	if len(fields) == before {
		return rawEnvelope, nil
	}
	data, err := json.Marshal(fields)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", ErrInvalidPayload, err)
	}
	var envelope map[string]json.RawMessage
	if err := json.Unmarshal(rawEnvelope, &envelope); err != nil {
		return nil, fmt.Errorf("%w: %v", ErrInvalidPayload, err)
	}
	if envelope == nil {
		return nil, fmt.Errorf("%w: the envelope must be a JSON object", ErrInvalidPayload)
	}
	envelope["data"] = data
	stored, err := json.Marshal(envelope)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", ErrInvalidPayload, err)
	}
	return stored, nil
}

type EventStreamStore interface {
	AppendEvent(ctx context.Context, tenantID, userID, eventType string, rawEnvelope []byte) error
	AppendBroadcastEvent(ctx context.Context, tenantID, eventType string, rawEnvelope []byte) error
	AppendDepartmentEvent(ctx context.Context, tenantID, departmentID, eventType string, rawEnvelope []byte) error
}

type IngestInput struct {
	Source      string
	Caller      string
	EventType   string
	TenantID    string
	Payload     []byte
	RawEnvelope []byte
}

type FanoutService struct {
	store       EventStreamStore
	routes      *domain.RoutingTable
	callerCheck CallerCheck
}

func NewFanoutService(store EventStreamStore, routes *domain.RoutingTable, callerCheck CallerCheck) *FanoutService {
	return &FanoutService{store: store, routes: routes, callerCheck: callerCheck}
}

func (s *FanoutService) Ingest(ctx context.Context, in IngestInput) (string, error) {
	route, ok := s.routes.Lookup(in.Source, in.EventType)
	if !ok {
		return "", ErrUnknownEventType
	}
	name := route.StreamEventType()
	if s.callerCheck == CallerCheckOn && !route.Admits(in.Caller) {
		return name, ErrCallerNotAllowed
	}
	if !domain.IsCanonicalID(in.TenantID) {
		return name, fmt.Errorf("%w: tenant_id must be a lower-case UUID", ErrInvalidPayload)
	}
	t, err := resolveTarget(in.Payload, route.RecipientField)
	if err != nil {
		return name, err
	}
	toAdmins, err := reachesTenantAdmins(route, in.Payload)
	if err != nil {
		return name, err
	}
	event, err := withhold(in.RawEnvelope, in.Payload, route.WithheldFields)
	if err != nil {
		return name, err
	}

	for _, userID := range t.users {
		if err := s.store.AppendEvent(ctx, in.TenantID, userID, name, event); err != nil {
			return name, fmt.Errorf("append event: %w", err)
		}
	}

	if toAdmins {
		if err := s.store.AppendBroadcastEvent(ctx, in.TenantID, name, event); err != nil {
			return name, fmt.Errorf("append broadcast event: %w", err)
		}
	}

	for _, departmentID := range t.departments {
		if err := s.store.AppendDepartmentEvent(ctx, in.TenantID, departmentID, name, event); err != nil {
			return name, fmt.Errorf("append department event: %w", err)
		}
	}

	return name, nil
}
