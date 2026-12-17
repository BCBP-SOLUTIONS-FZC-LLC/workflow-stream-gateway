package domain

import (
	"errors"
	"fmt"
	"regexp"
	"slices"
	"sort"
)

const RoutingFormatVersion = 1

type RoutingFile struct {
	Version  int                      `yaml:"version"`
	Services map[string]ServiceRoutes `yaml:"services"`
}

type ServiceRoutes struct {
	Source       string   `yaml:"source"`
	Callers      []string `yaml:"callers"`
	TenantAdmins *bool    `yaml:"tenant_admins"`
	Events       []string `yaml:"events"`
	// RecipientField names a payload field holding the one user the event is for. Unset, the payload's `recipients` list names the readers.
	RecipientField string `yaml:"recipient_field"`
	// WithheldFields names payload fields removed before an event is stored, for every reader (LLD §6).
	WithheldFields []string `yaml:"withheld_fields"`
	// TenantAdminsExceptSubjects lists the payload `subject_type` values whose events do not reach the administrators (LLD §6.2).
	TenantAdminsExceptSubjects []string `yaml:"tenant_admins_except_subjects"`
}

type Route struct {
	Service      string
	EventType    string
	TenantAdmins bool
	Callers      []string
	// RecipientField, WithheldFields and TenantAdminsExceptSubjects: see ServiceRoutes.
	RecipientField             string
	WithheldFields             []string
	TenantAdminsExceptSubjects []string
}

func (r Route) ReachesTenantAdmins(subjectType string) bool {
	return r.TenantAdmins && !slices.Contains(r.TenantAdminsExceptSubjects, subjectType)
}

func (r Route) Admits(caller string) bool {
	return caller != "" && slices.Contains(r.Callers, caller)
}

type RecipientKind string

const (
	RecipientUser       RecipientKind = "user"
	RecipientDepartment RecipientKind = "department"
)

var canonicalIDPattern = regexp.MustCompile(`^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$`)

func IsCanonicalID(id string) bool {
	return canonicalIDPattern.MatchString(id)
}

var callerPattern = regexp.MustCompile(`^[a-z0-9]([-a-z0-9]*[a-z0-9])?/[a-z0-9]([-a-z0-9.]*[a-z0-9])?$`)

type Recipient struct {
	Kind RecipientKind `json:"kind"`
	ID   string        `json:"id"`
}

func (r Recipient) Validate() error {
	if r.Kind != RecipientUser && r.Kind != RecipientDepartment {
		return fmt.Errorf("kind %q must be user or department", r.Kind)
	}
	if !IsCanonicalID(r.ID) {
		return errors.New("id must be a UUID in lower-case canonical form")
	}
	return nil
}

func (r Route) StreamEventType() string {
	return r.Service + "." + r.EventType
}

type routeKey struct {
	source    string
	eventType string
}

type RoutingTable struct {
	routes   map[routeKey]Route
	services map[string][]string
}

var serviceNamePattern = regexp.MustCompile(`^[a-z][a-z0-9-]*$`)

var payloadFieldPattern = regexp.MustCompile(`^[a-z][a-z0-9_]*$`)

var eventTypePattern = regexp.MustCompile(`^[A-Za-z][A-Za-z0-9_.-]*$`)

func NewRoutingTable(f RoutingFile) (*RoutingTable, error) {
	if f.Version != RoutingFormatVersion {
		return nil, fmt.Errorf("version must be %d, got %d", RoutingFormatVersion, f.Version)
	}
	if len(f.Services) == 0 {
		return nil, errors.New("at least one service is required")
	}
	t := &RoutingTable{routes: map[routeKey]Route{}, services: map[string][]string{}}
	sources := map[string]string{}
	for _, name := range sortedKeys(f.Services) {
		svc := f.Services[name]
		if err := checkService(name, svc, sources); err != nil {
			return nil, err
		}
		events := append([]string(nil), svc.Events...)
		sort.Strings(events)
		for i, eventType := range events {
			if err := checkEvent(name, eventType); err != nil {
				return nil, err
			}
			if i > 0 && events[i-1] == eventType {
				return nil, fmt.Errorf("service %q: event type %q is listed twice", name, eventType)
			}
			t.routes[routeKey{svc.Source, eventType}] = Route{
				Service:        name,
				EventType:      eventType,
				TenantAdmins:   *svc.TenantAdmins,
				Callers:        append([]string(nil), svc.Callers...),
				RecipientField: svc.RecipientField,
				WithheldFields: append([]string(nil), svc.WithheldFields...),

				TenantAdminsExceptSubjects: append([]string(nil), svc.TenantAdminsExceptSubjects...),
			}
			t.services[name] = append(t.services[name], eventType)
		}
	}
	return t, nil
}

func checkService(name string, svc ServiceRoutes, sources map[string]string) error {
	if !serviceNamePattern.MatchString(name) {
		return fmt.Errorf("service %q: name must be lowercase letters, digits and dashes", name)
	}
	if svc.Source == "" {
		return fmt.Errorf("service %q: source is required", name)
	}
	if other, taken := sources[svc.Source]; taken {
		return fmt.Errorf("source %q is used by two services (%s, %s)", svc.Source, other, name)
	}
	sources[svc.Source] = name
	if err := checkCallers(name, svc.Callers); err != nil {
		return err
	}
	if svc.TenantAdmins == nil {
		return fmt.Errorf("service %q: tenant_admins is required", name)
	}
	if svc.RecipientField != "" && !payloadFieldPattern.MatchString(svc.RecipientField) {
		return fmt.Errorf("service %q: recipient_field %q must be a lower-case snake_case field name", name, svc.RecipientField)
	}
	if err := checkWithheldFields(name, svc); err != nil {
		return err
	}
	if err := checkExceptSubjects(name, svc); err != nil {
		return err
	}
	if len(svc.Events) == 0 {
		return fmt.Errorf("service %q: at least one event is required", name)
	}
	return nil
}

func checkExceptSubjects(service string, svc ServiceRoutes) error {
	if len(svc.TenantAdminsExceptSubjects) > 0 && !*svc.TenantAdmins {
		return fmt.Errorf("service %q: tenant_admins_except_subjects needs tenant_admins to be true", service)
	}
	seen := map[string]bool{}
	for _, subject := range svc.TenantAdminsExceptSubjects {
		if !payloadFieldPattern.MatchString(subject) {
			return fmt.Errorf("service %q: tenant_admins_except_subjects entry %q must be lower-case snake_case", service, subject)
		}
		if seen[subject] {
			return fmt.Errorf("service %q: tenant_admins_except_subjects entry %q is listed twice", service, subject)
		}
		seen[subject] = true
	}
	return nil
}

func checkWithheldFields(service string, svc ServiceRoutes) error {
	seen := map[string]bool{}
	for _, field := range svc.WithheldFields {
		if !payloadFieldPattern.MatchString(field) {
			return fmt.Errorf("service %q: withheld_fields entry %q must be a lower-case snake_case field name", service, field)
		}
		if field == "recipients" || field == svc.RecipientField {
			return fmt.Errorf("service %q: withheld_fields entry %q names the readers and cannot be withheld", service, field)
		}
		if seen[field] {
			return fmt.Errorf("service %q: withheld_fields entry %q is listed twice", service, field)
		}
		seen[field] = true
	}
	return nil
}

func checkCallers(service string, callers []string) error {
	if len(callers) == 0 {
		return fmt.Errorf("service %q: at least one caller is required", service)
	}
	seen := map[string]bool{}
	for _, caller := range callers {
		if !callerPattern.MatchString(caller) {
			return fmt.Errorf("service %q: caller %q must be <namespace>/<service account>", service, caller)
		}
		if seen[caller] {
			return fmt.Errorf("service %q: caller %q is listed twice", service, caller)
		}
		seen[caller] = true
	}
	return nil
}

func checkEvent(service, eventType string) error {
	if eventType == "" {
		return fmt.Errorf("service %q: an event type is empty", service)
	}
	if !eventTypePattern.MatchString(eventType) {
		return fmt.Errorf("service %q: event type %q must be letters, digits, dots, dashes and underscores", service, eventType)
	}
	return nil
}

func (t *RoutingTable) Lookup(source, eventType string) (Route, bool) {
	r, ok := t.routes[routeKey{source, eventType}]
	return r, ok
}

func (t *RoutingTable) EventTypes(service string) []string {
	return append([]string(nil), t.services[service]...)
}

func sortedKeys[V any](m map[string]V) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}
