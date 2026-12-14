package broker

import (
	"bytes"
	"encoding/json"
	"slices"
	"strings"
	"sync"

	"github.com/rroblf01/bunnymq/internal/model"
)

// Runtime parameters, as RabbitMQ's rabbit_runtime_parameters: per-vhost
// values of a component (shovel, federation-upstream...) that the
// component's handler validates and acts on. They are kept with the vhost and
// survive a restart.

// Parameter is a runtime parameter.
type Parameter struct {
	Component string          `json:"component"`
	Name      string          `json:"name"`
	Value     json.RawMessage `json:"value"`
}

// ParameterHandler implements a parameter component.
type ParameterHandler interface {
	// Validate returns the problems of a value, as RabbitMQ words them; none
	// means it is valid.
	Validate(v *VHost, name string, value json.RawMessage, user string) []string
	// Notify applies a value that was set (or restored at startup).
	Notify(v *VHost, name string, value json.RawMessage, user string)
	// NotifyClear removes a value.
	NotifyClear(v *VHost, name string, user string)
}

// ValidationError is a refused parameter value.
type ValidationError struct{ Problems []string }

func (e *ValidationError) Error() string {
	return "Validation failed\n\n" + strings.Join(e.Problems, "\n") + "\n"
}

type paramRegistry struct {
	mu       sync.RWMutex
	handlers map[string]ParameterHandler
}

// RegisterParameterComponent installs the handler of a component.
func (b *Broker) RegisterParameterComponent(component string, h ParameterHandler) {
	b.params.mu.Lock()
	defer b.params.mu.Unlock()
	if b.params.handlers == nil {
		b.params.handlers = map[string]ParameterHandler{}
	}
	b.params.handlers[component] = h
}

func (b *Broker) parameterHandler(component string) ParameterHandler {
	b.params.mu.RLock()
	defer b.params.mu.RUnlock()
	return b.params.handlers[component]
}

// HasParameterComponent reports whether a component is registered.
func (b *Broker) HasParameterComponent(component string) bool {
	return b.parameterHandler(component) != nil
}

// StartParameters notifies the handlers of the parameters restored at
// startup. It is called once the handlers are registered.
func (b *Broker) StartParameters() {
	for _, v := range b.VHosts() {
		for _, p := range v.Parameters("") {
			if h := b.parameterHandler(p.Component); h != nil {
				h.Notify(v, p.Name, p.Value, InternalActor)
			}
		}
	}
}

// SetParameter validates and stores a parameter, then tells its handler.
func (v *VHost) SetParameter(user, component, name string, value json.RawMessage) error {
	h := v.broker.parameterHandler(component)
	if h == nil {
		return &ValidationError{Problems: []string{"component " + component + " not found"}}
	}
	if problems := h.Validate(v, name, value, user); len(problems) > 0 {
		return &ValidationError{Problems: problems}
	}
	value = canonicalJSON(value)
	if old, ok := v.Parameter(component, name); ok && bytes.Equal(old, value) {
		return nil
	}
	return v.broker.exec(&command{Op: opParamSet, Actor: user, VHost: v.Name, Component: component, Name: name, Value: value})
}

func applyParamSet(b *Broker, c *command) error {
	v, err := commandVHost(b, c)
	if err != nil {
		return err
	}
	user, component, name, value := c.Actor, c.Component, c.Name, c.Value
	v.mu.Lock()
	if v.params == nil {
		v.params = map[string]map[string]json.RawMessage{}
	}
	if v.params[component] == nil {
		v.params[component] = map[string]json.RawMessage{}
	}
	// As in RabbitMQ, setting the value a parameter already has changes
	// nothing: no event, and the component is not told.
	if old, ok := v.params[component][name]; ok && bytes.Equal(old, value) {
		v.mu.Unlock()
		return nil
	}
	v.params[component][name] = value
	v.mu.Unlock()
	v.broker.save()
	v.broker.Emit("parameter.set", user, model.Table{"component": component, "name": name, "vhost": v.Name})
	if h := b.parameterHandler(component); h != nil {
		h.Notify(v, name, value, user)
	}
	return nil
}

// ClearParameter removes a parameter and tells its handler. It reports
// whether the parameter existed.
func (v *VHost) ClearParameter(user, component, name string) bool {
	if _, ok := v.Parameter(component, name); !ok {
		return false
	}
	return v.broker.exec(&command{Op: opParamClear, Actor: user, VHost: v.Name, Component: component, Name: name}) == nil
}

func applyParamClear(b *Broker, c *command) error {
	v, err := commandVHost(b, c)
	if err != nil {
		return err
	}
	if !v.clearParameter(c.Actor, c.Component, c.Name) {
		return errf(CodeNotFound, "parameter %q of component %q not found", c.Name, c.Component)
	}
	return nil
}

// clearParameter removes a parameter and tells its handler.
func (v *VHost) clearParameter(user, component, name string) bool {
	v.mu.Lock()
	_, ok := v.params[component][name]
	if ok {
		delete(v.params[component], name)
	}
	v.mu.Unlock()
	if !ok {
		return false
	}
	v.broker.save()
	v.broker.Emit("parameter.cleared", user, model.Table{"component": component, "name": name, "vhost": v.Name})
	if h := v.broker.parameterHandler(component); h != nil {
		h.NotifyClear(v, name, user)
	}
	return true
}

// Parameter returns a parameter's value.
func (v *VHost) Parameter(component, name string) (json.RawMessage, bool) {
	v.mu.RLock()
	defer v.mu.RUnlock()
	val, ok := v.params[component][name]
	return val, ok
}

// Parameters lists the vhost's parameters of a component (all components
// when it is empty), sorted.
func (v *VHost) Parameters(component string) []Parameter {
	v.mu.RLock()
	var out []Parameter
	for c, m := range v.params {
		if component != "" && c != component {
			continue
		}
		for n, val := range m {
			out = append(out, Parameter{Component: c, Name: n, Value: val})
		}
	}
	v.mu.RUnlock()
	slices.SortFunc(out, func(a, b Parameter) int {
		if c := strings.Compare(a.Component, b.Component); c != 0 {
			return c
		}
		return strings.Compare(a.Name, b.Name)
	})
	return out
}

// clearParameters drops the parameters of a deleted vhost.
func (v *VHost) clearParameters(actor string) {
	for _, p := range v.Parameters("") {
		v.clearParameter(actor, p.Component, p.Name)
	}
}

// canonicalJSON re-encodes a value with its object keys sorted, as RabbitMQ
// stores parameter values as Erlang maps and gives them back in key order.
func canonicalJSON(value json.RawMessage) json.RawMessage {
	d := json.NewDecoder(bytes.NewReader(value))
	d.UseNumber()
	var x any
	if d.Decode(&x) != nil {
		return value
	}
	b, err := json.Marshal(x)
	if err != nil {
		return value
	}
	return b
}
