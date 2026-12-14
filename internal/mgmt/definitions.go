package mgmt

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"

	"github.com/rroblf01/bunnymq/internal/auth"
	"github.com/rroblf01/bunnymq/internal/broker"
	"github.com/rroblf01/bunnymq/internal/model"
)

// Definitions is RabbitMQ's definitions document, as exported by
// GET /api/definitions and `rabbitmqctl export_definitions`.
type Definitions struct {
	RabbitVersion    string               `json:"rabbit_version,omitempty"`
	RabbitMQVersion  string               `json:"rabbitmq_version,omitempty"`
	ProductName      string               `json:"product_name,omitempty"`
	ProductVersion   string               `json:"product_version,omitempty"`
	Format           string               `json:"rabbitmq_definition_format,omitempty"`
	ClusterName      string               `json:"original_cluster_name,omitempty"`
	Explanation      string               `json:"explanation,omitempty"`
	Users            []DefUser            `json:"users"`
	VHosts           []DefVHost           `json:"vhosts"`
	Permissions      []DefPermission      `json:"permissions"`
	TopicPermissions []DefTopicPermission `json:"topic_permissions"`
	Parameters       []json.RawMessage    `json:"parameters"`
	GlobalParameters []DefGlobalParam     `json:"global_parameters"`
	Policies         []DefPolicy          `json:"policies"`
	Queues           []DefQueue           `json:"queues"`
	Exchanges        []DefExchange        `json:"exchanges"`
	Bindings         []DefBinding         `json:"bindings"`
}

// DefTopicPermission is a topic permission entry.
type DefTopicPermission struct {
	User     string `json:"user"`
	VHost    string `json:"vhost"`
	Exchange string `json:"exchange"`
	Write    string `json:"write"`
	Read     string `json:"read"`
}

// DefParameter is a runtime parameter entry; BunnyMQ supports the
// vhost-limits component.
type DefParameter struct {
	Value     json.RawMessage `json:"value"`
	VHost     string          `json:"vhost"`
	Component string          `json:"component"`
	Name      string          `json:"name"`
}

// DefUser is a user entry.
type DefUser struct {
	Name             string         `json:"name"`
	PasswordHash     string         `json:"password_hash"`
	HashingAlgorithm string         `json:"hashing_algorithm,omitempty"`
	Tags             tagList        `json:"tags"`
	Limits           map[string]any `json:"limits"`
}

// DefVHost is a virtual host entry.
type DefVHost struct {
	Name             string         `json:"name"`
	Description      string         `json:"description,omitempty"`
	Tags             tagList        `json:"tags,omitempty"`
	DefaultQueueType string         `json:"default_queue_type,omitempty"`
	Metadata         map[string]any `json:"metadata,omitempty"`
	// Limits is an object of vhost limits (a list of objects is accepted
	// on import).
	Limits json.RawMessage `json:"limits,omitempty"`
}

// DefPermission is a permission entry.
type DefPermission struct {
	User      string `json:"user"`
	VHost     string `json:"vhost"`
	Configure string `json:"configure"`
	Write     string `json:"write"`
	Read      string `json:"read"`
}

// DefGlobalParam is a global runtime parameter such as cluster_name.
type DefGlobalParam struct {
	Name  string `json:"name"`
	Value any    `json:"value"`
}

// DefPolicy is a policy entry.
type DefPolicy struct {
	VHost      string      `json:"vhost"`
	Name       string      `json:"name"`
	Pattern    string      `json:"pattern"`
	ApplyTo    string      `json:"apply-to"`
	Definition model.Table `json:"definition"`
	Priority   int         `json:"priority"`
}

// DefQueue is a queue entry.
type DefQueue struct {
	Name       string      `json:"name"`
	VHost      string      `json:"vhost"`
	Durable    bool        `json:"durable"`
	AutoDelete bool        `json:"auto_delete"`
	Arguments  model.Table `json:"arguments"`
}

// DefExchange is an exchange entry.
type DefExchange struct {
	Name       string      `json:"name"`
	VHost      string      `json:"vhost"`
	Type       string      `json:"type"`
	Durable    bool        `json:"durable"`
	AutoDelete bool        `json:"auto_delete"`
	Internal   bool        `json:"internal,omitempty"` // omitted when false, as RabbitMQ does
	Arguments  model.Table `json:"arguments"`
}

// DefBinding is a binding entry.
type DefBinding struct {
	Source          string      `json:"source"`
	VHost           string      `json:"vhost"`
	Destination     string      `json:"destination"`
	DestinationType string      `json:"destination_type"`
	RoutingKey      string      `json:"routing_key"`
	Arguments       model.Table `json:"arguments"`
}

// ExportDefinitions builds the definitions document. When vhost is not
// empty only that vhost's objects are exported, without users and vhost
// fields, like GET /api/definitions/{vhost}.
func ExportDefinitions(b *broker.Broker, version, vhost string) Definitions {
	d := Definitions{
		RabbitVersion: version, RabbitMQVersion: version,
		ProductName: "BunnyMQ", ProductVersion: version,
		Users: []DefUser{}, VHosts: []DefVHost{}, Permissions: []DefPermission{},
		TopicPermissions: []DefTopicPermission{}, Parameters: []json.RawMessage{},
		GlobalParameters: []DefGlobalParam{{Name: "cluster_name", Value: b.ClusterName()}},
		Policies:         []DefPolicy{}, Queues: []DefQueue{}, Exchanges: []DefExchange{}, Bindings: []DefBinding{},
	}
	if vhost == "" {
		d.Format, d.ClusterName = "cluster", b.ClusterName()
		d.Explanation = "Definitions of cluster '" + d.ClusterName + "'"
	}
	vhosts := b.VHosts()
	sort.Slice(vhosts, func(i, j int) bool { return vhosts[i].Name < vhosts[j].Name })
	for _, v := range vhosts {
		if vhost != "" && v.Name != vhost {
			continue
		}
		m := v.Metadata()
		limits, _ := json.Marshal(limitsJSON(v.Limits()))
		d.VHosts = append(d.VHosts, DefVHost{
			Name: v.Name, Description: m.Description, Tags: m.Tags, DefaultQueueType: m.DefaultQueueType,
			Metadata: map[string]any{"description": m.Description, "tags": nonNilStrings(m.Tags)},
			Limits:   limits,
		})
		if l := v.Limits(); len(l) > 0 {
			param, _ := json.Marshal(DefParameter{VHost: v.Name, Component: "vhost-limits", Name: "limits", Value: limits})
			d.Parameters = append(d.Parameters, param)
		}
		for _, p := range v.Parameters("") {
			param, _ := json.Marshal(DefParameter{VHost: v.Name, Component: p.Component, Name: p.Name, Value: p.Value})
			d.Parameters = append(d.Parameters, param)
		}
		for _, p := range v.Policies() {
			d.Policies = append(d.Policies, DefPolicy{VHost: v.Name, Name: p.Name, Pattern: p.Pattern,
				ApplyTo: p.ApplyTo, Definition: nonNilTable(p.Definition), Priority: p.Priority})
		}
		for _, q := range v.Queues() {
			if q.Exclusive {
				continue
			}
			d.Queues = append(d.Queues, DefQueue{Name: q.Name, VHost: v.Name, Durable: q.Durable,
				AutoDelete: q.AutoDelete, Arguments: nonNilTable(q.Args)})
		}
		for _, e := range v.Exchanges() {
			if e.Name != "" && !strings.HasPrefix(e.Name, "amq.") {
				d.Exchanges = append(d.Exchanges, DefExchange{Name: e.Name, VHost: v.Name, Type: e.Type,
					Durable: e.Durable, AutoDelete: e.AutoDelete, Internal: e.Internal, Arguments: nonNilTable(e.Args)})
			}
			for _, bi := range e.Bindings() {
				if bi.DestinationType == "queue" {
					if q, ok := v.Queue(bi.Destination); ok && q.Exclusive {
						continue
					}
				}
				d.Bindings = append(d.Bindings, DefBinding{Source: e.Name, VHost: v.Name, Destination: bi.Destination,
					DestinationType: bi.DestinationType, RoutingKey: bi.RoutingKey, Arguments: nonNilTable(bi.Args)})
			}
		}
	}
	sort.Slice(d.Queues, func(i, j int) bool { return d.Queues[i].VHost+d.Queues[i].Name < d.Queues[j].VHost+d.Queues[j].Name })
	sort.Slice(d.Exchanges, func(i, j int) bool {
		return d.Exchanges[i].VHost+d.Exchanges[i].Name < d.Exchanges[j].VHost+d.Exchanges[j].Name
	})
	users := b.Auth().List()
	sort.Slice(users, func(i, j int) bool { return users[i].Name < users[j].Name })
	for _, u := range users {
		if vhost == "" {
			algorithm, hash := splitHash(u.Password)
			d.Users = append(d.Users, DefUser{Name: u.Name, PasswordHash: hash, HashingAlgorithm: algorithm,
				Tags: nonNilStrings(u.Tags), Limits: limitsJSON(u.Limits)})
		}
		for _, p := range u.TopicPermissions {
			if vhost != "" && p.VHost != vhost {
				continue
			}
			d.TopicPermissions = append(d.TopicPermissions, DefTopicPermission{User: u.Name, VHost: p.VHost,
				Exchange: p.Exchange, Write: p.Write, Read: p.Read})
		}
		for _, p := range u.Permissions {
			if vhost != "" && p.VHost != vhost {
				continue
			}
			d.Permissions = append(d.Permissions, DefPermission{User: u.Name, VHost: p.VHost,
				Configure: p.Configure, Write: p.Write, Read: p.Read})
		}
	}
	if vhost != "" {
		d.Users = nil
		d.VHosts = nil
		d.GlobalParameters = nil
	}
	return d
}

// splitHash returns the RabbitMQ hashing algorithm and hash of a stored
// password. BunnyMQ's legacy PBKDF2 hashes are exported unchanged.
func splitHash(stored string) (algorithm, hash string) {
	if a, h, ok := strings.Cut(stored, "$"); ok && strings.HasPrefix(a, "rabbit_password_hashing_") {
		return a, h
	}
	return "", stored
}

func nonNilStrings(s []string) []string {
	if s == nil {
		return []string{}
	}
	return s
}

// ImportDefinitions applies a definitions document: a RabbitMQ export or a
// BunnyMQ v1.0 snapshot. When vhost is not empty, objects without a vhost
// field are imported into it (POST /api/definitions/{vhost}). Unsupported
// sections, such as shovel parameters, are returned as warnings.
func ImportDefinitions(b *broker.Broker, data []byte, vhost string) ([]string, error) {
	var raw map[string]json.RawMessage
	if err := json.Unmarshal(data, &raw); err != nil {
		return nil, fmt.Errorf("invalid definitions: %w", err)
	}
	if snap, ok := legacySnapshot(raw, data); ok {
		return nil, b.Import(snap)
	}
	var d Definitions
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.UseNumber()
	if err := dec.Decode(&d); err != nil {
		return nil, fmt.Errorf("invalid definitions: %w", err)
	}
	var warnings []string
	var params, others []DefParameter
	skipped := 0
	for _, raw := range d.Parameters {
		var p DefParameter
		switch {
		case json.Unmarshal(raw, &p) != nil:
			skipped++
		case p.Component == "vhost-limits":
			params = append(params, p)
		case b.HasParameterComponent(p.Component):
			others = append(others, p)
		default:
			skipped++
		}
	}
	if skipped > 0 {
		warnings = append(warnings, fmt.Sprintf("%d runtime parameters of components that are not enabled (shovel, federation, ...) were skipped", skipped))
	}
	vh := func(name string) string {
		if name == "" {
			return vhost
		}
		return name
	}
	ensureVHost := func(name string) (*broker.VHost, error) {
		if name == "" {
			return nil, errors.New("definition without a vhost")
		}
		if v, ok := b.VHost(name); ok {
			return v, nil
		}
		if err := b.DeclareVHost(name); err != nil {
			return nil, err
		}
		v, _ := b.VHost(name)
		return v, nil
	}
	for _, gp := range d.GlobalParameters {
		if gp.Name == "cluster_name" {
			if name, ok := gp.Value.(string); ok && name != "" {
				if err := b.SetClusterName(name); err != nil {
					return warnings, err
				}
			}
		}
	}
	for _, dv := range d.VHosts {
		v, err := ensureVHost(dv.Name)
		if err != nil {
			return warnings, err
		}
		desc, tags := dv.Description, []string(dv.Tags)
		if s, ok := dv.Metadata["description"].(string); ok && desc == "" {
			desc = s
		}
		v.SetMetadata(broker.VHostMetadata{Description: desc, Tags: tags, DefaultQueueType: dv.DefaultQueueType})
		if l, ok := decodeLimits(dv.Limits); ok {
			v.SetLimits(l)
		}
	}
	// A vhost-limits parameter replaces the vhost's limits, as in RabbitMQ.
	for _, p := range params {
		v, err := ensureVHost(vh(p.VHost))
		if err != nil {
			return warnings, err
		}
		if l, ok := decodeLimits(p.Value); ok {
			v.SetLimits(l)
		}
	}
	for _, p := range others {
		v, err := ensureVHost(vh(p.VHost))
		if err != nil {
			return warnings, err
		}
		if err := v.SetParameter(broker.InternalActor, p.Component, p.Name, p.Value); err != nil {
			return warnings, fmt.Errorf("parameter %s %q: %w", p.Component, p.Name, err)
		}
	}
	for _, du := range d.Users {
		du := du
		err := b.Auth().Update(du.Name, func(u *auth.User) error {
			u.Tags = du.Tags
			if limits, ok := numberMap(du.Limits); ok {
				u.Limits = limits
			}
			return auth.SetPasswordHash(u, du.HashingAlgorithm, du.PasswordHash)
		})
		if err != nil {
			return warnings, fmt.Errorf("user %q: %w", du.Name, err)
		}
	}
	for _, p := range d.Permissions {
		if _, err := ensureVHost(vh(p.VHost)); err != nil {
			return warnings, err
		}
		if err := b.Auth().SetPermission(p.User, auth.Permission{VHost: vh(p.VHost),
			Configure: p.Configure, Write: p.Write, Read: p.Read}); err != nil {
			return warnings, fmt.Errorf("permission %s@%s: %w", p.User, vh(p.VHost), err)
		}
	}
	for _, p := range d.TopicPermissions {
		if _, err := ensureVHost(vh(p.VHost)); err != nil {
			return warnings, err
		}
		if _, err := b.Auth().SetTopicPermission(p.User, auth.TopicPermission{VHost: vh(p.VHost),
			Exchange: p.Exchange, Write: p.Write, Read: p.Read}); err != nil {
			return warnings, fmt.Errorf("topic permission %s@%s: %w", p.User, vh(p.VHost), err)
		}
	}
	for _, p := range d.Policies {
		v, err := ensureVHost(vh(p.VHost))
		if err != nil {
			return warnings, err
		}
		if err := v.SetPolicy(broker.Policy{Name: p.Name, Pattern: p.Pattern, ApplyTo: p.ApplyTo,
			Priority: p.Priority, Definition: normalizeTable(p.Definition)}); err != nil {
			return warnings, fmt.Errorf("policy %q: %s", p.Name, err.Text)
		}
	}
	for _, e := range d.Exchanges {
		v, err := ensureVHost(vh(e.VHost))
		if err != nil {
			return warnings, err
		}
		if e.Name == "" || strings.HasPrefix(e.Name, "amq.") {
			continue
		}
		if _, derr := v.DeclareExchange(e.Name, e.Type, false, e.Durable, e.AutoDelete, e.Internal, normalizeTable(e.Arguments)); derr != nil {
			return warnings, fmt.Errorf("exchange %q: %s", e.Name, derr.Text)
		}
	}
	for _, q := range d.Queues {
		v, err := ensureVHost(vh(q.VHost))
		if err != nil {
			return warnings, err
		}
		if _, derr := v.DeclareQueue(q.Name, false, q.Durable, false, q.AutoDelete, normalizeTable(q.Arguments), ""); derr != nil {
			return warnings, fmt.Errorf("queue %q: %s", q.Name, derr.Text)
		}
	}
	for _, bd := range d.Bindings {
		v, err := ensureVHost(vh(bd.VHost))
		if err != nil {
			return warnings, err
		}
		if bd.Source == "" {
			continue // implicit default-exchange binding
		}
		var berr *broker.Error
		if bd.DestinationType == "exchange" {
			berr = v.BindExchange(bd.Destination, bd.Source, bd.RoutingKey, normalizeTable(bd.Arguments))
		} else {
			berr = v.BindQueue(bd.Destination, bd.Source, bd.RoutingKey, normalizeTable(bd.Arguments))
		}
		if berr != nil {
			return warnings, fmt.Errorf("binding %s -> %s: %s", bd.Source, bd.Destination, berr.Text)
		}
	}
	return warnings, nil
}

// legacySnapshot detects BunnyMQ v1.0's nested snapshot format, where each
// vhost entry carries its own exchanges and queues.
func legacySnapshot(raw map[string]json.RawMessage, data []byte) (broker.Snapshot, bool) {
	var probe struct {
		Version int `json:"version"`
		VHosts  []map[string]json.RawMessage
	}
	if _, ok := raw["version"]; !ok {
		return broker.Snapshot{}, false
	}
	_ = json.Unmarshal(raw["version"], &probe.Version)
	_ = json.Unmarshal(raw["vhosts"], &probe.VHosts)
	nested := false
	for _, v := range probe.VHosts {
		if _, ok := v["exchanges"]; ok {
			nested = true
		}
		if _, ok := v["queues"]; ok {
			nested = true
		}
	}
	if probe.Version <= 0 || !nested {
		return broker.Snapshot{}, false
	}
	var snap broker.Snapshot
	if err := json.Unmarshal(data, &snap); err != nil {
		return broker.Snapshot{}, false
	}
	return snap, true
}

// normalizeTable converts json.Number values from definitions into int64 or
// float64, the types AMQP field tables use.
func normalizeTable(t model.Table) model.Table {
	if t == nil {
		return model.Table{}
	}
	out := make(model.Table, len(t))
	for k, v := range t {
		out[k] = normalizeValue(v)
	}
	return out
}

func normalizeValue(v any) any {
	switch x := v.(type) {
	case json.Number:
		if i, err := x.Int64(); err == nil {
			return i
		}
		f, _ := x.Float64()
		return f
	case map[string]any:
		return normalizeTable(model.Table(x))
	case model.Table:
		return normalizeTable(x)
	case []any:
		out := make([]any, len(x))
		for i := range x {
			out[i] = normalizeValue(x[i])
		}
		return out
	}
	return v
}

// LoadDefinitionsPath imports a definitions file, or every *.json file in a
// directory in name order, as RabbitMQ's load_definitions setting does.
func LoadDefinitionsPath(b *broker.Broker, path string) ([]string, error) {
	files, err := definitionFiles(path)
	if err != nil {
		return nil, err
	}
	var warnings []string
	for _, f := range files {
		data, err := os.ReadFile(f)
		if err != nil {
			return warnings, err
		}
		w, err := ImportDefinitions(b, data, "")
		warnings = append(warnings, w...)
		if err != nil {
			return warnings, fmt.Errorf("%s: %w", f, err)
		}
	}
	return warnings, nil
}

func definitionFiles(path string) ([]string, error) {
	st, err := os.Stat(path)
	if err != nil {
		return nil, err
	}
	if !st.IsDir() {
		return []string{path}, nil
	}
	files, err := filepath.Glob(filepath.Join(path, "*.json"))
	sort.Strings(files)
	return files, err
}

// DefinitionsHaveUsers reports whether the definitions at path declare users.
// RabbitMQ skips seeding the default user when boot definitions do.
func DefinitionsHaveUsers(path string) bool {
	files, err := definitionFiles(path)
	if err != nil {
		return false
	}
	for _, f := range files {
		data, err := os.ReadFile(f)
		if err != nil {
			continue
		}
		var d struct {
			Users []json.RawMessage `json:"users"`
		}
		if json.Unmarshal(data, &d) == nil && len(d.Users) > 0 {
			return true
		}
	}
	return false
}

// decodeLimits reads vhost limits given as an object or a list of objects.
func decodeLimits(raw json.RawMessage) (map[string]int64, bool) {
	if len(raw) == 0 {
		return nil, false
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	var v any
	if dec.Decode(&v) != nil {
		return nil, false
	}
	switch x := v.(type) {
	case map[string]any:
		return numberMap(x)
	case []any:
		out := map[string]int64{}
		for _, item := range x {
			m, ok := item.(map[string]any)
			if !ok {
				continue
			}
			l, _ := numberMap(m)
			for k, n := range l {
				out[k] = n
			}
		}
		return out, len(out) > 0
	}
	return nil, false
}

// numberMap keeps the integer values of a JSON object.
func numberMap(m map[string]any) (map[string]int64, bool) {
	if m == nil {
		return nil, false
	}
	out := make(map[string]int64, len(m))
	for k, v := range m {
		switch n := v.(type) {
		case json.Number:
			if i, err := n.Int64(); err == nil {
				out[k] = i
			} else if f, err := n.Float64(); err == nil {
				out[k] = int64(f)
			}
		case float64:
			out[k] = int64(n)
		}
	}
	if len(out) == 0 {
		return nil, true
	}
	return out, true
}
