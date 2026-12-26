package infrahub

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/netip"
	"strconv"
	"strings"

	"github.com/infrahub-operator/vidra/internal/domain"
)

// errRequestRefused means that Infrahub executed nothing of a request, because one part of it is not valid.
var errRequestRefused = errors.New("infrahub refused the request")

// maxErrorLength limits an error text of Infrahub, or of a proxy in front of it, in the status of a resource.
const maxErrorLength = 500

type graphqlError struct {
	Message string `json:"message"`
	Path    []any  `json:"path"`
}

// graphqlResult contains the answer and the errors for each top-level field of a request.
type graphqlResult struct {
	data   map[string]json.RawMessage
	errors map[string][]string
}

// ReadNodes reads nodes of one kind by their human friendly IDs, with one request.
func (c *infrahubClient) ReadNodes(ctx context.Context, session domain.Session, kind string, attributes []string, humanFriendlyIDs [][]string) ([]domain.Node, error) {
	selection := "id"
	for _, attribute := range attributes {
		selection += fmt.Sprintf(" %s { __typename value }", attribute)
	}
	parameters, fields, variables := "", "", map[string]any{}
	for i, id := range humanFriendlyIDs {
		name := fmt.Sprintf("n%d", i)
		parameters += fmt.Sprintf("$%s: [String] ", name)
		fields += fmt.Sprintf("%s: %s(hfid: $%s) { edges { node { %s } } } ", name, kind, name, selection)
		variables[name] = id
	}

	result, err := c.graphql(ctx, session, fmt.Sprintf("query (%s) { %s }", parameters, fields), variables)
	if err != nil {
		return nil, err
	}
	nodes := make([]domain.Node, len(humanFriendlyIDs))
	for i := range nodes {
		name := fmt.Sprintf("n%d", i)
		if texts := result.errors[name]; len(texts) > 0 {
			nodes[i].Err = errors.New(shorten(strings.Join(texts, "; ")))
			continue
		}
		nodes[i] = decodeNode(result.data[name], attributes)
	}
	return nodes, nil
}

func decodeNode(data json.RawMessage, attributes []string) domain.Node {
	var found struct {
		Edges []struct {
			Node map[string]json.RawMessage `json:"node"`
		} `json:"edges"`
	}
	if err := json.Unmarshal(data, &found); err != nil {
		return domain.Node{Err: fmt.Errorf("failed to decode the answer of Infrahub: %w", err)}
	}
	node := domain.Node{Attributes: map[string]domain.Attribute{}}
	if len(found.Edges) == 0 {
		return node
	}
	fields := found.Edges[0].Node
	if err := json.Unmarshal(fields["id"], &node.ID); err != nil {
		return domain.Node{Err: fmt.Errorf("failed to decode the ID of the node: %w", err)}
	}
	for _, name := range attributes {
		var attribute struct {
			Type  string          `json:"__typename"`
			Value json.RawMessage `json:"value"`
		}
		if err := json.Unmarshal(fields[name], &attribute); err != nil {
			return domain.Node{Err: fmt.Errorf("failed to decode the attribute %s: %w", name, err)}
		}
		// A number and a boolean have the same text in JSON. Only a text has quotes
		text := string(attribute.Value)
		if text == "null" {
			text = ""
		}
		_ = json.Unmarshal(attribute.Value, &text)
		node.Attributes[name] = domain.Attribute{Type: attribute.Type, Value: text}
	}
	return node
}

// UpdateNodes updates nodes of one kind, with one request. Infrahub applies the updates that it does not refuse.
// When it refuses the request as a whole, each update is sent alone, so that only the invalid ones fail.
func (c *infrahubClient) UpdateNodes(ctx context.Context, session domain.Session, kind string, updates []domain.NodeUpdate) ([]error, error) {
	parameters, fields, variables := "", "", map[string]any{}
	for i, update := range updates {
		name := fmt.Sprintf("n%d", i)
		data := map[string]any{"id": update.ID}
		for attribute, value := range update.Values {
			data[attribute] = map[string]any{"value": value}
		}
		parameters += fmt.Sprintf("$%s: %sUpdateInput! ", name, kind)
		fields += fmt.Sprintf("%s: %sUpdate(data: $%s) { ok } ", name, kind, name)
		variables[name] = data
	}

	result, err := c.graphql(ctx, session, fmt.Sprintf("mutation (%s) { %s }", parameters, fields), variables)
	refused := make([]error, len(updates))
	if errors.Is(err, errRequestRefused) && len(updates) > 1 {
		for i := range updates {
			single, err := c.UpdateNodes(ctx, session, kind, updates[i:i+1])
			if errors.Is(err, errRequestRefused) {
				refused[i] = err
			} else if err != nil {
				return nil, err
			} else {
				refused[i] = single[0]
			}
		}
		return refused, nil
	}
	if err != nil {
		return nil, err
	}
	for i := range updates {
		name := fmt.Sprintf("n%d", i)
		var answer struct {
			OK bool `json:"ok"`
		}
		if texts := result.errors[name]; len(texts) > 0 {
			refused[i] = errors.New(shorten(strings.Join(texts, "; ")))
		} else if err := json.Unmarshal(result.data[name], &answer); err != nil || !answer.OK {
			refused[i] = errors.New("infrahub answered that the update is not ok, without an error")
		}
	}
	return refused, nil
}

// graphql sends one request, without a retry. It returns an error when Infrahub executed nothing of the request.
func (c *infrahubClient) graphql(ctx context.Context, session domain.Session, query string, variables map[string]any) (*graphqlResult, error) {
	payload, err := json.Marshal(map[string]any{"query": query, "variables": variables})
	if err != nil {
		return nil, fmt.Errorf("failed to marshal the request: %w", err)
	}
	url := fmt.Sprintf("%s/graphql/%s", strings.TrimSuffix(session.APIURL, "/"), session.Branch)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(payload))
	if err != nil {
		return nil, fmt.Errorf("failed to create the request: %w", err)
	}
	req.Header.Set("Authorization", "Bearer "+session.Token)
	req.Header.Set("Content-Type", "application/json")

	resp, err := c.http.Do(req)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", domain.ErrUnreachable, err)
	}
	defer func() { _ = resp.Body.Close() }()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", domain.ErrUnreachable, err)
	}
	if resp.StatusCode == http.StatusUnauthorized {
		return nil, fmt.Errorf("%w: %s", domain.ErrTokenRefused, errorText(body))
	}
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("infrahub answered %s: %s", resp.Status, errorText(body))
	}

	var answer struct {
		Data   map[string]json.RawMessage `json:"data"`
		Errors []graphqlError             `json:"errors"`
	}
	if err := json.Unmarshal(body, &answer); err != nil {
		return nil, fmt.Errorf("failed to decode the answer of Infrahub: %w", err)
	}
	result := &graphqlResult{data: answer.Data, errors: map[string][]string{}}
	for _, e := range answer.Errors {
		if len(e.Path) == 0 {
			return nil, fmt.Errorf("%w: %s", errRequestRefused, errorText(body))
		}
		field := fmt.Sprint(e.Path[0])
		result.errors[field] = append(result.errors[field], e.Message)
	}
	return result, nil
}

// errorText extracts the messages of an error answer. Infrahub sends each error as a text or as an object with a message.
func errorText(body []byte) string {
	var answer struct {
		Errors []json.RawMessage `json:"errors"`
	}
	var messages []string
	if json.Unmarshal(body, &answer) == nil {
		for _, raw := range answer.Errors {
			var e graphqlError
			if json.Unmarshal(raw, &e.Message) != nil {
				_ = json.Unmarshal(raw, &e)
			}
			messages = append(messages, e.Message)
		}
	}
	if len(messages) == 0 {
		return shorten(string(body))
	}
	return shorten(strings.Join(messages, "; "))
}

func shorten(text string) string {
	text = strings.ToValidUTF8(strings.TrimSpace(text), "")
	if runes := []rune(text); len(runes) > maxErrorLength {
		return string(runes[:maxErrorLength]) + "…"
	}
	return text
}

// Difference converts a text to the type of an attribute, and tells whether the attribute contains another value.
// Infrahub would turn every text into true for a boolean, and cut a number at its decimal point, without an error.
func Difference(current domain.Attribute, text string) (value any, different bool, err error) {
	switch current.Type {
	case "NumberAttribute":
		if value, err = strconv.ParseInt(text, 10, 64); err != nil {
			return nil, false, errors.New("the attribute is a number, and the value is not an integer")
		}
	case "CheckboxAttribute":
		if value, err = strconv.ParseBool(text); err != nil {
			return nil, false, errors.New("the attribute is a boolean, and the value is not true or false")
		}
	default:
		value = text
	}
	return value, canonical(current.Type, fmt.Sprint(value)) != canonical(current.Type, current.Value), nil
}

// canonical returns one form for the addresses that Infrahub stores in another form than it receives them,
// for example 192.0.2.1 as 192.0.2.1/32. Without it, they would be written again in each pass.
func canonical(attributeType, text string) string {
	switch attributeType {
	case "IPHost", "IPNetwork", "IPAddress":
		if address, err := netip.ParseAddr(text); err == nil {
			return netip.PrefixFrom(address, address.BitLen()).String()
		}
		if prefix, err := netip.ParsePrefix(text); err == nil {
			return prefix.String()
		}
	case "MacAddress":
		if address, err := net.ParseMAC(text); err == nil {
			return address.String()
		}
	}
	return text
}
