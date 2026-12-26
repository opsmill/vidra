package infrahub

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/infrahub-operator/vidra/internal/domain"
)

var _ = Describe("ReadNodes and UpdateNodes", func() {
	var (
		ctx      = context.Background()
		client   = NewClient()
		requests []map[string]any
		answers  []string
		status   int
		session  domain.Session
	)

	BeforeEach(func() {
		requests, answers, status = nil, nil, http.StatusOK
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			defer GinkgoRecover()
			Expect(r.URL.Path).To(Equal("/graphql/main"))
			Expect(r.Header.Get("Authorization")).To(Equal("Bearer token"))
			var request map[string]any
			Expect(json.NewDecoder(r.Body).Decode(&request)).To(Succeed())
			requests = append(requests, request)
			w.WriteHeader(status)
			_, _ = fmt.Fprint(w, answers[min(len(requests), len(answers))-1])
		}))
		DeferCleanup(server.Close)
		session = domain.Session{APIURL: server.URL, Branch: "main", Token: "token"}
	})

	It("reads several nodes with one request", func() {
		answers = []string{`{"data": {
			"n0": {"edges": [{"node": {"id": "id-a", "name": {"__typename": "TextAttribute", "value": "true"}, "size": {"__typename": "NumberAttribute", "value": 12}}}]},
			"n1": {"edges": []},
			"n2": null,
			"n3": {"edges": [{"node": {"id": "id-d", "name": {"__typename": "TextAttribute", "value": null}, "size": null}}]}},
			"errors": [{"message": "HFID does not contain the same number of elements", "path": ["n2"]}]}`}

		nodes, err := client.ReadNodes(ctx, session, "InfraNetwork", []string{"name", "size"}, [][]string{{"a"}, {"b"}, {"c", "c"}, {"d"}})
		Expect(err).NotTo(HaveOccurred())

		Expect(requests).To(HaveLen(1))
		Expect(requests[0]["query"]).To(HavePrefix(
			"query ($n0: [String] $n1: [String] $n2: [String] $n3: [String] ) { " +
				"n0: InfraNetwork(hfid: $n0) { edges { node { id name { __typename value } size { __typename value } } } } n1:"))
		Expect(requests[0]["variables"]).To(HaveKeyWithValue("n2", []any{"c", "c"}))
		Expect(nodes[0]).To(Equal(domain.Node{ID: "id-a", Attributes: map[string]domain.Attribute{
			"name": {Type: "TextAttribute", Value: "true"}, "size": {Type: "NumberAttribute", Value: "12"}}}))
		Expect(nodes[1].ID).To(BeEmpty())
		Expect(nodes[1].Err).NotTo(HaveOccurred())
		Expect(nodes[2].Err).To(MatchError(ContainSubstring("same number of elements")))
		Expect(nodes[3].Attributes["name"].Value).To(BeEmpty())
	})

	It("sends values as variables, so that no character can change the request", func() {
		answers = []string{`{"data": {"n0": {"ok": true}}}`}
		value := "line\n\"quoted\" \\ é \x07 \x7f \U0001F600 }) { ok } }"

		refused, err := client.UpdateNodes(ctx, session, "InfraNetwork", []domain.NodeUpdate{{ID: "id-a", Values: map[string]any{"name": value}}})
		Expect(err).NotTo(HaveOccurred())
		Expect(refused).To(Equal([]error{nil}))
		Expect(requests[0]["query"]).To(Equal("mutation ($n0: InfraNetworkUpdateInput! ) { n0: InfraNetworkUpdate(data: $n0) { ok }  }"))
		Expect(requests[0]["variables"]).To(Equal(map[string]any{"n0": map[string]any{"id": "id-a", "name": map[string]any{"value": value}}}))
	})

	It("reports a refused update and an update that is not ok, and keeps the others", func() {
		answers = []string{`{"data": {"n0": null, "n1": {"ok": true}, "n2": {"ok": false}},
			"errors": [{"message": "first reason", "path": ["n0"]}, {"message": "second reason", "path": ["n0", "size"]}]}`}

		refused, err := client.UpdateNodes(ctx, session, "InfraNetwork", make([]domain.NodeUpdate, 3))
		Expect(err).NotTo(HaveOccurred())
		Expect(requests).To(HaveLen(1))
		Expect(refused[0]).To(MatchError("first reason; second reason"))
		Expect(refused[1]).NotTo(HaveOccurred())
		Expect(refused[2]).To(MatchError(ContainSubstring("not ok")))
	})

	It("sends each update alone when Infrahub refuses the request as a whole", func() {
		whole := `{"data": null, "errors": [{"message": "Variable '$n1' got invalid value", "locations": []}]}`
		answers = []string{whole, `{"data": {"n0": {"ok": true}}}`, whole, `{"data": {"n0": {"ok": true}}}`}

		refused, err := client.UpdateNodes(ctx, session, "InfraNetwork", make([]domain.NodeUpdate, 3))
		Expect(err).NotTo(HaveOccurred())
		Expect(requests).To(HaveLen(4))
		Expect(refused[0]).NotTo(HaveOccurred())
		Expect(refused[1]).To(MatchError(ContainSubstring("got invalid value")))
		Expect(refused[2]).NotTo(HaveOccurred())
	})

	DescribeTable("returns the text of an error answer, without a retry",
		func(code int, body, expected string) {
			status, answers = code, []string{body}
			_, err := client.ReadNodes(ctx, session, "InfraNetwork", []string{"name"}, [][]string{{"a"}})
			Expect(err).To(MatchError(ContainSubstring(expected)))
			Expect(errorsIsTokenRefused(err)).To(Equal(code == http.StatusUnauthorized))
			Expect(requests).To(HaveLen(1))
		},
		Entry("a branch that does not exist", 404, `{"errors":["Branch: next not found."]}`, "infrahub answered 404 Not Found: Branch: next not found."),
		Entry("a missing permission", 403, `{"data":null,"errors":[{"message":"You do not have the permission"}]}`, "infrahub answered 403 Forbidden: You do not have the permission"),
		Entry("a proxy", 502, "<html>Bad gateway</html>\n", "infrahub answered 502 Bad Gateway: <html>Bad gateway</html>"),
		Entry("a long text", 500, strings.Repeat("é", 2000), strings.Repeat("é", 500)+"…"),
		Entry("an expired token", 401, `{"data":null,"errors":[{"message":"Expired Signature"}]}`, "Expired Signature"),
		Entry("an unknown attribute", 200, `{"data":null,"errors":[{"message":"Cannot query field 'name'","locations":[]}]}`, "Cannot query field 'name'"),
		Entry("something else than JSON", 200, "hello", "failed to decode the answer of Infrahub"),
	)
})

func errorsIsTokenRefused(err error) bool {
	return strings.HasPrefix(err.Error(), domain.ErrTokenRefused.Error())
}

var _ = Describe("Difference", func() {
	DescribeTable("compares a text with an attribute",
		func(attributeType, current, text string, value any, different bool) {
			got, isDifferent, err := Difference(domain.Attribute{Type: attributeType, Value: current}, text)
			Expect(err).NotTo(HaveOccurred())
			Expect(got).To(Equal(value))
			Expect(isDifferent).To(Equal(different))
		},
		Entry("the same text", "TextAttribute", "a", "a", "a", false),
		Entry("another text", "TextAttribute", "a", "b", "b", true),
		Entry("an empty attribute", "TextAttribute", "", "b", "b", true),
		Entry("a number in a text attribute", "TextAttribute", "3", "3", "3", false),
		Entry("a number", "NumberAttribute", "3", "4", int64(4), true),
		Entry("the same number in another form", "NumberAttribute", "7", "007", int64(7), false),
		Entry("false is not true", "CheckboxAttribute", "true", "false", false, true),
		Entry("the same boolean", "CheckboxAttribute", "false", "false", false, false),
		Entry("an address that Infrahub stores with a prefix length", "IPHost", "192.0.2.1/32", "192.0.2.1", "192.0.2.1", false),
		Entry("another address", "IPHost", "192.0.2.1/32", "192.0.2.2", "192.0.2.2", true),
		Entry("an IPv6 network in upper case", "IPNetwork", "2001:db8::/56", "2001:DB8::/56", "2001:DB8::/56", false),
		Entry("a plain address", "IPAddress", "2001:db8::1", "2001:DB8:0::1", "2001:DB8:0::1", false),
		Entry("a MAC address in another form", "MacAddress", "00:1A:2B:3C:4D:5E", "001a.2b3c.4d5e", "001a.2b3c.4d5e", false),
		Entry("an address in a text attribute is a text", "TextAttribute", "192.0.2.1/32", "192.0.2.1", "192.0.2.1", true),
	)

	DescribeTable("refuses a text that Infrahub would change without an error",
		func(attributeType, text string) {
			_, _, err := Difference(domain.Attribute{Type: attributeType}, text)
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).NotTo(ContainSubstring(text))
		},
		Entry("a decimal number", "NumberAttribute", "1.5"),
		Entry("a word for a number", "NumberAttribute", "many"),
		Entry("a word for a boolean", "CheckboxAttribute", "Enabled"),
	)
})

var _ = Describe("Time limit and error text of every request", func() {
	calls := map[string]func(domain.InfrahubClient, domain.Session) error{
		"Login": func(c domain.InfrahubClient, s domain.Session) error {
			_, err := c.Login(s.APIURL, "user", "pass")
			return err
		},
		"ReadNodes": func(c domain.InfrahubClient, s domain.Session) error {
			_, err := c.ReadNodes(context.Background(), s, "InfraNetwork", nil, [][]string{{"a"}})
			return err
		},
		"UpdateNodes": func(c domain.InfrahubClient, s domain.Session) error {
			_, err := c.UpdateNodes(context.Background(), s, "InfraNetwork", make([]domain.NodeUpdate, 2))
			return err
		},
		"RunQuery": func(c domain.InfrahubClient, s domain.Session) error {
			_, err := c.RunQuery("query", s.APIURL, "artifact", s.Branch, "", s.Token)
			return err
		},
		"DownloadArtifact": func(c domain.InfrahubClient, s domain.Session) error {
			_, err := c.DownloadArtifact(s.APIURL, "id", s.Branch, "", s.Token)
			return err
		},
	}
	// The older requests retry for six seconds, so all calls run at the same time
	callAll := func(c domain.InfrahubClient, url string) map[string]chan error {
		results := map[string]chan error{}
		for name, call := range calls {
			results[name] = make(chan error, 1)
			go func() { results[name] <- call(c, domain.Session{APIURL: url, Branch: "main", Token: "token"}) }()
		}
		return results
	}

	It("limits the time", func() {
		release := make(chan struct{})
		server := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { <-release }))
		defer server.Close()
		defer close(release)
		for name, result := range callAll(NewClientWithTimeout(50*time.Millisecond), server.URL) {
			Eventually(result, "15s").Should(Receive(MatchError(ContainSubstring("Client.Timeout"))), name)
		}
	})

	It("keeps the error text", func() {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusBadRequest)
			_, _ = fmt.Fprint(w, `{"errors": [{"message": "the reason"}]}`)
		}))
		defer server.Close()
		for name, result := range callAll(NewClient(), server.URL) {
			Eventually(result, "15s").Should(Receive(MatchError(ContainSubstring("the reason"))), name)
		}
	})

	It("has a limit by default", func() {
		Expect(NewClient().(*infrahubClient).http.Timeout).To(Equal(30 * time.Second))
	})

	It("does not repeat a login that got no answer", func() {
		release, logins := make(chan struct{}), make(chan struct{}, 10)
		server := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
			logins <- struct{}{}
			<-release
		}))
		defer server.Close()
		defer close(release)
		_, err := NewClientWithTimeout(50*time.Millisecond).Login(server.URL, "user", "pass")
		Expect(err).To(HaveOccurred())
		Expect(logins).To(HaveLen(1))
	})
})
