package controller

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"maps"
	"net/http"
	"net/http/httptest"
	"os"
	"regexp"
	"slices"
	"strings"
	"sync"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/util/yaml"
	"k8s.io/client-go/kubernetes/scheme"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/config"
	"sigs.k8s.io/controller-runtime/pkg/envtest"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"

	infrahubv1alpha1 "github.com/infrahub-operator/vidra/api/v1alpha1"
	"github.com/infrahub-operator/vidra/internal/adapter/infrahub"
)

// fakeInfrahub answers logins, reads by human friendly ID and updates in the way of Infrahub 1.12.7. It refuses every
// other request, so a test fails when Vidra tries to create a node.
type fakeInfrahub struct {
	sync.Mutex
	server *httptest.Server
	types  map[string]string         // the GraphQL type of each attribute that the schema contains
	nodes  map[string]map[string]any // the attributes of each node, by its kind and human friendly ID

	refuseUpdate func(node, attribute string, value any) string // returns the reason to refuse an update
	answer       func(w http.ResponseWriter, query string) bool // answers a GraphQL request in another way

	token                 string
	logins, reads, writes int
	unexpected            []string
}

var (
	readField     = regexp.MustCompile(`(n\d+): (\w+)\(hfid: \$n\d+\) \{ edges \{ node \{ id`)
	readAttribute = regexp.MustCompile(`(\w+) \{ __typename value \}`)
	updateField   = regexp.MustCompile(`(n\d+): (\w+)Update\(data: \$n\d+\) \{ ok \}`)
)

func newFakeInfrahub() *fakeInfrahub {
	f := &fakeInfrahub{
		types: map[string]string{"identifier": "TextAttribute", "status": "TextAttribute", "size": "NumberAttribute", "enabled": "CheckboxAttribute", "address": "IPHost"},
		nodes: map[string]map[string]any{},
	}
	f.server = httptest.NewServer(http.HandlerFunc(f.serve))
	DeferCleanup(func() {
		f.server.Close()
		Expect(f.unexpected).To(BeEmpty())
	})
	return f
}

func (f *fakeInfrahub) serve(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}
	f.Lock()
	defer f.Unlock()
	body, _ := io.ReadAll(r.Body)
	if r.URL.Path == "/api/auth/login" {
		f.logins++
		f.token = fmt.Sprintf("token-%d", f.logins)
		_ = json.NewEncoder(w).Encode(map[string]string{"access_token": f.token})
		return
	}
	var request struct {
		Query     string         `json:"query"`
		Variables map[string]any `json:"variables"`
	}
	_ = json.Unmarshal(body, &request)
	if f.answer != nil && f.answer(w, request.Query) {
		return
	}
	if r.Header.Get("Authorization") != "Bearer "+f.token {
		w.WriteHeader(http.StatusUnauthorized)
		_, _ = fmt.Fprint(w, `{"data": null, "errors": [{"message": "Expired Signature"}]}`)
		return
	}

	data, errs := map[string]any{}, []map[string]any{}
	switch {
	case r.URL.Path == "/graphql/main" && strings.HasPrefix(request.Query, "query") && readField.MatchString(request.Query):
		f.reads++
		attributes := readAttribute.FindAllStringSubmatch(request.Query, -1)
		for _, a := range attributes {
			if f.types[a[1]] == "" {
				refuseAll(w, fmt.Sprintf("Cannot query field '%s'", a[1]))
				return
			}
		}
		for _, field := range readField.FindAllStringSubmatch(request.Query, -1) {
			edges := []any{}
			if node := nodeKey(field[2], request.Variables[field[1]].([]any)); f.nodes[node] != nil {
				values := map[string]any{"id": node}
				for _, a := range attributes {
					values[a[1]] = map[string]any{"__typename": f.types[a[1]], "value": f.nodes[node][a[1]]}
				}
				edges = append(edges, map[string]any{"node": values})
			}
			data[field[1]] = map[string]any{"edges": edges}
		}
	case r.URL.Path == "/graphql/main" && strings.HasPrefix(request.Query, "mutation") && updateField.MatchString(request.Query):
		f.writes++
		for _, field := range updateField.FindAllStringSubmatch(request.Query, -1) {
			update := request.Variables[field[1]].(map[string]any)
			node := update["id"].(string)
			delete(update, "id")
			reason := ""
			for attribute, input := range update {
				if f.refuseUpdate != nil && reason == "" {
					reason = f.refuseUpdate(node, attribute, input.(map[string]any)["value"])
				}
			}
			if reason != "" {
				data[field[1]] = nil
				errs = append(errs, map[string]any{"message": reason, "path": []string{field[1]}})
				continue
			}
			for attribute, input := range update {
				value := input.(map[string]any)["value"]
				if f.types[attribute] == "IPHost" {
					value = fmt.Sprint(value) + "/32"
				}
				f.nodes[node][attribute] = value
			}
			data[field[1]] = map[string]any{"ok": true}
		}
	default:
		f.unexpected = append(f.unexpected, r.URL.Path+" "+request.Query)
		refuseAll(w, "unexpected request")
		return
	}
	answer := map[string]any{"data": data}
	if len(errs) > 0 {
		answer["errors"] = errs
	}
	_ = json.NewEncoder(w).Encode(answer)
}

func refuseAll(w http.ResponseWriter, reason string) {
	_ = json.NewEncoder(w).Encode(map[string]any{"data": nil, "errors": []any{map[string]any{"message": reason}}})
}

func nodeKey(kind string, humanFriendlyID []any) string {
	return kind + fmt.Sprint(humanFriendlyID)
}

// count returns the logins, the reads and the writes since the last call
func (f *fakeInfrahub) count() [3]int {
	f.Lock()
	defer f.Unlock()
	counts := [3]int{f.logins, f.reads, f.writes}
	f.logins, f.reads, f.writes = 0, 0, 0
	return counts
}

// statusCounter counts the updates of a status
type statusCounter struct {
	client.Client
	updates int
}

func (c *statusCounter) Status() client.SubResourceWriter {
	c.updates++
	return c.Client.Status()
}

var _ = Describe("InfrahubWriteBack controller", func() {
	type source = infrahubv1alpha1.ValueSource
	type idElement = infrahubv1alpha1.IdentifierSource
	type sources = map[string]infrahubv1alpha1.AttributeSource
	field := func(path string) infrahubv1alpha1.AttributeSource {
		return infrahubv1alpha1.AttributeSource{ValueSource: source{Field: path}}
	}
	label := func(key string) infrahubv1alpha1.AttributeSource {
		return infrahubv1alpha1.AttributeSource{ValueSource: source{Label: key}}
	}
	annotation := func(key string) infrahubv1alpha1.AttributeSource {
		return infrahubv1alpha1.AttributeSource{ValueSource: source{Annotation: key}}
	}
	const (
		recorded = infrahubv1alpha1.ResourceRecorded
		waiting  = infrahubv1alpha1.ResourceWaiting
		failed   = infrahubv1alpha1.ResourceFailed
	)

	var (
		fake       *fakeInfrahub
		reconciler *InfrahubWriteBackReconciler
		writeBack  *infrahubv1alpha1.InfrahubWriteBack
	)

	// rule selects the ConfigMaps of the test. Their label example.com/network is the human friendly ID of an InfraNetwork
	rule := func(attributes sources) infrahubv1alpha1.WriteBackRule {
		return infrahubv1alpha1.WriteBackRule{
			Resources: []infrahubv1alpha1.WriteBackResourceKinds{{APIVersion: "v1", Kinds: []string{"ConfigMap"}}},
			LabelSelector: &metav1.LabelSelector{MatchExpressions: []metav1.LabelSelectorRequirement{
				{Key: "example.com/network", Operator: metav1.LabelSelectorOpExists}}},
			Node:       infrahubv1alpha1.WriteBackNode{Kind: "InfraNetwork", HumanFriendlyID: []idElement{{ValueSource: source{Label: "example.com/network"}}}},
			Attributes: attributes,
		}
	}
	create := func(obj client.Object) {
		GinkgoHelper()
		Expect(k8sClient.Create(ctx, obj)).To(Succeed())
		DeferCleanup(func() { _ = k8sClient.Delete(ctx, obj) })
	}
	// network creates a ConfigMap with a value for each attribute, and its node in Infrahub
	network := func(name string, data map[string]string) *corev1.ConfigMap {
		GinkgoHelper()
		cm := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "default", Labels: map[string]string{"example.com/network": name}}, Data: data}
		create(cm)
		fake.nodes["InfraNetwork["+name+"]"] = map[string]any{}
		return cm
	}
	start := func(rules ...infrahubv1alpha1.WriteBackRule) {
		GinkgoHelper()
		writeBack = &infrahubv1alpha1.InfrahubWriteBack{
			ObjectMeta: metav1.ObjectMeta{Name: "example"},
			Spec: infrahubv1alpha1.InfrahubWriteBackSpec{
				Source: infrahubv1alpha1.InfrahubWriteBackSource{InfrahubAPIURL: fake.server.URL}, Rules: rules},
		}
		create(writeBack)
	}
	pass := func() infrahubv1alpha1.InfrahubWriteBackStatus {
		GinkgoHelper()
		result, err := reconciler.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(writeBack)})
		Expect(err).NotTo(HaveOccurred())
		Expect(result).To(Equal(ctrl.Result{RequeueAfter: 30 * time.Second}))
		Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(writeBack), writeBack)).To(Succeed())
		return writeBack.Status
	}
	// states returns "state: message" for each resource
	states := func(status infrahubv1alpha1.InfrahubWriteBackStatus) map[string]string {
		result := map[string]string{}
		for _, s := range status.Resources {
			result[s.Name] = strings.TrimSuffix(string(s.State)+": "+s.Message, ": ")
		}
		return result
	}
	identifier := sources{"identifier": field("data.id")}

	BeforeEach(func() {
		fake = newFakeInfrahub()
		reconciler = &InfrahubWriteBackReconciler{Client: k8sClient, Scheme: scheme.Scheme, RequeueAfter: 30 * time.Second, InfrahubClient: infrahub.NewClient()}
		create(&corev1.Secret{
			ObjectMeta: metav1.ObjectMeta{Name: "infrahub-login", Namespace: "default", Labels: map[string]string{"infrahub-api-url": "127.0.0.1"}},
			StringData: map[string]string{"username": "user", "password": "pass"}})
	})

	Describe("the CRD", func() {
		apply := func(change func(spec map[string]any)) error {
			spec := map[string]any{
				"source": map[string]any{"infrahubAPIURL": "http://infrahub.example:8000"},
				"rules": []any{map[string]any{
					"resources": []any{map[string]any{"apiVersion": "ec2.aws.upbound.io/v1beta1", "kinds": []any{"VPC", "Subnet"}}},
					"namespace": "",
					"labelSelector": map[string]any{"matchExpressions": []any{
						map[string]any{"key": "example.com/network", "operator": "Exists"}}},
					"node": map[string]any{"kind": "InfraCloudResource", "humanFriendlyID": []any{
						map[string]any{"label": "example.com/network"}, map[string]any{"annotation": "example.com/resource"}}},
					"attributes": map[string]any{
						"identifier": map[string]any{"annotation": "crossplane.io/external-name"},
						"vpc_id":     map[string]any{"field": "status.atProvider.id"},
						"subnets":    map[string]any{"field": "status.atProvider.subnets", "default": "0"}},
				}},
			}
			if change != nil {
				change(spec)
			}
			obj := &unstructured.Unstructured{Object: map[string]any{
				"apiVersion": "infrahub.operators.com/v1alpha1", "kind": "InfrahubWriteBack", "metadata": map[string]any{"name": "admission"}, "spec": spec}}
			err := k8sClient.Create(ctx, obj)
			if err == nil {
				branch, _, _ := unstructured.NestedString(obj.Object, "spec", "source", "targetBranch")
				Expect(branch).To(Equal("main"))
				Expect(k8sClient.Delete(ctx, obj)).To(Succeed())
			}
			return err
		}
		firstRule := func(spec map[string]any) map[string]any { return spec["rules"].([]any)[0].(map[string]any) }
		valueSource := func(source map[string]any) func(map[string]any) {
			return func(spec map[string]any) { firstRule(spec)["attributes"].(map[string]any)["vpc_id"] = source }
		}
		identifierSource := func(source map[string]any) func(map[string]any) {
			return func(spec map[string]any) { firstRule(spec)["node"].(map[string]any)["humanFriendlyID"] = []any{source} }
		}

		It("accepts several kinds, a label selector and each source, and sets the branch", func() {
			Expect(apply(nil)).To(Succeed())
		})
		It("accepts the sample, which the documentation page also shows", func() {
			sample, err := os.ReadFile("../../config/samples/infrahub_v1alpha1_infrahubwriteback.yaml")
			Expect(err).NotTo(HaveOccurred())
			page, err := os.ReadFile("../../docs/docs/guides/write-back.md")
			Expect(err).NotTo(HaveOccurred())
			spec := func(text []byte) map[string]any {
				obj := &unstructured.Unstructured{}
				Expect(yaml.Unmarshal(text, obj)).To(Succeed())
				return obj.Object["spec"].(map[string]any)
			}
			_, example, _ := bytes.Cut(page, []byte("```yaml\n"))
			example, _, _ = bytes.Cut(example, []byte("```\n"))
			Expect(spec(example)).To(Equal(spec(sample)))
			Expect(apply(func(s map[string]any) { maps.Copy(s, spec(sample)) })).To(Succeed())
		})
		DescribeTable("refuses",
			func(change func(map[string]any), message string) {
				Expect(apply(change)).To(MatchError(ContainSubstring(message)))
			},
			Entry("a value without a source", valueSource(map[string]any{}), "exactly one of field, annotation and label must be set"),
			Entry("a value with two sources", valueSource(map[string]any{"field": "a", "label": "b"}), "exactly one of field, annotation and label must be set"),
			Entry("an unknown source", valueSource(map[string]any{"secret": "a"}), "exactly one of field, annotation and label must be set"),
			Entry("a default without a source", valueSource(map[string]any{"default": "0"}), "exactly one of field, annotation and label must be set"),
			Entry("an element of the human friendly ID without a source", identifierSource(map[string]any{}), "should have at least 1 properties"),
			Entry("an element of the human friendly ID with two sources", identifierSource(map[string]any{"annotation": "a", "label": "b"}), "must have at most 1 items"),
			Entry("an empty source", valueSource(map[string]any{"annotation": ""}), "should be at least 1 chars long"),
			Entry("an empty part of a path", valueSource(map[string]any{"field": "status..id"}), "should match"),
			Entry("no rule", func(s map[string]any) { s["rules"] = []any{} }, "should have at least 1 items"),
			Entry("no resource", func(s map[string]any) { firstRule(s)["resources"] = []any{} }, "should have at least 1 items"),
			Entry("no attribute", func(s map[string]any) { firstRule(s)["attributes"] = map[string]any{} }, "should have at least 1 properties"),
			Entry("no human friendly ID", func(s map[string]any) { firstRule(s)["node"].(map[string]any)["humanFriendlyID"] = []any{} }, "should have at least 1 items"),
		)
	})

	Describe("values", func() {
		It("records fields, annotations and labels of several kinds, on nodes with a human friendly ID of several elements", func() {
			meta := metav1.ObjectMeta{Name: "a", Namespace: "default", Labels: map[string]string{"example.com/network": "a", "zone": "north"},
				Annotations: map[string]string{"example.com/resource": "uplink", "example.com/external.name": "id-1"}}
			create(&corev1.ConfigMap{ObjectMeta: meta})
			create(&corev1.ServiceAccount{ObjectMeta: *meta.DeepCopy()})
			fake.nodes["InfraNetwork[a uplink]"] = map[string]any{}
			r := rule(sources{"identifier": annotation("example.com/external.name"), "status": label("zone")})
			r.Resources[0].Kinds = []string{"ConfigMap", "ServiceAccount"}
			r.Node.HumanFriendlyID = append(r.Node.HumanFriendlyID, idElement{ValueSource: source{Annotation: "example.com/resource"}})
			start(r)

			status := pass()
			Expect(fake.nodes["InfraNetwork[a uplink]"]).To(Equal(map[string]any{"identifier": "id-1", "status": "north"}))
			Expect(status.Resources).To(HaveLen(2))
			Expect(status.Resources[1].Kind).To(Equal("ServiceAccount"))
			Expect(status.Resources[1].Node).To(Equal(infrahubv1alpha1.WriteBackNodeStatus{Kind: "InfraNetwork", HumanFriendlyID: []string{"a", "uplink"}}))
		})

		It("records numbers and booleans in the type of the attribute, and fails another type with the name of the attribute", func() {
			sa := &corev1.ServiceAccount{ObjectMeta: metav1.ObjectMeta{Name: "a", Namespace: "default", Labels: map[string]string{"example.com/network": "a", "count": "12"}},
				AutomountServiceAccountToken: ptr.To(false), ImagePullSecrets: []corev1.LocalObjectReference{{Name: "x"}}}
			create(sa)
			fake.nodes["InfraNetwork[a]"] = map[string]any{"enabled": true}
			r := rule(sources{"enabled": field("automountServiceAccountToken"), "size": label("count"), "status": field("automountServiceAccountToken"),
				"identifier": field("imagePullSecrets"), "address": field("imagePullSecrets.name")})
			r.Resources[0].Kinds = []string{"ServiceAccount"}
			start(r)

			Expect(states(pass())).To(Equal(map[string]string{"a": "Failed: " +
				"address: the field imagePullSecrets.name goes through a value that has no fields; " +
				"identifier: the field imagePullSecrets is not a text, a number or a boolean"}))
			Expect(fake.nodes["InfraNetwork[a]"]).To(Equal(map[string]any{"enabled": false, "status": "false", "size": 12.0}))
		})

		It("decodes the data of a Secret, and never shows a value in the status", func() {
			secret := &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: "a", Namespace: "default", Labels: map[string]string{"example.com/network": "a"}},
				Data: map[string][]byte{"text": []byte("private-text"), "binary": {0xff, 0xfe}, "number": []byte("private-number")}}
			create(secret)
			fake.nodes["InfraNetwork[a]"] = map[string]any{}
			r := rule(sources{"identifier": field("data.text"), "status": field("data.binary"), "size": field("data.number")})
			r.Resources[0].Kinds = []string{"Secret"}
			start(r)

			status := pass()
			Expect(fake.nodes["InfraNetwork[a]"]).To(Equal(map[string]any{"identifier": "private-text"}))
			Expect(states(status)["a"]).To(HavePrefix("Failed: size: the attribute is a number"))
			Expect(states(status)["a"]).To(HaveSuffix("status: the field data.binary is not a text, a number or a boolean"))
			text, _ := json.Marshal(status)
			for _, value := range []string{"private-text", "private-number", base64.StdEncoding.EncodeToString([]byte("private-text"))} {
				Expect(string(text)).NotTo(ContainSubstring(value))
			}
		})

		It("waits for a missing or empty value, records the others, and never erases a recorded value", func() {
			a := network("a", map[string]string{"id": "id-a", "state": "active"})
			network("b", map[string]string{"id": "", "state": "active"})
			start(rule(sources{"identifier": field("data.id"), "status": field("data.state"), "size": annotation("example.com/size")}))

			status := pass()
			Expect(states(status)).To(Equal(map[string]string{
				"a": "Waiting: waiting for size (annotation example.com/size)",
				"b": "Waiting: waiting for identifier (field data.id), size (annotation example.com/size)"}))
			Expect(status.WriteBackState).To(Equal(infrahubv1alpha1.StatePending))
			Expect(status.LastError).To(BeEmpty())
			Expect(fake.nodes["InfraNetwork[b]"]).To(Equal(map[string]any{"status": "active"}))

			a.Data = map[string]string{"id": ""}
			Expect(k8sClient.Update(ctx, a)).To(Succeed())
			Expect(states(pass())).To(HaveKeyWithValue("a", ContainSubstring("waiting for identifier (field data.id), size (annotation example.com/size), status (field data.state)")))
			Expect(fake.nodes["InfraNetwork[a]"]).To(Equal(map[string]any{"identifier": "id-a", "status": "active"}))
		})
	})

	Describe("a default", func() {
		It("is recorded while the resource does not have the value, and waits for nothing", func() {
			size := field("data.size")
			size.Default = "0"
			a := network("a", map[string]string{"size": "20"})
			start(rule(sources{"size": size}))
			Expect(states(pass())).To(Equal(map[string]string{"a": "Recorded"}))
			Expect(fake.nodes["InfraNetwork[a]"]).To(Equal(map[string]any{"size": 20.0}))

			a.Data = nil
			Expect(k8sClient.Update(ctx, a)).To(Succeed())
			Expect(states(pass())).To(Equal(map[string]string{"a": "Recorded"}))
			Expect(fake.nodes["InfraNetwork[a]"]).To(Equal(map[string]any{"size": 0.0}))
		})

		It("does not hide a field that is not a value, and is not recorded for a resource that does not exist", func() {
			labels := field("metadata.labels")
			labels.Default = "0"
			a := network("a", nil)
			fake.nodes["InfraNetwork[a]"]["size"] = 20.0
			start(rule(sources{"size": labels}))
			Expect(states(pass())).To(Equal(map[string]string{"a": "Failed: size: the field metadata.labels is not a text, a number or a boolean"}))

			Expect(k8sClient.Delete(ctx, a)).To(Succeed())
			Expect(pass().Resources).To(BeEmpty())
			Expect(fake.nodes["InfraNetwork[a]"]).To(Equal(map[string]any{"size": 20.0}))
		})
	})

	Describe("comparison with Infrahub", func() {
		It("writes only what is different: a lost value, an edited value, a new value and a changed rule", func() {
			a := network("a", map[string]string{"id": "id-a", "state": "active", "ip": "192.0.2.1"})
			network("b", map[string]string{"id": "id-b", "state": "active", "ip": "192.0.2.2"})
			start(rule(sources{"identifier": field("data.id"), "address": field("data.ip")}))
			counter := &statusCounter{Client: k8sClient}
			reconciler.Client = counter
			pass()
			Expect(fake.count()).To(Equal([3]int{1, 1, 1}))

			By("not writing again when nothing changed, although Infrahub stores the address in another form")
			pass()
			Expect(fake.nodes["InfraNetwork[a]"]).To(HaveKeyWithValue("address", "192.0.2.1/32"))
			Expect(fake.count()).To(Equal([3]int{0, 1, 0}))
			Expect(counter.updates).To(Equal(1), "the second pass must not update the status")

			By("repairing a lost value and an edited value")
			fake.nodes["InfraNetwork[a]"]["identifier"] = nil
			fake.nodes["InfraNetwork[b]"]["identifier"] = "edited"
			pass()
			Expect(fake.nodes["InfraNetwork[a]"]["identifier"]).To(Equal("id-a"))
			Expect(fake.nodes["InfraNetwork[b]"]["identifier"]).To(Equal("id-b"))
			Expect(fake.count()).To(Equal([3]int{0, 1, 1}))

			By("recording a new value")
			a.Data["id"] = "id-new"
			Expect(k8sClient.Update(ctx, a)).To(Succeed())
			pass()
			Expect(fake.nodes["InfraNetwork[a]"]["identifier"]).To(Equal("id-new"))
			Expect(fake.count()).To(Equal([3]int{0, 1, 1}))

			By("applying a changed rule")
			writeBack.Spec.Rules[0].Attributes["status"] = field("data.state")
			Expect(k8sClient.Update(ctx, writeBack)).To(Succeed())
			pass()
			Expect(fake.nodes["InfraNetwork[b]"]["status"]).To(Equal("active"))
		})
	})

	Describe("isolation", func() {
		It("records everything else when a resource, a node, a kind, a rule or a permission has a problem", func() {
			network("a-refused", map[string]string{"id": "bad", "state": "active"})
			network("b-no-node", map[string]string{"id": "id-b"})
			delete(fake.nodes, "InfraNetwork[b-no-node]")
			network("c-no-annotation", map[string]string{"id": "id-c"})
			good := network("d-good", map[string]string{"id": "id-d"})
			good.Annotations = map[string]string{"example.com/zone": "north"}
			Expect(k8sClient.Update(ctx, good)).To(Succeed())
			fake.nodes["InfraZone[north]"] = map[string]any{}
			fake.refuseUpdate = func(_, _ string, value any) string {
				if value == "bad" {
					return "bad must conform with the regex at identifier"
				}
				return ""
			}
			fake.answer = func(w http.ResponseWriter, query string) bool {
				if strings.Contains(query, "InfraSecret") {
					w.WriteHeader(http.StatusForbidden)
					_, _ = fmt.Fprint(w, `{"data": null, "errors": [{"message": "You do not have the permission"}]}`)
					return true
				}
				return false
			}

			unknownKind := rule(identifier)
			unknownKind.Resources = append([]infrahubv1alpha1.WriteBackResourceKinds{{APIVersion: "example.com/v1", Kinds: []string{"Missing"}}}, unknownKind.Resources...)
			unknownAttribute := rule(sources{"unknown": field("data.id")})
			forbidden := rule(identifier)
			forbidden.Node.Kind = "InfraSecret"
			badSelector := rule(identifier)
			badSelector.LabelSelector.MatchExpressions[0].Operator = "Near"
			zone := rule(identifier)
			zone.Node = infrahubv1alpha1.WriteBackNode{Kind: "InfraZone", HumanFriendlyID: []idElement{{ValueSource: source{Annotation: "example.com/zone"}}}}
			start(unknownKind, unknownAttribute, forbidden, badSelector, zone)

			status := pass()
			Expect(fake.nodes["InfraNetwork[d-good]"]).To(Equal(map[string]any{"identifier": "id-d"}))
			Expect(fake.nodes["InfraNetwork[c-no-annotation]"]).To(Equal(map[string]any{"identifier": "id-c"}))
			Expect(fake.nodes["InfraNetwork[a-refused]"]).To(BeEmpty())
			Expect(fake.nodes["InfraZone[north]"]).To(Equal(map[string]any{"identifier": "id-d"}))

			Expect(status.WriteBackState).To(Equal(infrahubv1alpha1.StateFailed))
			Expect(status.Resources).To(HaveLen(16))
			byRule := func(i int) map[string]string {
				return states(infrahubv1alpha1.InfrahubWriteBackStatus{Resources: status.Resources[4*i : 4*i+4]})
			}
			Expect(byRule(0)).To(Equal(map[string]string{
				"a-refused":       "Failed: bad must conform with the regex at identifier",
				"b-no-node":       `Failed: infrahub has no node InfraNetwork ["b-no-node"] on the branch main`,
				"c-no-annotation": "Recorded", "d-good": "Recorded"}))
			Expect(slices.Collect(maps.Values(byRule(1)))).To(HaveEach("Failed: infrahub refused the request: Cannot query field 'unknown'"))
			Expect(slices.Collect(maps.Values(byRule(2)))).To(HaveEach("Failed: infrahub answered 403 Forbidden: You do not have the permission"))
			Expect(byRule(3)).To(HaveKeyWithValue("d-good", "Recorded"))
			Expect(byRule(3)).To(HaveKeyWithValue("c-no-annotation", "Failed: human friendly ID: the resource has no annotation example.com/zone"))
			Expect([]int32{*status.Recorded, *status.Waiting, *status.Failed}).To(Equal([]int32{3, 0, 13}))
			Expect(status.LastError).To(HavePrefix(`spec.rules[0]: failed to list example.com/v1 Missing: no matches for kind "Missing" in version "example.com/v1"; ` +
				`spec.rules[3]: the label selector is not valid: "Near" is not a valid label selector operator; ` +
				"ConfigMap default/a-refused: bad must conform with the regex at identifier; "))
			Expect(status.LastError).To(ContainSubstring("ConfigMap default/a-refused, ConfigMap default/b-no-node, ConfigMap default/c-no-annotation, ConfigMap default/d-good: infrahub refused the request"))
		})

		It("fails two resources that give different values for the same attribute of a node, and writes neither", func() {
			a := network("a", map[string]string{"id": "id-1", "state": "active"})
			b := network("b", map[string]string{"id": "id-2", "state": "active"})
			b.Labels["example.com/network"] = "a"
			Expect(k8sClient.Update(ctx, b)).To(Succeed())
			network("c", map[string]string{"id": "id-3", "state": "active"})
			start(rule(identifier), rule(sources{"status": field("data.state")}))

			status := pass()
			message := "identifier: different values for the same node come from ConfigMap default/a, ConfigMap default/b"
			Expect(states(infrahubv1alpha1.InfrahubWriteBackStatus{Resources: status.Resources[:3]})).To(Equal(
				map[string]string{"a": "Failed: " + message, "b": "Failed: " + message, "c": "Recorded"}))
			Expect(status.LastError).To(Equal("ConfigMap default/a, ConfigMap default/b: " + message))
			Expect(fake.nodes["InfraNetwork[a]"]).To(Equal(map[string]any{"status": "active"}), "the same value from two resources is not a conflict")

			By("recording the value when both agree")
			a.Data["id"] = "id-2"
			Expect(k8sClient.Update(ctx, a)).To(Succeed())
			Expect(pass().WriteBackState).To(Equal(infrahubv1alpha1.StateSucceeded))
			Expect(fake.nodes["InfraNetwork[a]"]).To(HaveKeyWithValue("identifier", "id-2"))
		})
	})

	Describe("requests", func() {
		It("sends 50 nodes in a request, and logs in once until Infrahub refuses the token", func() {
			for i := range 120 {
				network(fmt.Sprintf("n-%03d", i), map[string]string{"id": fmt.Sprintf("id-%d", i)})
			}
			start(rule(identifier))
			status := pass()
			Expect(*status.Recorded).To(BeEquivalentTo(120))
			Expect(fake.count()).To(Equal([3]int{1, 3, 3}))

			pass()
			Expect(fake.count()).To(Equal([3]int{0, 3, 0}))

			fake.token = "expired"
			Expect(pass().WriteBackState).To(Equal(infrahubv1alpha1.StateSucceeded))
			Expect(fake.count()).To(Equal([3]int{1, 3, 0}))
		})

		It("sends nothing without a resource, and says which rule selects none", func() {
			network("a", map[string]string{"id": "id-a"})
			elsewhere := rule(identifier)
			elsewhere.Namespace = "kube-system"
			start(elsewhere)
			status := pass()
			Expect(status.WriteBackState).To(Equal(infrahubv1alpha1.StateSucceeded))
			Expect(status.Message).To(Equal("spec.rules[0] selects no resource"))
			Expect(fake.count()).To(Equal([3]int{0, 0, 0}))
		})

		It("reports an Infrahub that does not answer, waits only once in a pass, and recovers", func() {
			release := make(chan struct{})
			DeferCleanup(func() { close(release) })
			hang := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { <-release }))
			network("a", map[string]string{"id": "id-a"})
			start(rule(identifier), rule(sources{"status": field("data.id")}))
			writeBack.Spec.Source.InfrahubAPIURL = hang.URL
			Expect(k8sClient.Update(ctx, writeBack)).To(Succeed())
			reconciler.InfrahubClient = infrahub.NewClientWithTimeout(300 * time.Millisecond)

			began := time.Now()
			status := pass()
			Expect(time.Since(began)).To(BeNumerically("<", 600*time.Millisecond))
			Expect(status.WriteBackState).To(Equal(infrahubv1alpha1.StateFailed))
			Expect(status.LastError).To(HavePrefix("ConfigMap default/a, ConfigMap default/a: login request failed after retries: "))
			Expect(status.LastError).To(ContainSubstring("Client.Timeout"))

			writeBack.Spec.Source.InfrahubAPIURL = fake.server.URL
			Expect(k8sClient.Update(ctx, writeBack)).To(Succeed())
			status = pass()
			Expect(status.WriteBackState).To(Equal(infrahubv1alpha1.StateSucceeded))
			Expect(status.LastError).To(BeEmpty())

			By("not answering after the login")
			fake.Lock()
			fake.answer = func(http.ResponseWriter, string) bool { time.Sleep(400 * time.Millisecond); return true }
			fake.Unlock()
			began = time.Now()
			status = pass()
			Expect(time.Since(began)).To(BeNumerically("<", 550*time.Millisecond))
			Expect(status.LastError).To(HavePrefix("ConfigMap default/a, ConfigMap default/a: infrahub did not answer"))
		})

		It("runs one pass for each interval, also while each pass fails", func() {
			create(&corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: "vidra-config", Namespace: "default", Labels: map[string]string{"app": "vidra"}},
				Data: map[string]string{"requeueWriteBackAfter": "1s"}})
			network("a", map[string]string{"id": "id-a"})
			var times []time.Time
			fake.answer = func(w http.ResponseWriter, _ string) bool {
				times = append(times, time.Now())
				w.WriteHeader(http.StatusInternalServerError)
				return true
			}
			start(rule(identifier))
			mgr, err := ctrl.NewManager(cfg, ctrl.Options{Scheme: scheme.Scheme, Metrics: metricsserver.Options{BindAddress: "0"},
				Controller: config.Controller{SkipNameValidation: ptr.To(true)}})
			Expect(err).NotTo(HaveOccurred())
			Expect((&InfrahubWriteBackReconciler{Client: mgr.GetClient(), Scheme: scheme.Scheme}).SetupWithManager(mgr)).To(Succeed())
			managerCtx, stop := context.WithCancel(ctx)
			done := make(chan struct{})
			go func() {
				defer GinkgoRecover()
				defer close(done)
				Expect(mgr.Start(managerCtx)).To(Succeed())
			}()
			time.Sleep(4500 * time.Millisecond)
			stop()
			<-done

			Expect(len(times)).To(BeNumerically("~", 5, 1))
			for i := 1; i < len(times); i++ {
				Expect(times[i].Sub(times[i-1])).To(BeNumerically("~", time.Second, 300*time.Millisecond))
			}
			Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(writeBack), writeBack)).To(Succeed())
			Expect(writeBack.Status.LastError).To(HavePrefix("ConfigMap default/a: infrahub answered 500"))
		})
	})

	Describe("status", func() {
		It("keeps the time of the last write of each resource", func() {
			a := network("a", map[string]string{"id": "id-a"})
			network("b", map[string]string{"id": "id-b"})
			fake.nodes["InfraNetwork[b]"]["identifier"] = "id-b"
			start(rule(identifier))
			first := pass().Resources
			Expect(first[0].LastWriteBackTime).NotTo(BeNil())
			Expect(first[1].LastWriteBackTime).To(BeNil(), "Infrahub already contained the value")

			time.Sleep(1100 * time.Millisecond)
			Expect(pass().Resources).To(Equal(first))
			a.Data["id"] = "id-new"
			Expect(k8sClient.Update(ctx, a)).To(Succeed())
			Expect(pass().Resources[0].LastWriteBackTime.After(first[0].LastWriteBackTime.Time)).To(BeTrue())
		})

		It("limits the names in the error", func() {
			for i := range 14 {
				network(fmt.Sprintf("n-%02d", i), map[string]string{"id": "x"})
			}
			clear(fake.nodes)
			fake.answer = func(w http.ResponseWriter, _ string) bool { refuseAll(w, "a reason"); return true }
			start(rule(identifier))
			Expect(pass().LastError).To(And(HavePrefix("ConfigMap default/n-00, "), HaveSuffix("ConfigMap default/n-09, and 4 more: infrahub refused the request: a reason")))
		})

		It("shows the state, the counts and the error in kubectl get", func() {
			network("a", map[string]string{"id": "id-a"})
			network("b", nil)
			network("c", map[string]string{"id": "id-c"})
			delete(fake.nodes, "InfraNetwork[c]")
			start(rule(identifier))
			pass()

			user, err := testEnv.AddUser(envtest.User{Name: "viewer", Groups: []string{"system:masters"}}, nil)
			Expect(err).NotTo(HaveOccurred())
			kubectl, err := user.Kubectl()
			Expect(err).NotTo(HaveOccurred())
			output, _, err := kubectl.Run("get", "infrahubwritebacks")
			Expect(err).NotTo(HaveOccurred())
			text, _ := io.ReadAll(output)
			lines := strings.Split(string(text), "\n")
			Expect(strings.Fields(lines[0])).To(Equal([]string{"NAME", "STATE", "RECORDED", "WAITING", "FAILED", "ERROR", "AGE"}))
			Expect(lines[1]).To(MatchRegexp(`^example +Failed +1 +1 +1 +ConfigMap default/c: infrahub has no node InfraNetwork \["c"\] on the branch main +`))
			Expect(states(writeBack.Status)).To(And(HaveKeyWithValue("a", string(recorded)), HaveKeyWithValue("b", HavePrefix(string(waiting))), HaveKeyWithValue("c", HavePrefix(string(failed)))))
		})
	})
})
