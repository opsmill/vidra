/*
Copyright 2025.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package controller

import (
	"bytes"
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/predicate"

	infrahubv1alpha1 "github.com/infrahub-operator/vidra/api/v1alpha1"
	"github.com/infrahub-operator/vidra/internal/adapter/infrahub"
	"github.com/infrahub-operator/vidra/internal/adapter/k8s"
	"github.com/infrahub-operator/vidra/internal/domain"
)

const (
	// writeBackBatchSize is the largest number of nodes in one request to Infrahub
	writeBackBatchSize = 50
	// writeBackNames and writeBackFailures limit how many names and failures one message of the status lists
	writeBackNames    = 10
	writeBackFailures = 10
)

// InfrahubWriteBackReconciler records values of Kubernetes resources in Infrahub
type InfrahubWriteBackReconciler struct {
	client.Client
	Scheme         *runtime.Scheme
	RequeueAfter   time.Duration
	InfrahubClient domain.InfrahubClient

	// tokens contains the token of each infrahubLogin, until Infrahub refuses it
	tokens sync.Map
}

type infrahubLogin struct {
	apiURL, username, password string
}

// +kubebuilder:rbac:groups=infrahub.operators.com,resources=infrahubwritebacks,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=infrahub.operators.com,resources=infrahubwritebacks/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=infrahub.operators.com,resources=infrahubwritebacks/finalizers,verbs=update
// +kubebuilder:rbac:groups="",resources=secrets,verbs=get;list;watch
// +kubebuilder:rbac:groups="*",resources="*",verbs=get;list;watch

// Reconcile runs one pass. It never returns an error, because the next pass runs after the interval in every case.
func (r *InfrahubWriteBackReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	logger := log.FromContext(ctx)
	next := ctrl.Result{RequeueAfter: r.RequeueAfter}

	writeBack := &infrahubv1alpha1.InfrahubWriteBack{}
	if err := r.Get(ctx, req.NamespacedName, writeBack); err != nil {
		if client.IgnoreNotFound(err) == nil {
			return ctrl.Result{}, nil
		}
		logger.Error(err, "Failed to get the InfrahubWriteBack")
		return next, nil
	}

	pass := &writeBackPass{reconciler: r, source: writeBack.Spec.Source}
	status := pass.run(ctx, writeBack.Spec.Rules)
	keepWriteBackTimes(status.Resources, writeBack.Status.Resources)
	if equality.Semantic.DeepEqual(status, writeBack.Status) {
		return next, nil
	}
	logger.Info("Write-back status changed", "state", status.WriteBackState, "error", status.LastError)
	if err := MarkState(ctx, r.Client, writeBack, func() { writeBack.Status = status }); err != nil {
		logger.Error(err, "Failed to update the status")
	}
	return next, nil
}

// writeBackPass is one pass over the rules of an InfrahubWriteBack
type writeBackPass struct {
	reconciler *InfrahubWriteBackReconciler
	source     infrahubv1alpha1.InfrahubWriteBackSource
	// aborted is set when the login fails or Infrahub does not answer. The pass then sends no further request
	aborted error
}

// writeBackItem is one resource that one rule selects
type writeBackItem struct {
	status infrahubv1alpha1.WriteBackResourceStatus
	// values contains the attributes that have a value in the resource
	values   map[string]string
	waiting  []string
	failures []string
}

func (i *writeBackItem) fail(format string, args ...any) {
	i.failures = append(i.failures, fmt.Sprintf(format, args...))
}

func (p *writeBackPass) run(ctx context.Context, rules []infrahubv1alpha1.WriteBackRule) infrahubv1alpha1.InfrahubWriteBackStatus {
	itemsOfRule := make([][]*writeBackItem, len(rules))
	var failures, messages []string
	for i, rule := range rules {
		items, errs := p.selectResources(ctx, rule)
		itemsOfRule[i] = items
		for _, err := range errs {
			failures = append(failures, fmt.Sprintf("spec.rules[%d]: %v", i, err))
		}
		if len(items) == 0 && len(errs) == 0 {
			messages = append(messages, fmt.Sprintf("spec.rules[%d] selects no resource", i))
		}
	}

	all := slices.Concat(itemsOfRule...)
	failConflicts(all)
	for i, rule := range rules {
		// Infrahub refuses a whole request for a kind or an attribute that it does not know, and for a missing
		// permission. A request therefore never contains the nodes of two rules
		for batch := range slices.Chunk(itemsOfRule[i], writeBackBatchSize) {
			p.record(ctx, rule, batch)
		}
	}
	return summarize(all, failures, messages)
}

// selectResources reads the resources of a rule. A kind that cannot be read is an error, and the other kinds are still read
func (p *writeBackPass) selectResources(ctx context.Context, rule infrahubv1alpha1.WriteBackRule) (items []*writeBackItem, errs []error) {
	selector := labels.Everything()
	if rule.LabelSelector != nil {
		var err error
		if selector, err = metav1.LabelSelectorAsSelector(rule.LabelSelector); err != nil {
			return nil, []error{fmt.Errorf("the label selector is not valid: %w", err)}
		}
	}
	for _, group := range rule.Resources {
		for _, kind := range group.Kinds {
			// The client does not cache unstructured resources: it asks the Kubernetes API in each pass
			list := &unstructured.UnstructuredList{}
			list.SetGroupVersionKind(schema.FromAPIVersionAndKind(group.APIVersion, kind+"List"))
			err := p.reconciler.List(ctx, list, client.InNamespace(rule.Namespace), client.MatchingLabelsSelector{Selector: selector})
			if err != nil {
				errs = append(errs, fmt.Errorf("failed to list %s %s: %w", group.APIVersion, kind, err))
				continue
			}
			slices.SortFunc(list.Items, func(a, b unstructured.Unstructured) int {
				return strings.Compare(a.GetNamespace()+"/"+a.GetName(), b.GetNamespace()+"/"+b.GetName())
			})
			for i := range list.Items {
				items = append(items, newWriteBackItem(rule, &list.Items[i]))
			}
		}
	}
	return items, errs
}

// newWriteBackItem reads the human friendly ID and the attributes of a rule from a resource
func newWriteBackItem(rule infrahubv1alpha1.WriteBackRule, res *unstructured.Unstructured) *writeBackItem {
	item := &writeBackItem{
		status: infrahubv1alpha1.WriteBackResourceStatus{
			APIVersion: res.GetAPIVersion(),
			Kind:       res.GetKind(),
			Namespace:  res.GetNamespace(),
			Name:       res.GetName(),
			Node:       infrahubv1alpha1.WriteBackNodeStatus{Kind: rule.Node.Kind},
		},
		values: map[string]string{},
	}

	var humanFriendlyID []string
	for _, element := range rule.Node.HumanFriendlyID {
		value, err := readValue(res, element.ValueSource)
		if err != nil {
			item.fail("human friendly ID: the %s %v", describeSource(element.ValueSource), err)
		} else if value == "" {
			item.fail("human friendly ID: the resource has no %s", describeSource(element.ValueSource))
		}
		humanFriendlyID = append(humanFriendlyID, value)
	}
	if len(item.failures) == 0 {
		item.status.Node.HumanFriendlyID = humanFriendlyID
	}

	for _, attribute := range slices.Sorted(maps.Keys(rule.Attributes)) {
		source := rule.Attributes[attribute]
		value, err := readValue(res, source.ValueSource)
		if value == "" {
			value = source.Default
		}
		if err != nil {
			item.fail("%s: the %s %v", attribute, describeSource(source.ValueSource), err)
		} else if value == "" {
			item.waiting = append(item.waiting, fmt.Sprintf("%s (%s)", attribute, describeSource(source.ValueSource)))
		} else {
			item.values[attribute] = value
		}
	}
	return item
}

// failConflicts fails the resources that give different values for one attribute of one node, and records none of these
// values. Otherwise the attribute would change in each pass.
func failConflicts(items []*writeBackItem) {
	type target struct{ node, attribute string }
	sources := map[target][]*writeBackItem{}
	for _, item := range items {
		if item.status.Node.HumanFriendlyID == nil {
			continue
		}
		for attribute := range item.values {
			key := target{fmt.Sprintf("%q", item.status.Node), attribute}
			sources[key] = append(sources[key], item)
		}
	}
	for key, group := range sources {
		if !slices.ContainsFunc(group, func(i *writeBackItem) bool { return i.values[key.attribute] != group[0].values[key.attribute] }) {
			continue
		}
		for _, item := range group {
			item.fail("%s: different values for the same node come from %s", key.attribute, resourceNames(group))
		}
		for _, item := range group {
			delete(item.values, key.attribute)
		}
	}
}

// record compares the values of some resources of a rule with their nodes in Infrahub, and writes the differences
func (p *writeBackPass) record(ctx context.Context, rule infrahubv1alpha1.WriteBackRule, batch []*writeBackItem) {
	batch = slices.DeleteFunc(slices.Clone(batch), func(i *writeBackItem) bool { return i.status.Node.HumanFriendlyID == nil })
	if len(batch) == 0 {
		return
	}
	var ids [][]string
	for _, item := range batch {
		ids = append(ids, item.status.Node.HumanFriendlyID)
	}
	var nodes []domain.Node
	err := p.send(ctx, func(session domain.Session) (err error) {
		nodes, err = p.reconciler.InfrahubClient.ReadNodes(ctx, session, rule.Node.Kind, slices.Sorted(maps.Keys(rule.Attributes)), ids)
		return err
	})
	if err != nil {
		failAll(batch, err)
		return
	}

	var changed []*writeBackItem
	var updates []domain.NodeUpdate
	for i, item := range batch {
		if nodes[i].Err != nil {
			item.fail("%v", nodes[i].Err)
			continue
		}
		if nodes[i].ID == "" {
			item.fail("infrahub has no node %s %q on the branch %s", rule.Node.Kind, item.status.Node.HumanFriendlyID, p.source.TargetBranch)
			continue
		}
		differences := map[string]any{}
		for attribute, text := range item.values {
			value, different, err := infrahub.Difference(nodes[i].Attributes[attribute], text)
			if err != nil {
				item.fail("%s: %v", attribute, err)
			} else if different {
				differences[attribute] = value
			}
		}
		if len(differences) > 0 {
			changed = append(changed, item)
			updates = append(updates, domain.NodeUpdate{ID: nodes[i].ID, Values: differences})
		}
	}
	if len(updates) == 0 {
		return
	}

	var refused []error
	err = p.send(ctx, func(session domain.Session) (err error) {
		refused, err = p.reconciler.InfrahubClient.UpdateNodes(ctx, session, rule.Node.Kind, updates)
		return err
	})
	if err != nil {
		failAll(changed, err)
		return
	}
	for i, item := range changed {
		if refused[i] != nil {
			item.fail("%v", refused[i])
			continue
		}
		item.status.LastWriteBackTime = ptr.To(metav1.Now())
		log.FromContext(ctx).Info("Recorded values in Infrahub", "resource", resourceNames([]*writeBackItem{item}),
			"node", item.status.Node, "attributes", slices.Sorted(maps.Keys(updates[i].Values)))
	}
}

func failAll(items []*writeBackItem, err error) {
	for _, item := range items {
		item.fail("%v", err)
	}
}

// send runs a request with the token of an earlier pass. When Infrahub refuses this token, it logs in once more
func (p *writeBackPass) send(ctx context.Context, request func(domain.Session) error) error {
	if p.aborted != nil {
		return p.aborted
	}
	r := p.reconciler
	username, password, err := r.getCredentials(ctx, p.source.InfrahubAPIURL)
	if err != nil {
		p.aborted = err
		return err
	}
	login := infrahubLogin{p.source.InfrahubAPIURL, username, password}
	token, reused := r.tokens.Load(login)
	for {
		if !reused {
			if token, err = r.InfrahubClient.Login(login.apiURL, username, password); err != nil {
				p.aborted = err
				return err
			}
			r.tokens.Store(login, token)
		}
		err = request(domain.Session{APIURL: login.apiURL, Branch: p.source.TargetBranch, Token: token.(string)})
		if reused && errors.Is(err, domain.ErrTokenRefused) {
			reused = false
			continue
		}
		if errors.Is(err, domain.ErrTokenRefused) || errors.Is(err, domain.ErrUnreachable) {
			p.aborted = err
		}
		return err
	}
}

// getCredentials fetches Infrahub API credentials from Kubernetes Secret
func (r *InfrahubWriteBackReconciler) getCredentials(ctx context.Context, apiURL string) (string, string, error) {
	secretList := &v1.SecretList{}

	trimmedAPIURL := strings.TrimPrefix(strings.Split(apiURL, ":")[1], "//")
	if err := k8s.GetSortedListByLabel(ctx, r.Client, "infrahub-api-url", trimmedAPIURL, secretList); err != nil {
		return "", "", fmt.Errorf("no secret found with InfrahubAPIURL: %s, error: %w", apiURL, err)
	}
	for _, secret := range secretList.Items {
		username, hasUsername := secret.Data["username"]
		password, hasPassword := secret.Data["password"]
		if hasUsername && hasPassword {
			return string(bytes.TrimSpace(username)), string(bytes.TrimSpace(password)), nil
		}
	}
	return "", "", fmt.Errorf("no secret found with both username and password fields")
}

// summarize builds the status from the results of all resources and rules
func summarize(items []*writeBackItem, failures, messages []string) infrahubv1alpha1.InfrahubWriteBackStatus {
	status := infrahubv1alpha1.InfrahubWriteBackStatus{
		WriteBackState: infrahubv1alpha1.StateSucceeded,
		Message:        strings.Join(messages, "; "),
	}
	var recorded, waiting, failed int32
	var failureTexts []string // each text once, in the order of the resources
	failedItems := map[string][]*writeBackItem{}
	for _, item := range items {
		item.status.State = infrahubv1alpha1.ResourceRecorded
		var message []string
		if len(item.failures) > 0 {
			slices.Sort(item.failures)
			item.status.State = infrahubv1alpha1.ResourceFailed
			message = append(message, item.failures...)
			text := strings.Join(item.failures, "; ")
			if failedItems[text] == nil {
				failureTexts = append(failureTexts, text)
			}
			failedItems[text] = append(failedItems[text], item)
		}
		if len(item.waiting) > 0 {
			if len(item.failures) == 0 {
				item.status.State = infrahubv1alpha1.ResourceWaiting
			}
			message = append(message, "waiting for "+strings.Join(item.waiting, ", "))
		}
		item.status.Message = strings.Join(message, "; ")
		switch item.status.State {
		case infrahubv1alpha1.ResourceRecorded:
			recorded++
		case infrahubv1alpha1.ResourceWaiting:
			waiting++
		case infrahubv1alpha1.ResourceFailed:
			failed++
		}
		status.Resources = append(status.Resources, item.status)
	}
	for _, text := range failureTexts {
		failures = append(failures, resourceNames(failedItems[text])+": "+text)
	}

	status.Recorded, status.Waiting, status.Failed = &recorded, &waiting, &failed
	status.LastError = enumerate(failures, "; ", writeBackFailures)
	if len(failures) > 0 {
		status.WriteBackState = infrahubv1alpha1.StateFailed
	} else if waiting > 0 {
		status.WriteBackState = infrahubv1alpha1.StatePending
	}
	return status
}

// keepWriteBackTimes copies the time of the last write from the previous status to the resources that did not change
func keepWriteBackTimes(current, previous []infrahubv1alpha1.WriteBackResourceStatus) {
	key := func(s infrahubv1alpha1.WriteBackResourceStatus) string {
		return fmt.Sprintf("%q", []any{s.APIVersion, s.Kind, s.Namespace, s.Name, s.Node})
	}
	latest := map[string]*metav1.Time{}
	for _, s := range previous {
		if s.LastWriteBackTime != nil && (latest[key(s)] == nil || latest[key(s)].Before(s.LastWriteBackTime)) {
			latest[key(s)] = s.LastWriteBackTime
		}
	}
	for i := range current {
		if current[i].LastWriteBackTime == nil {
			current[i].LastWriteBackTime = latest[key(current[i])]
		}
	}
}

// resourceNames lists resources in a message, for example "VPC network-a, Secret default/database"
func resourceNames(items []*writeBackItem) string {
	var names []string
	for _, item := range items {
		name := item.status.Name
		if item.status.Namespace != "" {
			name = item.status.Namespace + "/" + name
		}
		names = append(names, item.status.Kind+" "+name)
	}
	return enumerate(names, ", ", writeBackNames)
}

func enumerate(texts []string, separator string, limit int) string {
	if len(texts) > limit {
		return fmt.Sprintf("%s%sand %d more", strings.Join(texts[:limit], separator), separator, len(texts)-limit)
	}
	return strings.Join(texts, separator)
}

func describeSource(source infrahubv1alpha1.ValueSource) string {
	switch {
	case source.Annotation != "":
		return "annotation " + source.Annotation
	case source.Label != "":
		return "label " + source.Label
	}
	return "field " + source.Field
}

// readValue returns a value of a resource as a text, or an empty text when the resource does not have it.
// Its errors never contain the value, because the value can come from a Secret.
func readValue(res *unstructured.Unstructured, source infrahubv1alpha1.ValueSource) (string, error) {
	if source.Annotation != "" {
		return res.GetAnnotations()[source.Annotation], nil
	}
	if source.Label != "" {
		return res.GetLabels()[source.Label], nil
	}

	path := strings.Split(source.Field, ".")
	value, _, err := unstructured.NestedFieldNoCopy(res.Object, path...)
	if err != nil {
		return "", errors.New("goes through a value that has no fields")
	}
	switch v := value.(type) {
	case nil:
		return "", nil
	case bool:
		return strconv.FormatBool(v), nil
	case int64:
		return strconv.FormatInt(v, 10), nil
	case float64:
		return strconv.FormatFloat(v, 'f', -1, 64), nil
	case string:
		if res.GetAPIVersion() != "v1" || res.GetKind() != "Secret" || path[0] != "data" {
			return v, nil
		}
		if decoded, err := base64.StdEncoding.DecodeString(v); err == nil && utf8.Valid(decoded) {
			return string(decoded), nil
		}
	}
	return "", errors.New("is not a text, a number or a boolean")
}

// SetupWithManager sets up the controller with the Manager.
func (r *InfrahubWriteBackReconciler) SetupWithManager(mgr ctrl.Manager) error {
	if r.InfrahubClient == nil {
		r.InfrahubClient = infrahub.NewClient()
	}

	nonCachedClient, err := client.New(mgr.GetConfig(), client.Options{Scheme: mgr.GetScheme()})
	if err != nil {
		return fmt.Errorf("failed to create non-cached client: %w", err)
	}
	if err := r.InitConfigWithClient(context.Background(), nonCachedClient, "app", "vidra"); err != nil {
		return fmt.Errorf("failed to initialize config: %w", err)
	}

	return ctrl.NewControllerManagedBy(mgr).
		For(&infrahubv1alpha1.InfrahubWriteBack{}, builder.WithPredicates(predicate.GenerationChangedPredicate{})).
		Complete(r)
}

// InitConfigWithClient initializes the InfrahubWriteBackReconciler configuration
func (r *InfrahubWriteBackReconciler) InitConfigWithClient(ctx context.Context, k8sClient client.Client, labelKey, labelValue string) error {
	const defaultRequeue = 30 * time.Second

	r.RequeueAfter = defaultRequeue

	var configMaps v1.ConfigMapList
	if err := k8s.GetSortedListByLabel(ctx, k8sClient, labelKey, labelValue, &configMaps); err != nil {
		if strings.Contains(err.Error(), "no resources found with label") {
			return nil
		}
		return err
	}

	for _, cm := range configMaps.Items {
		if requeueAfter, ok := cm.Data["requeueWriteBackAfter"]; ok {
			duration, err := time.ParseDuration(requeueAfter)
			if err == nil && duration > 0 {
				r.RequeueAfter = duration
			}
			break
		}
	}
	return nil
}
