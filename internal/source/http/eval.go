package http

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"sort"
	"strings"
	"time"

	"github.com/google/cel-go/cel"
	"github.com/google/cel-go/ext"
	"google.golang.org/protobuf/types/known/structpb"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/kuberik/release-controller/api/v1alpha1"
	"github.com/kuberik/release-controller/internal/source"
)

// BarrierKey is the metadata key rollout-controller reads as "rollback past
// this release is refused". rollbackBarrier: true in the expression's output
// is stored under it.
const BarrierKey = "com.kuberik.rollout.rollback-barrier"

// Bounds of a ReleaseSlice release (the CRD's), checked on the expression's
// output so a mistake fails the sync instead of being half-stored.
const (
	maxTag         = 128
	maxVersion     = 128
	maxRevision    = 128
	maxURL         = 512
	maxRequires    = 32
	maxRequiresKey = 64
	maxRequiresVal = 256
	maxMetadata    = 8
	maxMetaKey     = 63
	maxMetaVal     = 256
)

var allowedKeys = map[string]bool{
	"tag": true, "version": true, "created": true, "url": true, "revision": true,
	"requires": true, "rollbackBarrier": true, "metadata": true,
}

// reservedMetadataPrefixes belong to kuberik: a feed must not forge a
// rejection (kuberik.com/rejected) or set the barrier a second way.
var reservedMetadataPrefixes = []string{"kuberik.com/", "com.kuberik."}

// program is a compiled releases expression.
type program struct {
	prg  cel.Program
	cost uint64
}

// compile builds the CEL environment (variable body, strings, lists, math,
// optionals: the set Kubernetes CRD rules get) and compiles expr. A compile
// error or a result type that is statically not a list is a spec error.
func compile(expr string, costLimit uint64) (*program, error) {
	env, err := cel.NewEnv(cel.Variable("body", cel.DynType), cel.OptionalTypes(), ext.Strings(), ext.Lists(), ext.Math())
	if err != nil {
		return nil, fmt.Errorf("releases: %w", err)
	}
	ast, iss := env.Compile(expr)
	if iss != nil && iss.Err() != nil {
		return nil, fmt.Errorf("releases: %s", iss.Err())
	}
	if k := ast.OutputType().Kind(); k != cel.ListKind && k != cel.DynKind {
		return nil, fmt.Errorf("releases: the expression must return a list of release objects, it returns %s", ast.OutputType())
	}
	prg, err := env.Program(ast, cel.CostLimit(costLimit), cel.EvalOptions(cel.OptTrackCost), cel.InterruptCheckFrequency(100))
	if err != nil {
		return nil, fmt.Errorf("releases: %w", err)
	}
	return &program{prg: prg}, nil
}

// eval runs the expression over body under the cost limit and the 1 s
// deadline and converts the result to plain Go values.
func (p *program) eval(ctx context.Context, body any) (any, error) {
	ctx, cancel := context.WithTimeout(ctx, evalDeadline)
	defer cancel()
	out, _, err := p.prg.ContextEval(ctx, map[string]any{"body": body})
	if err != nil {
		msg := err.Error()
		if strings.Contains(msg, "cost limit exceeded") || errors.Is(err, context.DeadlineExceeded) || strings.Contains(msg, "interrupted") || strings.Contains(msg, "deadline") {
			return nil, source.Fail(ReasonExpressionCostly, fmt.Errorf("releases expression too costly: %s", msg))
		}
		return nil, source.Fail(ReasonExpressionFailed, fmt.Errorf("releases expression failed: %s", msg))
	}
	nv, err := out.ConvertToNative(reflect.TypeOf(&structpb.Value{}))
	if err != nil {
		return nil, source.Fail(ReasonInvalidReleases, fmt.Errorf("releases expression result cannot be read as JSON values: %v", err))
	}
	return nv.(*structpb.Value).AsInterface(), nil
}

func invalid(format string, a ...any) error {
	return source.Fail(ReasonInvalidReleases, fmt.Errorf(format, a...))
}

// parseReleases validates the expression's result and builds the listing. The
// whole result is refused on the first problem (naming its index and tag):
// skipping one bad release would store a rejected stub that wipes its
// metadata and is never retried.
func parseReleases(v any, pol *policy) ([]source.Ref, error) {
	list, ok := v.([]any)
	if !ok {
		return nil, invalid("the releases expression must return a list, it returned %s", jsonKind(v))
	}
	rels := make([]v1alpha1.Release, 0, len(list))
	firstIdx := map[string]int{}
	withVersion := 0
	for i, item := range list {
		rel, err := parseRelease(i, item)
		if err != nil {
			return nil, err
		}
		if j, dup := firstIdx[rel.Tag]; dup {
			return nil, invalid("duplicate tag %q at index %d and %d", rel.Tag, j, i)
		}
		firstIdx[rel.Tag] = i
		if rel.Version != nil {
			withVersion++
		}
		rels = append(rels, rel)
	}
	if withVersion != 0 && withVersion != len(rels) {
		for i, r := range rels {
			if r.Version == nil {
				return nil, invalid("version is set on some releases but not on release %q at index %d: all or none must carry it", r.Tag, i)
			}
		}
	}
	var refs []source.Ref
	for i, r := range rels {
		keep, err := pol.admit(r)
		if err != nil {
			return nil, invalid("release %q at index %d: %v", r.Tag, i, err)
		}
		if !keep {
			continue
		}
		rel := r
		refs = append(refs, source.Ref{Tag: r.Tag, Partial: &rel})
	}
	return refs, nil
}

func jsonKind(v any) string {
	switch v.(type) {
	case nil:
		return "null"
	case []any:
		return "a list"
	case map[string]any:
		return "an object"
	case string:
		return "a string"
	case bool:
		return "a boolean"
	case float64:
		return "a number"
	}
	return fmt.Sprintf("%T", v)
}

func parseRelease(i int, item any) (v1alpha1.Release, error) {
	var rel v1alpha1.Release
	m, ok := item.(map[string]any)
	if !ok {
		return rel, invalid("index %d: each release must be an object, got %s", i, jsonKind(item))
	}
	tag, _ := m["tag"].(string)
	if m["tag"] == nil {
		return rel, invalid("index %d: tag is required", i)
	}
	if _, isStr := m["tag"].(string); !isStr {
		return rel, invalid("index %d: tag must be a string, got %s", i, jsonKind(m["tag"]))
	}
	ref := fmt.Sprintf("index %d, tag %q", i, tag)
	if tag == "" || len(tag) > maxTag {
		return rel, invalid("index %d: tag must be 1 to %d characters", i, maxTag)
	}
	rel.Tag = tag
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		if !allowedKeys[k] {
			return rel, invalid("%s: unknown key %q (allowed: tag, version, created, url, revision, requires, rollbackBarrier, metadata)", ref, k)
		}
	}
	str := func(key string, max int) (*string, error) {
		v, present := m[key]
		if !present || v == nil {
			return nil, nil
		}
		s, ok := v.(string)
		if !ok {
			return nil, invalid("%s: %s must be a string, got %s", ref, key, jsonKind(v))
		}
		if len(s) > max {
			return nil, invalid("%s: %s is %d characters, the limit is %d", ref, key, len(s), max)
		}
		if s == "" {
			return nil, nil
		}
		return &s, nil
	}
	var err error
	if rel.Version, err = str("version", maxVersion); err != nil {
		return rel, err
	}
	if rel.Revision, err = str("revision", maxRevision); err != nil {
		return rel, err
	}
	if rel.URL, err = str("url", maxURL); err != nil {
		return rel, err
	}
	created, err := str("created", 64)
	if err != nil {
		return rel, err
	}
	if created != nil {
		// Unparsable: firstSeen is used and createdObserved is set, as for an
		// OCI image without a created annotation.
		if t, ok := parseCreated(*created); ok {
			rel.Created = metav1.NewTime(t)
		}
	}
	if raw, present := m["requires"]; present && raw != nil {
		rm, ok := raw.(map[string]any)
		if !ok {
			return rel, invalid("%s: requires must be an object of strings, got %s", ref, jsonKind(raw))
		}
		if len(rm) > maxRequires {
			return rel, invalid("%s: requires has %d keys, the limit is %d", ref, len(rm), maxRequires)
		}
		rel.Requires = map[string]string{}
		for k, rv := range rm {
			s, ok := rv.(string)
			if !ok {
				return rel, invalid("%s: requires[%q] must be a string, got %s", ref, k, jsonKind(rv))
			}
			if len(k) > maxRequiresKey || len(s) > maxRequiresVal {
				return rel, invalid("%s: requires[%q]: key over %d or value over %d characters", ref, k, maxRequiresKey, maxRequiresVal)
			}
			rel.Requires[k] = s
		}
	}
	var meta map[string]string
	if raw, present := m["metadata"]; present && raw != nil {
		mm, ok := raw.(map[string]any)
		if !ok {
			return rel, invalid("%s: metadata must be an object of strings, got %s", ref, jsonKind(raw))
		}
		meta = map[string]string{}
		for k, mv := range mm {
			s, ok := mv.(string)
			if !ok {
				return rel, invalid("%s: metadata[%q] must be a string, got %s", ref, k, jsonKind(mv))
			}
			if len(k) > maxMetaKey || len(s) > maxMetaVal {
				return rel, invalid("%s: metadata[%q]: key over %d or value over %d characters", ref, k, maxMetaKey, maxMetaVal)
			}
			for _, pre := range reservedMetadataPrefixes {
				if strings.HasPrefix(k, pre) {
					return rel, invalid("%s: metadata key %q is reserved (keys under %s are kuberik's)", ref, k, strings.Join(reservedMetadataPrefixes, " and "))
				}
			}
			meta[k] = s
		}
	}
	if raw, present := m["rollbackBarrier"]; present && raw != nil {
		b, ok := raw.(bool)
		if !ok {
			return rel, invalid("%s: rollbackBarrier must be a boolean, got %s", ref, jsonKind(raw))
		}
		if b {
			if meta == nil {
				meta = map[string]string{}
			}
			meta[BarrierKey] = "true"
		}
	}
	if len(meta) > maxMetadata {
		return rel, invalid("%s: metadata has %d keys (including the barrier key), the limit is %d", ref, len(meta), maxMetadata)
	}
	if len(meta) > 0 {
		rel.Metadata = meta
	}
	return rel, nil
}

// parseCreated reads RFC 3339 or YYYY-MM-DD (midnight UTC).
func parseCreated(s string) (time.Time, bool) {
	if t, err := time.Parse(time.RFC3339, s); err == nil {
		return t.UTC(), true
	}
	if t, err := time.Parse("2006-01-02", s); err == nil {
		return t.UTC(), true
	}
	return time.Time{}, false
}
