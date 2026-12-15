package http

import (
	"fmt"
	"strconv"
	"strings"

	"github.com/Masterminds/semver/v3"

	"github.com/kuberik/release-controller/api/v1alpha1"
)

// policy orders releases by their version when the expression returns one, by
// their tag otherwise. It follows the semantics of the oci source (and Flux's
// ImagePolicy): semver within a range, alphabetical, numerical.
type policy struct {
	kind       string
	desc       bool
	constraint *semver.Constraints
}

func newPolicy(p *v1alpha1.OrderPolicy) (*policy, error) {
	if p == nil {
		return nil, fmt.Errorf("policy is required")
	}
	order := func(o string) (bool, error) {
		switch strings.ToUpper(o) {
		case "", "ASC":
			return false, nil
		case "DESC":
			return true, nil
		}
		return false, fmt.Errorf("invalid order %q, must be asc or desc", o)
	}
	switch {
	case p.SemVer != nil:
		c, err := semver.NewConstraint(p.SemVer.Range)
		if err != nil {
			return nil, fmt.Errorf("invalid semver range %q: %w", p.SemVer.Range, err)
		}
		return &policy{kind: kindSemver, constraint: c}, nil
	case p.Alphabetical != nil:
		d, err := order(p.Alphabetical.Order)
		return &policy{kind: "alphabetical", desc: d}, err
	case p.Numerical != nil:
		d, err := order(p.Numerical.Order)
		return &policy{kind: kindNumerical, desc: d}, err
	}
	return nil, fmt.Errorf("policy must set one of semver, alphabetical or numerical")
}

// parseVersion needs three dot-separated parts (as Flux's semver policy and
// rollout-controller's contract parser do): "1.36" is not a version here.
func parseVersion(v string) (*semver.Version, error) {
	if len(strings.SplitN(v, ".", 3)) != 3 {
		return nil, semver.ErrInvalidSemVer
	}
	return semver.NewVersion(v)
}

// key is what the policy orders: the version if the release has one, else the tag.
func key(r v1alpha1.Release) string {
	if r.Version != nil {
		return *r.Version
	}
	return r.Tag
}

// admit reports whether the release is kept. An error fails the whole sync: a
// semver policy needs a strict version on every release; a version outside the
// range is dropped, not an error.
func (p *policy) admit(r v1alpha1.Release) (bool, error) {
	switch p.kind {
	case kindSemver:
		if r.Version == nil {
			return false, fmt.Errorf("the semver policy orders by version and this release has none")
		}
		v, err := parseVersion(*r.Version)
		if err != nil {
			return false, fmt.Errorf("version %q is not a semantic version with three parts", *r.Version)
		}
		return p.constraint.Check(v), nil
	case kindNumerical:
		if _, err := strconv.ParseFloat(key(r), 64); err != nil {
			return false, fmt.Errorf("%q is not a number, the numerical policy needs one", key(r))
		}
	}
	return true, nil
}

// less reports a older than b.
func (p *policy) less(a, b v1alpha1.Release) bool {
	ka, kb := key(a), key(b)
	switch p.kind {
	case kindSemver:
		va, ea := parseVersion(ka)
		vb, eb := parseVersion(kb)
		if ea != nil || eb != nil {
			return false
		}
		return va.LessThan(vb)
	case "alphabetical":
		if p.desc {
			return ka > kb
		}
		return ka < kb
	case kindNumerical:
		fa, ea := strconv.ParseFloat(ka, 64)
		fb, eb := strconv.ParseFloat(kb, 64)
		if ea != nil || eb != nil {
			return false
		}
		if p.desc {
			return fa > fb
		}
		return fa < fb
	}
	return false
}
