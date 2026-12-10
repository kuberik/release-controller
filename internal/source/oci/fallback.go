package oci

import (
	"context"
	"encoding/json"
	"io"
	"time"

	"github.com/google/go-containerregistry/pkg/crane"
	"github.com/google/go-containerregistry/pkg/name"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// Most builds do not annotate the top level of what they push. A stock
// docker/metadata-action + build-push-action image is an index (buildx adds a
// provenance attestation) whose only metadata is in the platform manifest's
// annotations, if annotations are passed at all, and in the image config
// labels, which metadata-action always sets. jib and buildpacks set labels
// only. fillFromImage reads those two places when the top level lacks a
// revision or source.
//
// Precedence per field: top-level annotations, then the platform manifest's
// annotations, then config labels. version, requires and rollback-barrier
// stay annotation-only at the top level: version is the RolloutDependency
// contract version (metadata-action's version label is the branch name, which
// would block consumers), and a label inherited from a base image must not
// declare a requirement or a barrier.

const (
	mtOCIIndex         = "application/vnd.oci.image.index.v1+json"
	mtDockerList       = "application/vnd.docker.distribution.manifest.list.v2+json"
	mtOCIConfig        = "application/vnd.oci.image.config.v1+json"
	mtDockerConfig     = "application/vnd.docker.container.image.v1+json"
	attestationRefType = "vnd.docker.reference.type"
	// maxConfigBytes bounds the config blob read; image configs are a few KiB.
	maxConfigBytes = 1 << 20
)

// fillFromImage completes md's descriptive fields (revision, source, title,
// description, created) from the platform manifest and image config.
// It costs at most two registry reads (child manifest, config blob) and none
// when the top level already has a revision and source. Read failures leave
// md as it is.
func (s *Source) fillFromImage(ctx context.Context, ref name.Reference, raw []byte, opts []crane.Option, md *metadata) {
	if md.Revision != nil && md.Source != nil {
		return
	}
	img, repo := raw, ref.Context()
	if isIndex(raw) {
		d, ok := platformChild(raw)
		if !ok {
			return
		}
		child := repo.Digest(d)
		b, err := crane.Manifest(child.String(), opts...)
		if err != nil {
			return
		}
		if cm, err := parseManifest(b, child.String()); err == nil {
			md.fillDescriptive(cm)
		}
		img = b
		if md.Revision != nil && md.Source != nil {
			return
		}
	}
	cfg := configDigest(img)
	if cfg == "" {
		return
	}
	layer, err := crane.PullLayer(repo.Digest(cfg).String(), opts...)
	if err != nil {
		return
	}
	rc, err := layer.Compressed()
	if err != nil {
		return
	}
	defer rc.Close()
	var config struct {
		Config struct {
			Labels map[string]string `json:"Labels"`
		} `json:"config"`
	}
	if err := json.NewDecoder(io.LimitReader(rc, maxConfigBytes)).Decode(&config); err != nil {
		return
	}
	md.fillDescriptive(labelMetadata(config.Config.Labels))
}

// fillDescriptive sets every descriptive field of md that is unset from o.
// Version is not descriptive: it is the contract version.
func (md *metadata) fillDescriptive(o metadata) {
	for _, f := range []struct{ dst, src **string }{
		{&md.Revision, &o.Revision}, {&md.Source, &o.Source},
		{&md.Title, &o.Title}, {&md.Description, &o.Description},
	} {
		if *f.dst == nil {
			*f.dst = *f.src
		}
	}
	if md.Created == nil {
		md.Created = o.Created
	}
}

// labelMetadata reads the descriptive org.opencontainers.image.* keys from
// config labels.
func labelMetadata(labels map[string]string) metadata {
	get := func(k string) *string {
		if v := labels["org.opencontainers.image."+k]; v != "" {
			return &v
		}
		return nil
	}
	md := metadata{
		Revision:    get("revision"),
		Source:      get("source"),
		Title:       get("title"),
		Description: get("description"),
	}
	if c := get("created"); c != nil {
		if t, err := time.Parse(time.RFC3339, *c); err == nil {
			md.Created = &metav1.Time{Time: t}
		}
	}
	return md
}

type indexJSON struct {
	MediaType string `json:"mediaType"`
	Manifests []struct {
		MediaType   string            `json:"mediaType"`
		Digest      string            `json:"digest"`
		Annotations map[string]string `json:"annotations"`
		Platform    *struct {
			OS string `json:"os"`
		} `json:"platform"`
	} `json:"manifests"`
	Config struct {
		MediaType string `json:"mediaType"`
		Digest    string `json:"digest"`
	} `json:"config"`
}

func isIndex(raw []byte) bool {
	var ix indexJSON
	if json.Unmarshal(raw, &ix) != nil {
		return false
	}
	return ix.MediaType == mtOCIIndex || ix.MediaType == mtDockerList || (ix.MediaType == "" && len(ix.Manifests) > 0)
}

// platformChild is the first image manifest of an index that is not an
// attestation (buildx marks those with vnd.docker.reference.type and
// platform unknown/unknown). Any platform will do: the metadata is the same.
func platformChild(raw []byte) (string, bool) {
	var ix indexJSON
	if json.Unmarshal(raw, &ix) != nil {
		return "", false
	}
	for _, d := range ix.Manifests {
		if d.Annotations[attestationRefType] != "" || (d.Platform != nil && d.Platform.OS == "unknown") {
			continue
		}
		if d.MediaType == mtOCIIndex || d.MediaType == mtDockerList {
			continue
		}
		return d.Digest, d.Digest != ""
	}
	return "", false
}

// configDigest is the digest of an image manifest's config blob, or "" when
// the config is not an image config (an OCI artifact's config has no labels).
func configDigest(raw []byte) string {
	var mf indexJSON
	if json.Unmarshal(raw, &mf) != nil {
		return ""
	}
	if mf.Config.MediaType != mtOCIConfig && mf.Config.MediaType != mtDockerConfig {
		return ""
	}
	return mf.Config.Digest
}
