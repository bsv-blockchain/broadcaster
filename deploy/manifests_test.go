package deploy

import (
	"errors"
	"io/fs"
	"os"
	"regexp"
	"slices"
	"strings"
	"testing"

	"go.yaml.in/yaml/v3"
)

const (
	broadcasterImage = "ghcr.io/bsv-blockchain/broadcaster"
	kustomization    = "Kustomization"
)

var (
	// workloadImageRef captures the tag of each broadcaster image line.
	workloadImageRef = regexp.MustCompile(`(?m)^\s*image:\s*ghcr\.io/bsv-blockchain/broadcaster:(\S+)\s*$`)
	// publishedImageTag matches the tags .github/workflows/build.yml pushes:
	// latest (main), a vX.Y.Z release tag, or the full commit SHA.
	publishedImageTag = regexp.MustCompile(`^(latest|v\d+\.\d+\.\d+|[0-9a-f]{40})$`)
	imageDigest       = regexp.MustCompile(`^sha256:[0-9a-f]{64}$`)
)

// readManifests returns every *.yaml file in this package directory, keyed by
// name. DirFS + fs.ReadFile keeps the path inside this directory; os.ReadFile
// on a glob result trips gosec G304 even though the names are not
// attacker-controlled.
func readManifests(t *testing.T) (fs.FS, map[string]string) {
	t.Helper()
	root := os.DirFS(".")
	names, err := fs.Glob(root, "*.yaml")
	if err != nil {
		t.Fatalf("glob deploy yaml: %v", err)
	}
	if len(names) == 0 {
		t.Fatal("no deploy yaml files found; test must run from the deploy directory")
	}
	manifests := make(map[string]string, len(names))
	for _, name := range names {
		body, err := fs.ReadFile(root, name)
		if err != nil {
			t.Fatalf("read %s: %v", name, err)
		}
		manifests[name] = string(body)
	}
	return root, manifests
}

// BSV Broadcaster workload manifests must use the env names Viper actually
// binds (store.aerospike.* → BSV_BROADCASTER_STORE_AEROSPIKE_*) and the
// :latest tag main publishes, so a plain `kubectl apply -f deploy/` pulls an
// image that matches these manifests. Pinning belongs in deploy/Kustomization,
// not in individual files. Issues #92 and #93.
func TestBroadcasterWorkloadManifests(t *testing.T) {
	_, manifests := readManifests(t)

	var workloads int
	for name, text := range manifests {
		if strings.Contains(text, "BSV_BROADCASTER_AEROSPIKE_") {
			t.Errorf("%s sets BSV_BROADCASTER_AEROSPIKE_*; Viper binds store.aerospike.* as BSV_BROADCASTER_STORE_AEROSPIKE_*", name)
		}
		if strings.Contains(text, "ghcr.io/galt-tr/") {
			t.Errorf("%s references ghcr.io/galt-tr; CI publishes %s", name, broadcasterImage)
		}
		if !strings.Contains(text, "--mode") {
			continue
		}
		workloads++
		if !strings.Contains(text, "name: BSV_BROADCASTER_STORE_AEROSPIKE_HOSTS") ||
			!strings.Contains(text, "name: BSV_BROADCASTER_STORE_AEROSPIKE_NAMESPACE") {
			t.Errorf("%s is missing BSV_BROADCASTER_STORE_AEROSPIKE_HOSTS or BSV_BROADCASTER_STORE_AEROSPIKE_NAMESPACE", name)
		}
		tags := workloadImageRef.FindAllStringSubmatch(text, -1)
		if len(tags) == 0 {
			t.Errorf("%s image is not %s:<tag>", name, broadcasterImage)
		}
		for _, m := range tags {
			if m[1] != "latest" {
				t.Errorf("%s image tag is %q; ship :latest and pin through the images: entry in deploy/%s", name, m[1], kustomization)
			}
		}
	}
	if workloads < 8 {
		t.Fatalf("found %d broadcaster workload manifests, want at least 8", workloads)
	}
}

// deploy/Kustomization is the opt-in pinning path: `kubectl apply -k deploy/`
// must render exactly the files `kubectl apply -f deploy/` applies, and its
// images: entry must rewrite the broadcaster image to a tag or digest the
// build workflow publishes.
func TestKustomizationPinsBroadcasterImage(t *testing.T) {
	root, manifests := readManifests(t)

	// kubectl apply -f deploy/ reads every .yaml/.yml/.json file, so a
	// kustomization file with one of those extensions would be applied as a
	// resource and fail the plain apply.
	for _, name := range []string{"kustomization.yaml", "kustomization.yml", "kustomization.json"} {
		if _, err := fs.Stat(root, name); !errors.Is(err, fs.ErrNotExist) {
			t.Errorf("deploy/%s exists (stat err %v); keep the extensionless %s so kubectl apply -f deploy/ skips it", name, err, kustomization)
		}
	}
	for _, pattern := range []string{"*.yml", "*.json"} {
		extra, err := fs.Glob(root, pattern)
		if err != nil {
			t.Fatalf("glob %s: %v", pattern, err)
		}
		if len(extra) > 0 {
			t.Errorf("deploy/ holds %v; kubectl apply -f deploy/ applies them but this test and %s only cover *.yaml", extra, kustomization)
		}
	}

	body, err := fs.ReadFile(root, kustomization)
	if err != nil {
		t.Fatalf("read %s: %v", kustomization, err)
	}
	var k struct {
		APIVersion string   `yaml:"apiVersion"`
		Kind       string   `yaml:"kind"`
		Resources  []string `yaml:"resources"`
		Images     []struct {
			Name    string `yaml:"name"`
			NewName string `yaml:"newName"`
			NewTag  string `yaml:"newTag"`
			Digest  string `yaml:"digest"`
		} `yaml:"images"`
	}
	if err := yaml.Unmarshal(body, &k); err != nil {
		t.Fatalf("parse %s: %v", kustomization, err)
	}
	if k.APIVersion != "kustomize.config.k8s.io/v1beta1" || k.Kind != "Kustomization" {
		t.Errorf("%s is %s/%s, want kustomize.config.k8s.io/v1beta1/Kustomization", kustomization, k.APIVersion, k.Kind)
	}

	want := make([]string, 0, len(manifests))
	for name := range manifests {
		want = append(want, name)
	}
	slices.Sort(want)
	got := slices.Clone(k.Resources)
	slices.Sort(got)
	if !slices.Equal(got, want) {
		t.Errorf("%s resources = %v, want every deploy/*.yaml %v so apply -k and apply -f deploy the same set", kustomization, got, want)
	}

	var pins int
	for _, img := range k.Images {
		if img.Name != broadcasterImage {
			continue
		}
		pins++
		if img.NewName != "" {
			t.Errorf("%s rewrites %s to newName %q; CI publishes only %s", kustomization, broadcasterImage, img.NewName, broadcasterImage)
		}
		if img.NewTag == "" && img.Digest == "" {
			t.Errorf("%s images entry for %s sets neither newTag nor digest", kustomization, broadcasterImage)
		}
		if img.NewTag != "" && !publishedImageTag.MatchString(img.NewTag) {
			t.Errorf("%s newTag %q is not latest, a vX.Y.Z release tag, or a 40-character commit SHA", kustomization, img.NewTag)
		}
		if img.Digest != "" && !imageDigest.MatchString(img.Digest) {
			t.Errorf("%s digest %q is not sha256:<64 hex>", kustomization, img.Digest)
		}
	}
	if pins != 1 {
		t.Errorf("%s has %d images entries for %s, want exactly 1", kustomization, pins, broadcasterImage)
	}
}
