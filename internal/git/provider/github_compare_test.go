package provider

import (
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/jenkins-x/go-scm/scm/driver/github"
)

func TestGitHubChangedPaths(t *testing.T) {
	for _, total := range []int{2, compareFileLimit} {
		var requested string
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			requested = r.URL.String()
			files := make([]map[string]string, total)
			for i := range files {
				files[i] = map[string]string{"filename": "apps/pins.env"}
			}
			files[0] = map[string]string{"filename": "tofu/modules/new.tf", "previous_filename": "tofu/modules/old.tf"}
			if err := json.NewEncoder(w).Encode(map[string]any{"ahead_by": 461, "files": files}); err != nil {
				t.Error(err)
			}
		}))
		defer server.Close()
		client, err := github.New(server.URL)
		if err != nil {
			t.Fatal(err)
		}
		p := GitHubProvider{client: client}
		paths, err := p.ChangedPaths(t.Context(), Repository{Org: "rainbow", Name: "fleet"}, "aaa", "bbb")
		if requested != "/repos/rainbow/fleet/compare/aaa...bbb?per_page=1" {
			t.Fatalf("unexpected request %s", requested)
		}
		if total >= compareFileLimit {
			if !errors.Is(err, ErrChangesUnavailable) || paths != nil {
				t.Fatalf("truncated comparison accepted: %v %v", paths, err)
			}
			continue
		}
		if err != nil || len(paths) != 3 || paths[0] != "tofu/modules/new.tf" || paths[1] != "tofu/modules/old.tf" || paths[2] != "apps/pins.env" {
			t.Fatalf("got %v, err %v", paths, err)
		}
	}
}
