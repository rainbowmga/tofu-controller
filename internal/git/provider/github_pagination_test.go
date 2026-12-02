package provider

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"

	"github.com/jenkins-x/go-scm/scm/driver/github"
)

func TestGitHubChangedFilePages(t *testing.T) {
	for _, total := range []int{101, 3000, 3001} {
		t.Run(fmt.Sprint(total), func(t *testing.T) {
			served := 0
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if !strings.HasSuffix(r.URL.Path, "/files") {
					fmt.Fprintf(w, `{"changed_files":%d}`, total)
					return
				}
				page := served/defaultPageSize + 1
				if r.URL.Query().Get("page") != fmt.Sprint(page) {
					t.Errorf("unexpected page %s", r.URL.RawQuery)
				}
				count := min(defaultPageSize, min(total, 3000)-served)
				files := make([]map[string]string, count)
				for i := range files {
					files[i] = map[string]string{"filename": fmt.Sprintf("f-%d", served+i)}
				}
				served += count
				if served < min(total, 3000) {
					w.Header().Set("Link", fmt.Sprintf(`<http://%s%s?page=%d>; rel="next"`, r.Host, r.URL.Path, page+1))
				}
				if err := json.NewEncoder(w).Encode(files); err != nil {
					t.Error(err)
				}
			}))
			defer server.Close()
			client, err := github.New(server.URL)
			if err != nil {
				t.Fatal(err)
			}
			p := GitHubProvider{client: client}
			changes, err := p.ListPullRequestChanges(t.Context(), PullRequest{Repository: Repository{Org: "rainbow", Name: "fleet"}, Number: 1})
			if total > 3000 {
				if err == nil || changes != nil {
					t.Fatal("truncated changes accepted")
				}
			} else if err != nil || len(changes) != total || changes[total-1].Path != fmt.Sprintf("f-%d", total-1) {
				t.Fatalf("got %d changes, err %v", len(changes), err)
			}
		})
	}
}

func TestGitHubIncompleteOpenPRListCannotDriveCleanup(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		page, err := strconv.Atoi(r.URL.Query().Get("page"))
		if err != nil {
			t.Error(err)
		}
		w.Header().Set("Link", fmt.Sprintf(`<http://%s%s?page=%d>; rel="next"`, r.Host, r.URL.Path, page+1))
		fmt.Fprint(w, "[]")
	}))
	defer server.Close()
	client, err := github.New(server.URL)
	if err != nil {
		t.Fatal(err)
	}
	p := GitHubProvider{client: client}
	prs, err := p.ListPullRequests(t.Context(), Repository{Org: "rainbow", Name: "fleet"})
	if err == nil || prs != nil {
		t.Fatal("incomplete PR list accepted")
	}
}
