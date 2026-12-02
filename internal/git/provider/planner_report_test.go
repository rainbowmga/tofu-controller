package provider

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/jenkins-x/go-scm/scm"
)

func TestPlannerThreadReadsOwnReportAndNewestStandaloneCommand(t *testing.T) {
	requests := 0
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		requests++
		var query struct {
			Query     string
			Variables struct{ Before *string }
		}
		if err := json.NewDecoder(req.Body).Decode(&query); err != nil {
			t.Error(err)
		}
		if req.URL.Path != "/api/graphql" || !strings.Contains(query.Query, "fullDatabaseId") {
			t.Error("wrong GraphQL request")
		}
		nodes := []map[string]any{}
		add := func(id, body string, own bool) {
			nodes = append(nodes, map[string]any{"fullDatabaseId": id, "body": body, "viewerDidAuthor": own})
		}
		if requests == 1 {
			add("6992256324", "!replan", false)
			add("6992256325", ReportMarker+"spoof", false)
			add("6992256326", "Please use `!ack`.", true)
		} else {
			if query.Variables.Before == nil || *query.Variables.Before != "cursor" {
				t.Error("missing pagination cursor")
			}
			add("6992256300", ReportMarker+"original", true)
			add("6992256301", "!ack", false)
		}
		err := json.NewEncoder(w).Encode(map[string]any{"data": map[string]any{"repository": map[string]any{"pullRequest": map[string]any{"comments": map[string]any{
			"nodes": nodes, "pageInfo": map[string]any{"hasPreviousPage": requests == 1, "startCursor": "cursor"},
		}}}}})
		if err != nil {
			t.Error(err)
		}
	}))
	defer server.Close()
	git := GitHubProvider{hostname: strings.TrimPrefix(server.URL, "https://"), client: &scm.Client{Client: server.Client()}}
	thread, err := git.PlannerThread(t.Context(), PullRequest{Number: 397})
	if err != nil || thread.Report == nil || thread.Report.ID != 6992256300 || thread.CommandID != 6992256324 || thread.Command != "!replan" || requests != 2 {
		t.Fatalf("unexpected thread %+v, error %v, requests %d", thread, err, requests)
	}
}
