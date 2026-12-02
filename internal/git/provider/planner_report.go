package provider

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"

	"github.com/jenkins-x/go-scm/scm"
)

// PlannerThread contains the planner's own report and the newest standalone
// command. Both survive a restart, including when the PR has hundreds of comments.
type PlannerThread struct {
	Report    *Comment
	Command   string
	CommandID int
}

const ReportMarker = "<!-- rainbow-branch-planner "

type ReportProvider interface {
	PlannerThread(context.Context, PullRequest) (PlannerThread, error)
	WritePlannerReport(context.Context, PullRequest, int, string) (int, error)
}

func (p *GitHubProvider) PlannerThread(ctx context.Context, pr PullRequest) (PlannerThread, error) {
	const query = `query($owner:String!, $repo:String!, $number:Int!, $before:String) {
	  repository(owner:$owner,name:$repo) { pullRequest(number:$number) { comments(last:100,before:$before) {
	    nodes { fullDatabaseId viewerDidAuthor body }
	    pageInfo { hasPreviousPage startCursor }
	  } } }
	}`
	url := "https://api.github.com/graphql"
	if p.hostname != "github.com" && p.hostname != "" {
		url = "https://" + p.hostname + "/api/graphql"
	}
	var thread PlannerThread
	var before *string
	for {
		vars := map[string]any{"owner": pr.Repository.Org, "repo": pr.Repository.Name, "number": pr.Number, "before": before}
		payload, err := json.Marshal(map[string]any{"query": query, "variables": vars})
		if err != nil {
			return thread, err
		}
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(payload))
		if err != nil {
			return thread, err
		}
		req.Header.Set("Content-Type", "application/json")
		res, err := p.client.Client.Do(req)
		if err != nil {
			return thread, err
		}
		var page struct {
			Data struct {
				Repository struct {
					PullRequest *struct {
						Comments struct {
							Nodes []struct {
								DatabaseID      int `json:"fullDatabaseId,string"`
								ViewerDidAuthor bool
								Body            string
							}
							PageInfo struct {
								HasPreviousPage bool
								StartCursor     string
							}
						}
					}
				}
			}
			Errors []struct{ Message string }
		}
		err = json.NewDecoder(res.Body).Decode(&page)
		res.Body.Close()
		if err != nil {
			return thread, err
		}
		if res.StatusCode != http.StatusOK || len(page.Errors) > 0 || page.Data.Repository.PullRequest == nil {
			return thread, fmt.Errorf("reading planner thread: HTTP %d, %v", res.StatusCode, page.Errors)
		}
		comments := page.Data.Repository.PullRequest.Comments
		for i := len(comments.Nodes) - 1; i >= 0; i-- {
			c := comments.Nodes[i]
			if c.ViewerDidAuthor && strings.HasPrefix(c.Body, ReportMarker) {
				thread.Report = &Comment{ID: c.DatabaseID, Body: c.Body}
				return thread, nil
			}
			command := strings.TrimSpace(c.Body)
			if thread.CommandID == 0 && (command == "!replan" || command == "!ack") {
				thread.CommandID = c.DatabaseID
				thread.Command = command
			}
		}
		if !comments.PageInfo.HasPreviousPage {
			return thread, nil
		}
		before = &comments.PageInfo.StartCursor
	}
}

func (p *GitHubProvider) WritePlannerReport(ctx context.Context, pr PullRequest, id int, body string) (int, error) {
	if id == 0 {
		comment, err := p.AddCommentToPullRequest(ctx, pr, []byte(body))
		if err != nil {
			return 0, err
		}
		return comment.ID, nil
	}
	_, _, err := p.client.Issues.EditComment(ctx, pr.Repository.String(), pr.Number, id, &scm.CommentInput{Body: body})
	return id, err
}
