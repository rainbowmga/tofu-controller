package provider

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"sort"
	"strings"
	"time"

	"github.com/bradleyfalzon/ghinstallation/v2"
	"github.com/go-logr/logr"
	"github.com/jenkins-x/go-scm/scm"
	"github.com/jenkins-x/go-scm/scm/driver/github"
	"github.com/jenkins-x/go-scm/scm/factory"
)

type GitHubProvider struct {
	log       logr.Logger
	apiToken  string
	hostname  string
	appConfig *GitHubAppConfig
	client    *scm.Client
}

func (p *GitHubProvider) ListPullRequestChanges(ctx context.Context, pr PullRequest) ([]Change, error) {
	changes := []Change{}

	opts := scm.ListOptions{Page: 1, Size: defaultPageSize}
	for {
		changeList, res, err := p.client.PullRequests.ListChanges(ctx, pr.Repository.String(), pr.Number, &opts)
		if err != nil {
			return nil, fmt.Errorf("listing changed files for PR %d: %w", pr.Number, err)
		}
		for _, change := range changeList {
			changes = append(changes, Change{
				Path:         change.Path,
				PreviousPath: change.PreviousPath,
				Patch:        change.Patch,
				Sha:          change.Sha,
				Additions:    change.Additions,
				Deletions:    change.Deletions,
				Changes:      change.Changes,
				Added:        change.Added,
				Renamed:      change.Renamed,
				Deleted:      change.Deleted,
			})
		}

		if res.Page.Next == 0 {
			break
		}
		if res.Page.Next <= opts.Page || opts.Page >= maxPages {
			return nil, fmt.Errorf("incomplete changed-file list for PR %d", pr.Number)
		}
		opts.Page = res.Page.Next
	}
	// GitHub stops serving files at 3,000, even if more changed.
	if len(changes) >= 3000 {
		res, err := p.client.Do(ctx, &scm.Request{Method: http.MethodGet, Path: fmt.Sprintf("repos/%s/pulls/%d", pr.Repository.String(), pr.Number)})
		if err != nil {
			return nil, err
		}
		defer res.Body.Close()
		var detail struct {
			ChangedFiles int `json:"changed_files"`
		}
		if res.Status != http.StatusOK {
			return nil, fmt.Errorf("checking file count for PR %d: HTTP %d", pr.Number, res.Status)
		}
		if err := json.NewDecoder(res.Body).Decode(&detail); err != nil {
			return nil, err
		}
		if detail.ChangedFiles != len(changes) {
			return nil, fmt.Errorf("PR %d lists %d of %d changed files", pr.Number, len(changes), detail.ChangedFiles)
		}
	}

	return changes, nil
}

// GetPullRequest fetches one pull request. Unlike the list, this makes GitHub
// compute the merge of the pull request and report whether it conflicts.
func (p *GitHubProvider) GetPullRequest(ctx context.Context, repo Repository, number int) (PullRequest, error) {
	pr, _, err := p.client.PullRequests.Find(ctx, repo.String(), number)
	if err != nil {
		return PullRequest{}, fmt.Errorf("failed to get pull request %d: %w", number, err)
	}
	return githubPullRequest(repo, pr), nil
}

func (p *GitHubProvider) CommitsBehindBase(ctx context.Context, pr PullRequest) (int, error) {
	if pr.BaseBranch == "" || pr.HeadSha == "" {
		return 0, nil
	}
	res, err := p.client.Do(ctx, &scm.Request{
		Method: http.MethodGet,
		Path:   fmt.Sprintf("repos/%s/compare/%s...%s", pr.Repository.String(), pr.BaseBranch, pr.HeadSha),
	})
	if err != nil {
		return 0, fmt.Errorf("failed to compare pull request %d with %s: %w", pr.Number, pr.BaseBranch, err)
	}
	defer res.Body.Close()
	if res.Status >= 300 {
		return 0, fmt.Errorf("failed to compare pull request %d with %s: status %d", pr.Number, pr.BaseBranch, res.Status)
	}
	var out struct {
		BehindBy int `json:"behind_by"`
	}
	if err := json.NewDecoder(res.Body).Decode(&out); err != nil {
		return 0, fmt.Errorf("failed to decode the comparison of pull request %d: %w", pr.Number, err)
	}
	return out.BehindBy, nil
}

// compareFileLimit is how many files GitHub lists for a comparison at most.
const compareFileLimit = 300

func (p *GitHubProvider) ChangedPaths(ctx context.Context, repo Repository, base, head string) ([]string, error) {
	res, err := p.client.Do(ctx, &scm.Request{
		Method: http.MethodGet,
		// per_page bounds the commits listed; the files are listed whole.
		Path: fmt.Sprintf("repos/%s/compare/%s...%s?per_page=1", repo.String(), base, head),
	})
	if err != nil {
		return nil, fmt.Errorf("failed to compare %s with %s: %w", base, head, err)
	}
	defer res.Body.Close()
	if res.Status >= 300 {
		return nil, fmt.Errorf("failed to compare %s with %s: status %d", base, head, res.Status)
	}
	var out struct {
		Files []struct {
			Filename         string `json:"filename"`
			PreviousFilename string `json:"previous_filename"`
		} `json:"files"`
	}
	if err := json.NewDecoder(res.Body).Decode(&out); err != nil {
		return nil, fmt.Errorf("failed to decode the comparison of %s with %s: %w", base, head, err)
	}
	if len(out.Files) >= compareFileLimit {
		return nil, ErrChangesUnavailable
	}
	var paths []string
	for _, f := range out.Files {
		if f.Filename != "" {
			paths = append(paths, f.Filename)
		}
		if f.PreviousFilename != "" {
			paths = append(paths, f.PreviousFilename)
		}
	}
	return paths, nil
}

func githubPullRequest(repo Repository, pr *scm.PullRequest) PullRequest {
	return PullRequest{
		Repository:  repo,
		Number:      pr.Number,
		BaseBranch:  pr.Base.Ref,
		HeadBranch:  pr.Head.Ref,
		BaseSha:     pr.Base.Sha,
		HeadSha:     pr.Head.Sha,
		Closed:      pr.Closed,
		Link:        pr.Link,
		MergeRef:    fmt.Sprintf("refs/pull/%d/merge", pr.Number),
		MergeSha:    pr.MergeSha,
		Conflicting: pr.MergeableState == scm.MergeableStateConflicting,
	}
}

func (p *GitHubProvider) ListPullRequests(ctx context.Context, repo Repository) ([]PullRequest, error) {
	var prs []PullRequest

	opts := scm.PullRequestListOptions{Page: 1, Size: defaultPageSize}
	for {
		prList, res, err := p.client.PullRequests.List(ctx, repo.String(), &opts)
		if err != nil {
			return nil, fmt.Errorf("failed to list pull requests: %w", err)
		}

		for _, pr := range prList {
			prs = append(prs, githubPullRequest(repo, pr))
		}

		if res.Page.Next == 0 {
			break
		}
		if opts.Page >= maxPages || res.Page.Next <= opts.Page {
			return nil, fmt.Errorf("incomplete open PR list for %s", repo.String())
		}
		opts.Page = res.Page.Next
	}

	return prs, nil
}

func (p *GitHubProvider) AddCommentToPullRequest(ctx context.Context, pr PullRequest, body []byte) (*Comment, error) {
	comment, _, err := p.client.Issues.CreateComment(ctx, pr.Repository.String(), pr.Number, &scm.CommentInput{
		Body: string(body),
	})
	if err != nil {
		return nil, fmt.Errorf("failed to add comment to pull request: %w", err)
	}

	return &Comment{
		ID:   comment.ID,
		Link: comment.Link,
	}, nil
}

func (p *GitHubProvider) GetLastComments(ctx context.Context, pr PullRequest, since time.Time) ([]*Comment, error) {
	var allComments []*scm.Comment

	opts := scm.ListOptions{Page: 1, Size: defaultPageSize}
	for {
		comments, res, err := p.client.Issues.ListComments(ctx, pr.Repository.String(), pr.Number, &opts)
		if err != nil {
			return nil, fmt.Errorf("failed to list pull request comments: %w", err)
		}

		allComments = append(allComments, comments...)

		if res.Page.Next == 0 || opts.Page >= maxPages {
			break
		}
		opts.Page = res.Page.Next
	}

	if len(allComments) == 0 {
		return nil, nil
	}

	sort.Slice(allComments, func(i, j int) bool {
		return allComments[i].Created.After(allComments[j].Created)
	})

	var commentsSince []*Comment
	for _, comment := range allComments {
		if comment.Created.After(since) {
			commentsSince = append(commentsSince, &Comment{
				ID:   comment.ID,
				Link: comment.Link,
				Body: comment.Body,
			})
		}
	}

	return commentsSince, nil
}

func (p *GitHubProvider) UpdateCommentOfPullRequest(ctx context.Context, pr PullRequest, commentID int, body []byte) error {
	// tf-controller plan output:
	comment, _, err := p.client.Issues.FindComment(ctx, pr.Repository.String(), pr.Number, commentID)

	// if comment not found, scm.ErrNotFound
	if err != nil {
		if errors.Is(err, scm.ErrNotFound) {
			_, _, err = p.client.Issues.CreateComment(ctx, pr.Repository.String(), pr.Number, &scm.CommentInput{
				Body: string(body),
			})
		}

		return err
	}

	// if comment already contains hcl code block
	if strings.Contains(comment.Body, "```hcl") {
		// create new comment
		_, _, err := p.client.Issues.CreateComment(ctx, pr.Repository.String(), pr.Number, &scm.CommentInput{
			Body: string(body),
		})

		return err
	}

	// else update body to the placeholder comment
	_, _, err = p.client.Issues.EditComment(ctx, pr.Repository.String(), pr.Number, commentID, &scm.CommentInput{
		Body: string(body),
	})

	return err
}

func (p *GitHubProvider) SetLogger(log logr.Logger) error {
	p.log = log

	return nil
}

func (p *GitHubProvider) SetToken(tokenType, token string) error {
	switch tokenType {
	case APITokenType:
		p.apiToken = token
	default:
		return fmt.Errorf("unknown token type: %s", tokenType)
	}

	return nil
}

func (p *GitHubProvider) SetHostname(hostname string) error {
	p.hostname = hostname

	return nil
}

func (p *GitHubProvider) Setup() error {
	if p.hostname == "" {
		p.hostname = "github.com"
	}

	serverURL := fmt.Sprintf("https://%s", p.hostname)

	// GitHub App authentication: uses a short-lived installation token
	// that is automatically refreshed by the ghinstallation transport.
	if p.appConfig != nil {
		transport, err := ghinstallation.New(
			http.DefaultTransport,
			p.appConfig.AppID,
			p.appConfig.InstallationID,
			p.appConfig.PrivateKey,
		)
		if err != nil {
			return fmt.Errorf("failed to create github app transport: %w", err)
		}

		apiURL := "https://api.github.com"
		if p.hostname != "github.com" {
			apiURL = serverURL + "/api/v3"
			transport.BaseURL = apiURL
		}

		p.client, err = github.New(apiURL)
		if err != nil {
			return fmt.Errorf("failed to create github client: %w", err)
		}
		p.client.Client = &http.Client{Transport: transport}

		return nil
	}

	// API token authentication (PAT or fine-grained token).
	if p.apiToken == "" {
		return fmt.Errorf("missing required option: Token or GitHubApp config")
	}

	var err error
	p.client, err = factory.NewClient("github", serverURL, p.apiToken)
	if err != nil {
		return fmt.Errorf("failed to create github client: %w", err)
	}

	return nil
}

func newGitHubProvider() *GitHubProvider {
	return &GitHubProvider{
		log: logr.Discard(),
	}
}
