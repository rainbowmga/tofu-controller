package polling

import (
	"encoding/json"
	"fmt"
	"sort"
	"strings"
	"unicode/utf8"

	"github.com/flux-iac/tofu-controller/internal/git/provider"
)

type reportRevision struct {
	Head    string
	Base    string
	Command int
	Paused  string
	Behind  int
	// Applied holds, per planned stack, the digest of the planned fields of
	// the in-cluster object when the stack was planned, so a later base move
	// that changes the merged manifests of the stack is noticed.
	Applied map[string]string
}

type planReport struct {
	reportRevision
	sections map[string]string
}

const stackMarker = "\n<!-- stack: "

func parseReport(body string) (planReport, error) {
	r := planReport{sections: map[string]string{}}
	header, rest, ok := strings.Cut(body, " -->\n")
	if !ok || !strings.HasPrefix(header, provider.ReportMarker) {
		return r, fmt.Errorf("invalid planner report header")
	}
	if err := json.Unmarshal([]byte(strings.TrimPrefix(header, provider.ReportMarker)), &r.reportRevision); err != nil {
		return r, err
	}
	for _, section := range strings.Split(rest, stackMarker)[1:] {
		key, body, ok := strings.Cut(section, " -->\n")
		if !ok {
			return r, fmt.Errorf("invalid stack section")
		}
		r.sections[key] = body
	}
	return r, nil
}

func (r *planReport) body() string {
	meta, _ := json.Marshal(r.reportRevision)
	var b strings.Builder
	fmt.Fprintf(&b, "%s%s -->\n## Branch planner\n\nPR head `%s` · base `%s`\n", provider.ReportMarker, meta, shortSha(r.Head), shortSha(r.Base))
	if r.Paused != "" {
		fmt.Fprintf(&b, "\n**STALE — %s** Planning is paused. Comment `!replan` to request a new plan.\n", r.Paused)
	}
	if r.Behind > 0 {
		fmt.Fprintf(&b, "\nThe planned head was %d commit(s) behind its base. Update the branch for a plan of what merging would apply.\n", r.Behind)
	}
	keys := make([]string, 0, len(r.sections))
	for k := range r.sections {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	if len(keys) == 0 {
		b.WriteString("\nNo stack plans recorded for this revision.\n")
	}
	for i, key := range keys {
		header := stackMarker + key + " -->\n"
		limit := (64000-b.Len())/(len(keys)-i) - len(header)
		body := r.sections[key]
		if len(body) > limit {
			const cut = "\n\n… output truncated."
			end := max(0, limit-len(cut))
			for end > 0 && !utf8.RuneStart(body[end]) {
				end--
			}
			body = body[:end] + cut
		}
		b.WriteString(header)
		b.WriteString(body)
	}
	return b.String()
}

func (r *planReport) section(key, status string) {
	r.sections[key] = "### " + key + "\n\n" + strings.ReplaceAll(status, "<!--", "&lt;!--") + "\n"
}

const pendingStatus = "Planning…"

func (r *planReport) planned(key, applied string) {
	r.section(key, pendingStatus)
	if r.Applied == nil {
		r.Applied = map[string]string{}
	}
	r.Applied[key] = applied
}

func (r *planReport) pending(key string) bool {
	return r.sections[key] == "### "+key+"\n\n"+pendingStatus+"\n"
}
