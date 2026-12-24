package http_test

import (
	"encoding/json"
	"net/http"
	"net/url"
	"strings"
	"testing"
)

// FuzzDefineStandardBody: ANY request body on POST /standards never produces a 5xx (a caller mistake is a 400 or a
// 422 problem, never an internal error) and every refusal is an RFC 7807 problem whose status matches. An accepted
// definition (201) round-trips: reading the same scope back answers the identical standard.
func FuzzDefineStandardBody(f *testing.F) {
	f.Add(`{"taskType":"PICK","expectedSeconds":45}`)
	f.Add(`{"taskType":"PICK","expectedSeconds":45,"travelComponentSeconds":10}`)
	f.Add(`{"taskType":"PICK","expectedSeconds":45,"travelComponentSeconds":46}`)
	f.Add(`{"taskType":"PACK","handlingUnit":"CASE","expectedSeconds":30,"teamLift":{"thresholdG":15000,"expectedSeconds":50}}`)
	f.Add(`{"taskType":"PACK","handlingUnit":"EACH","expectedSeconds":30,"teamLift":{"thresholdG":1,"expectedSeconds":1}}`)
	f.Add(`{"taskType":"SLAM","siteCode":"DC-01","expectedSeconds":9}`)
	f.Add(`{"taskType":"SLAM","siteCode":"has space","expectedSeconds":9}`)
	f.Add(`{"taskType":"pick","expectedSeconds":1}`)
	f.Add(`{"taskType":"PICK","expectedSeconds":0}`)
	f.Add(`{"taskType":"PICK","expectedSeconds":-9223372036854775808}`)
	f.Add(`{"taskType":"PICK","expectedSeconds":9223372036854775808}`)
	f.Add(`{}`)
	f.Add(`[]`)
	f.Add(`null`)
	f.Add(``)
	f.Add(`{"taskType":`)
	f.Fuzz(func(t *testing.T, body string) {
		e := newTestEnv(t, now)
		rec := e.do(t, http.MethodPost, "/standards", body)
		switch rec.Code {
		case http.StatusCreated:
			checkDefinedStandardReadsBack(t, e, body, rec.Body.Bytes())
		case http.StatusBadRequest, http.StatusUnprocessableEntity:
			assertProblem(t, rec, rec.Code)
		default:
			t.Fatalf("POST /standards %q answered %d (%s), want 201, 400 or 422", body, rec.Code, rec.Body.String())
		}
	})
}

func checkDefinedStandardReadsBack(t *testing.T, e *testEnv, body string, created []byte) {
	t.Helper()
	var std fuzzStandardBody
	if err := json.Unmarshal(created, &std); err != nil {
		t.Fatalf("201 body %s is not a standard: %v", created, err)
	}
	if std.ExpectedSeconds <= 0 || std.EffectiveFrom == "" || std.EffectiveTo != nil {
		t.Fatalf("request %q created a standard that is not open and positive: %s", body, created)
	}
	if std.TravelComponentSeconds != nil && (*std.TravelComponentSeconds < 0 || *std.TravelComponentSeconds > std.ExpectedSeconds) {
		t.Fatalf("request %q created travel %d outside [0, %d]", body, *std.TravelComponentSeconds, std.ExpectedSeconds)
	}
	if std.TeamLift != nil && (std.HandlingUnit != "CASE" || std.TeamLift.ThresholdG <= 0 || std.TeamLift.ExpectedSeconds <= 0 || std.TeamLift.Operators != 2) {
		t.Fatalf("request %q: invalid team lift %s", body, created)
	}
	q := url.Values{}
	q.Set("handlingUnit", std.HandlingUnit)
	q.Set("siteCode", std.SiteCode)
	rec := e.do(t, http.MethodGet, "/standards/"+std.TaskType+"?"+q.Encode(), "")
	if rec.Code != http.StatusOK {
		t.Fatalf("created standard %s was not readable back: %d %s", created, rec.Code, rec.Body.String())
	}
	if got, want := strings.TrimSpace(rec.Body.String()), strings.TrimSpace(string(created)); got != want {
		t.Fatalf("read back %s, created %s", got, want)
	}
}

type fuzzStandardBody struct {
	TaskType               string  `json:"taskType"`
	ExpectedSeconds        int64   `json:"expectedSeconds"`
	TravelComponentSeconds *int64  `json:"travelComponentSeconds"`
	EffectiveFrom          string  `json:"effectiveFrom"`
	EffectiveTo            *string `json:"effectiveTo"`
	HandlingUnit           string  `json:"handlingUnit"`
	TeamLift               *struct {
		ThresholdG      int64 `json:"thresholdG"`
		ExpectedSeconds int64 `json:"expectedSeconds"`
		Operators       int   `json:"operators"`
	} `json:"teamLift"`
	SiteCode string `json:"siteCode"`
}

// FuzzReadRoutes: any path-segment / query combination on the read endpoints never produces a 5xx. A task type that
// is not exactly PICK, PACK or SLAM is a 400 problem; an unknown associate is a 404 problem; a malformed window
// degrades to the default instead of failing.
func FuzzReadRoutes(f *testing.F) {
	f.Add("PICK", "assoc-1", "1h", "CASE", "DC-01")
	f.Add("pick", "", "banana", "INNER", "a b")
	f.Add("SLAM", "assoc-1", "-5m", "", "")
	f.Add("PACK", "x", "9999999999h", "PALLET", "é")
	f.Fuzz(func(t *testing.T, taskType, associate, window, unit, site string) {
		e := newTestEnv(t, now)
		q := url.Values{"window": {window}, "handlingUnit": {unit}, "siteCode": {site}}.Encode()
		for _, p := range []string{
			"/standards/" + url.PathEscape(taskType) + "?" + q,
			"/task-types/" + url.PathEscape(taskType) + "/performance",
			"/task-types/" + url.PathEscape(taskType) + "/utilization?" + q,
			"/associates/" + url.PathEscape(associate) + "/scorecard",
			"/associates/" + url.PathEscape(associate) + "/utilization?" + q,
		} {
			if _, err := http.NewRequest(http.MethodGet, p, nil); err != nil {
				t.Skip() // not a requestable target
			}
			rec := e.do(t, http.MethodGet, p, "")
			if rec.Code >= 500 {
				t.Fatalf("GET %s answered %d (%s)", p, rec.Code, rec.Body.String())
			}
			if rec.Code >= 400 {
				assertProblem(t, rec, rec.Code)
			}
		}
	})
}
