package jira

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"

	"github.com/andygrunwald/go-jira"
	"github.com/turbot/steampipe-plugin-sdk/v6/grpc/proto"
	"github.com/turbot/steampipe-plugin-sdk/v6/plugin/transform"

	"github.com/turbot/steampipe-plugin-sdk/v6/plugin"
)

//// TABLE DEFINITION

func tableIssue(_ context.Context) *plugin.Table {
	return &plugin.Table{
		Name:        "jira_issue",
		Description: "Issues help manage code, estimate workload, and keep track of team.",
		Get: &plugin.GetConfig{
			KeyColumns: plugin.AnyColumn([]string{"id", "key"}),
			Hydrate:    getIssue,
		},
		List: &plugin.ListConfig{
			ParentHydrate: listProjects,
			Hydrate:       listIssues,
			// https://support.atlassian.com/jira-service-management-cloud/docs/advanced-search-reference-jql-fields/
			KeyColumns: plugin.KeyColumnSlice{
				{Name: "assignee_account_id", Require: plugin.Optional, Operators: []string{"=", "<>"}},
				{Name: "assignee_display_name", Require: plugin.Optional, Operators: []string{"=", "<>"}},
				{Name: "created", Require: plugin.Optional, Operators: []string{"=", ">", ">=", "<=", "<"}},
				{Name: "creator_account_id", Require: plugin.Optional, Operators: []string{"=", "<>"}},
				{Name: "creator_display_name", Require: plugin.Optional, Operators: []string{"=", "<>"}},
				{Name: "duedate", Require: plugin.Optional, Operators: []string{"=", ">", ">=", "<=", "<"}},
				{Name: "epic_key", Require: plugin.Optional, Operators: []string{"=", "<>"}},
				{Name: "priority", Require: plugin.Optional, Operators: []string{"=", "<>"}},
				{Name: "project_id", Require: plugin.Optional, Operators: []string{"=", "<>"}},
				{Name: "project_key", Require: plugin.Optional, Operators: []string{"=", "<>"}},
				{Name: "project_name", Require: plugin.Optional, Operators: []string{"=", "<>"}},
				{Name: "reporter_account_id", Require: plugin.Optional, Operators: []string{"=", "<>"}},
				{Name: "reporter_display_name", Require: plugin.Optional, Operators: []string{"=", "<>"}},
				{Name: "resolution_date", Require: plugin.Optional, Operators: []string{"=", ">", ">=", "<=", "<"}},
				{Name: "status", Require: plugin.Optional, Operators: []string{"=", "<>"}},
				{Name: "status_category", Require: plugin.Optional, Operators: []string{"=", "<>"}},
				{Name: "type", Require: plugin.Optional, Operators: []string{"=", "<>"}},
				{Name: "updated", Require: plugin.Optional, Operators: []string{"=", ">", ">=", "<=", "<"}},
			},
		},
		Columns: commonColumns([]*plugin.Column{
			// top fields
			{
				Name:        "id",
				Description: "The ID of the issue.",
				Type:        proto.ColumnType_STRING,
				Transform:   transform.FromGo(),
			},
			{
				Name:        "key",
				Description: "The key of the issue.",
				Type:        proto.ColumnType_STRING,
			},
			{
				Name:        "self",
				Description: "The URL of the issue details.",
				Type:        proto.ColumnType_STRING,
			},
			{
				Name:        "project_key",
				Description: "A friendly key that identifies the project.",
				Type:        proto.ColumnType_STRING,
				Transform:   transform.FromField("V3Issue.Fields.Project.Key"),
			},
			{
				Name:        "project_id",
				Description: "A friendly key that identifies the project.",
				Type:        proto.ColumnType_STRING,
				Transform:   transform.FromField("V3Issue.Fields.Project.ID"),
			},
			{
				Name:        "status",
				Description: "Json object containing important subfields info the issue.",
				Type:        proto.ColumnType_STRING,
				Hydrate:     getStatusValue,
				Transform:   transform.FromValue(),
			},
			{
				Name:        "status_category",
				Description: "The status category (Open, In Progress, Done) of the ticket.",
				Type:        proto.ColumnType_STRING,
				Transform:   transform.FromField("V3Issue.Fields.StatusCategory.Name"),
			},
			{
				Name:        "epic_key",
				Description: "The key of the epic to which issue belongs.",
				Type:        proto.ColumnType_STRING,
				Transform:   transform.FromP(extractRequiredField, "epic"),
			},
			{
				Name:        "sprint_ids",
				Description: "The list of ids of the sprint to which issue belongs.",
				Type:        proto.ColumnType_JSON,
				Transform:   transform.From(extractSprintIdsFromDynamicField),
			},
			{
				Name:        "sprint_names",
				Description: "The list of names of the sprint to which issue belongs.",
				Type:        proto.ColumnType_JSON,
				Transform:   transform.From(extractSprintNamesFromDynamicField),
			},

			// other important fields
			{
				Name:        "assignee_account_id",
				Description: "Account Id the user/application that the issue is assigned to work.",
				Type:        proto.ColumnType_STRING,
				Transform:   transform.FromField("V3Issue.Fields.Assignee.AccountID"),
			},
			{
				Name:        "assignee_display_name",
				Description: "Display name the user/application that the issue is assigned to work.",
				Type:        proto.ColumnType_STRING,
				Transform:   transform.FromField("V3Issue.Fields.Assignee.DisplayName"),
			},
			{
				Name:        "creator_account_id",
				Description: "Account Id of the user/application that created the issue.",
				Type:        proto.ColumnType_STRING,
				Transform:   transform.FromField("V3Issue.Fields.Creator.AccountID"),
			},
			{
				Name:        "creator_display_name",
				Description: "Display name of the user/application that created the issue.",
				Type:        proto.ColumnType_STRING,
				Transform:   transform.FromField("V3Issue.Fields.Creator.DisplayName"),
			},
			{
				Name:        "created",
				Description: "Time when the issue was created.",
				Type:        proto.ColumnType_TIMESTAMP,
				Transform:   transform.FromField("V3Issue.Fields.Created").Transform(convertJiraTime),
			},
			{
				Name:        "duedate",
				Description: "Time by which the issue is expected to be completed.",
				Type:        proto.ColumnType_TIMESTAMP,
				Transform:   transform.FromField("V3Issue.Fields.DueDate").NullIfZero().Transform(convertJiraDate),
			},
			{
				Name:        "description",
				Description: "Description of the issue.",
				Type:        proto.ColumnType_STRING,
				Transform:   transform.FromField("V3Issue.Fields.Description").Transform(extractDescription),
			},
			{
				Name:        "type",
				Description: "The name of the issue type.",
				Type:        proto.ColumnType_STRING,
				Transform:   transform.From(getTypeFromFields),
			},
			{
				Name:        "labels",
				Description: "A list of labels applied to the issue.",
				Type:        proto.ColumnType_JSON,
				Transform:   transform.FromField("V3Issue.Fields.Labels"),
			},
			{
				Name:        "priority",
				Description: "Priority assigned to the issue.",
				Type:        proto.ColumnType_STRING,
				Transform:   transform.FromField("V3Issue.Fields.Priority.Name"),
			},
			{
				Name:        "project_name",
				Description: "Name of the project to that issue belongs.",
				Type:        proto.ColumnType_STRING,
				Transform:   transform.FromField("V3Issue.Fields.Project.Name"),
			},
			{
				Name:        "reporter_account_id",
				Description: "Account Id of the user/application issue is reported.",
				Type:        proto.ColumnType_STRING,
				Transform:   transform.FromField("V3Issue.Fields.Reporter.AccountID"),
			},
			{
				Name:        "reporter_display_name",
				Description: "Display name of the user/application issue is reported.",
				Type:        proto.ColumnType_STRING,
				Transform:   transform.FromField("V3Issue.Fields.Reporter.DisplayName"),
			},
			{
				Name:        "resolution_date",
				Description: "Date the issue was resolved.",
				Type:        proto.ColumnType_TIMESTAMP,
				Transform:   transform.FromField("V3Issue.Fields.ResolutionDate").NullIfZero().Transform(convertJiraTime),
			},
			{
				Name:        "summary",
				Description: "Details of the user/application that created the issue.",
				Type:        proto.ColumnType_STRING,
				Transform:   transform.FromField("V3Issue.Fields.Summary"),
			},
			{
				Name:        "updated",
				Description: "Time when the issue was last updated.",
				Type:        proto.ColumnType_TIMESTAMP,
				Transform:   transform.FromField("V3Issue.Fields.Updated").Transform(convertJiraTime),
			},

			// JSON fields
			{
				Name:        "components",
				Description: "List of components associated with the issue.",
				Type:        proto.ColumnType_JSON,
				Transform:   transform.FromField("V3Issue.Fields.Components").Transform(extractComponentIds),
			},
			{
				Name:        "work_log",
				Description: "List of work logs associated with the issue.",
				Type:        proto.ColumnType_JSON,
				Transform:   transform.FromField("V3Issue.Fields.Worklog.Worklogs"),
			},
			{
				Name:        "fields",
				Description: "Json object containing important subfields of the issue.",
				Type:        proto.ColumnType_JSON,
				Transform:   transform.FromField("V3Issue.Fields.RawFields"),
			},
			{
				Name:        "changelog",
				Description: "JSON object containing changelog of the issue.",
				Type:        proto.ColumnType_JSON,
				Hydrate:     getChangelogForIssue,
				Transform:   transform.FromValue(),
			},
			{
				Name:        "tags",
				Type:        proto.ColumnType_JSON,
				Description: "A map of label names associated with this issue, in Steampipe standard format.",
				Transform:   transform.From(getIssueTags),
			},

			// Standard columns
			{
				Name:        "title",
				Description: ColumnDescriptionTitle,
				Type:        proto.ColumnType_STRING,
				Transform:   transform.FromField("Key"),
			},
		}),
	}
}

//// LIST FUNCTION

func listIssues(ctx context.Context, d *plugin.QueryData, h *plugin.HydrateData) (interface{}, error) {
	project := h.Item.(Project)

	// If the requested number of items is less than the paging max limit
	// set the limit to that instead
	queryLimit := d.QueryContext.Limit
	limit := 500
	if d.QueryContext.Limit != nil {
		if *queryLimit < 500 {
			limit = int(*queryLimit)
		}
	}

	projectId := d.EqualsQualString("project_id")
	projectName := d.EqualsQualString("project_name")
	projectKey := d.EqualsQualString("project_key")

	if projectId != "" && projectId != project.ID {
		return nil, nil
	}
	if projectName != "" && projectName != project.Name {
		return nil, nil
	}
	if projectKey != "" && projectKey != project.Key {
		return nil, nil
	}

	jql := ""

	qualJQL := buildJQLQueryFromQuals(d.Quals, d.Table.Columns)

	// Always include project key to avoid unbounded JQL error
	if qualJQL == "" {
		jql = fmt.Sprintf("project=%s", project.Key)
	} else {
		jql = fmt.Sprintf("project=%s AND %s", project.Key, qualJQL)
	}

	// Per-query state: retry budget, pagination restart budget, and issue
	// de-duplication. All projects and all pages of this query share it.
	state := getAPIQueryState(ctx, d)

	// Get dynamic custom field mappings. A failure here is non-fatal: the
	// query still returns issues, but the sprint/epic columns will be empty
	// for this query.
	keys, err := getCustomFieldMappings(ctx, d)
	if err != nil {
		plugin.Logger(ctx).Warn("jira_issue.listIssues", "custom_field_mapping_error", err)
	}

	// Get required fields based on selected columns
	requiredFields := getRequiredFields(ctx, d)

	// add custom fields
	for _, v := range keys {
		requiredFields = append(requiredFields, v)
	}

	// buildIssueRequest rebuilds the POST body. A stale nextPageToken is
	// dropped when the server rejects it so the paginator can restart from
	// the beginning.
	buildIssueRequest := func(nextPageToken string) map[string]interface{} {
		body := map[string]interface{}{
			"jql":        jql,
			"maxResults": limit,
			"fields":     requiredFields,
			"expand":     "names", // Remove changelog from expand
		}
		if nextPageToken != "" {
			body["nextPageToken"] = nextPageToken
		}
		return body
	}

	nextPageToken := ""
	for {
		requestBody := buildIssueRequest(nextPageToken)

		var searchResult *searchResult
		err := state.withRateLimitRetry(ctx, func() error {
			var callErr error
			searchResult, _, callErr = searchWithContext(ctx, d, requestBody)
			return callErr
		})
		if err != nil {
			if ctx.Err() != nil {
				return nil, nil
			}

			var apiErr *apiCallError
			if errors.As(err, &apiErr) && apiErr.isExpiredPageToken() {
				if nextPageToken != "" && state.consumePageTokenRestart() {
					plugin.Logger(ctx).Warn("jira_issue.listIssues", "expired_page_token", apiErr.Endpoint,
						"restart", true, "message", apiErr.Error())
					nextPageToken = ""
					continue
				}
				// Expiry on the first page is a genuine bad request; an
				// expiry we cannot restart from is a hard, explicit failure.
				if nextPageToken != "" {
					return nil, fmt.Errorf("jira pagination token expired and could not be recovered (endpoint %s): %w", apiErr.Endpoint, err)
				}
			}

			if isNotFoundError(err) || isBadRequestError(err) {
				return nil, nil
			}
			plugin.Logger(ctx).Error("jira_issue.listIssues", "search_error", err)
			return nil, err
		}

		for _, issue := range searchResult.Issues {
			// De-duplicate by issue id so retries / pagination restarts never
			// emit the same issue twice within a query.
			if !state.claimIssue(issue.ID) {
				continue
			}
			d.StreamListItem(ctx, IssueInfo{issue, keys})
			// Context may get cancelled due to manual cancellation or if the limit has been reached
			if rowsRemaining(ctx, d) == 0 {
				return nil, nil
			}
		}

		// For v3 API, use IsLast to determine if there are more pages
		if searchResult.IsLast || searchResult.NextPageToken == "" {
			return nil, nil
		}
		nextPageToken = searchResult.NextPageToken

		// Stop before issuing another request if the query was cancelled or
		// the row limit has been reached.
		if queryCancelled(ctx, d) {
			return nil, nil
		}
	}
}

//// HELPER FUNCTIONS

// getRequiredFields determines which fields are needed based on the selected columns
func getRequiredFields(ctx context.Context, d *plugin.QueryData) []string {
	// Map of column names to their corresponding field names
	columnToFieldMap := map[string]string{
		// Basic fields
		"summary":         "summary",
		"created":         "created",
		"updated":         "updated",
		"description":     "description",
		"type":            "issuetype",
		"project_key":     "project",
		"project_id":      "project",
		"project_name":    "project",
		"status":          "status",
		"status_category": "statusCategory",

		// User fields
		"assignee_account_id":   "assignee",
		"assignee_display_name": "assignee",
		"creator_account_id":    "creator",
		"creator_display_name":  "creator",
		"reporter_account_id":   "reporter",
		"reporter_display_name": "reporter",

		// Date and time fields
		"duedate":         "duedate",
		"resolution_date": "resolutiondate",

		// Other fields
		"priority":   "priority",
		"labels":     "labels",
		"components": "components",
		"work_log":   "worklog",

		// JSON fields that need the full field object
		"fields": "*all", // Need all fields for this

		// Custom fields that require *all
		"epic_key":     "", // Requires custom field access
		"sprint_ids":   "", // Requires custom field access
		"sprint_names": "", // Requires custom field access

		// Special handling
		"changelog": "",       // Fetched separately
		"tags":      "labels", // Derived from labels
	}

	selectedFields := []string{}
	// Add fields based on selected columns
	selectedColumns := d.QueryContext.Columns
	for _, col := range selectedColumns {
		if field, exists := columnToFieldMap[col]; exists && field != "" {
			if !contains(selectedFields, field) {
				selectedFields = append(selectedFields, field)
			}
		}
	}

	return selectedFields
}

// contains checks if a slice contains a string
func contains(slice []string, item string) bool {
	for _, s := range slice {
		if s == item {
			return true
		}
	}
	return false
}

// getChangelog fetches changelog data for an issue using the correct endpoint
func getChangelog(ctx context.Context, d *plugin.QueryData, issueKey string) (interface{}, error) {
	client, err := connect(ctx, d)
	if err != nil {
		plugin.Logger(ctx).Error("jira_issue.getChangelog", "connection_error", err)
		return nil, err
	}

	// Use the correct changelog endpoint with pagination
	startAt := 0
	maxResults := 100
	var allHistories []interface{}

	for {
		// Make API call to the changelog endpoint
		req, err := client.NewRequestWithContext(ctx, "GET",
			fmt.Sprintf("rest/api/3/issue/%s/changelog?startAt=%d&maxResults=%d", issueKey, startAt, maxResults), nil)
		if err != nil {
			plugin.Logger(ctx).Error("jira_issue.getChangelog", "request_creation_error", err)
			return nil, err
		}

		// Set headers
		req.Header.Set("Accept", "application/json")

		// Execute the request
		var changelogResponse struct {
			Self       string        `json:"self"`
			StartAt    int           `json:"startAt"`
			MaxResults int           `json:"maxResults"`
			Total      int           `json:"total"`
			IsLast     bool          `json:"isLast"`
			Values     []interface{} `json:"values"`
		}

		resp, err := client.Do(req, &changelogResponse)
		if err != nil {
			if resp != nil && resp.StatusCode == 404 {
				return nil, nil
			}
			plugin.Logger(ctx).Error("jira_issue.getChangelog", "api_error", err)
			return nil, err
		}

		// Add the histories from this page
		allHistories = append(allHistories, changelogResponse.Values...)

		// Check if this is the last page
		if changelogResponse.IsLast {
			break
		}

		// Move to next page
		startAt += maxResults
	}

	return allHistories, nil
}

//// HYDRATE FUNCTION

func getIssue(ctx context.Context, d *plugin.QueryData, _ *plugin.HydrateData) (interface{}, error) {
	// Get the issue identifier from quals
	issueId := d.EqualsQualString("id")
	key := d.EqualsQualString("key")

	// Determine which identifier to use
	var issueIdentifier string
	if issueId != "" {
		issueIdentifier = issueId
	} else if key != "" {
		issueIdentifier = key
	} else {
		return nil, nil
	}

	// Connect to Jira API
	client, err := connect(ctx, d)
	if err != nil {
		plugin.Logger(ctx).Error("jira_issue.getIssue", "connection_error", err)
		return nil, err
	}

	// Make V3 API request to get single issue
	req, err := client.NewRequestWithContext(ctx, "GET", fmt.Sprintf("rest/api/3/issue/%s", issueIdentifier), nil)
	if err != nil {
		plugin.Logger(ctx).Error("jira_issue.getIssue", "request_creation_error", err)
		return nil, err
	}

	// Get required fields based on selected columns
	requiredFields := getRequiredFields(ctx, d)
	fieldsParam := strings.Join(requiredFields, ",")

	// Add query parameters for field expansion (without changelog)
	q := req.URL.Query()
	q.Add("expand", "names") // Remove changelog from expand
	q.Add("fields", fieldsParam)
	req.URL.RawQuery = q.Encode()

	// Set headers
	req.Header.Set("Accept", "application/json")

	// Execute the request
	var v3Issue V3Issue
	resp, err := client.Do(req, &v3Issue)
	if err != nil {
		if resp != nil && resp.StatusCode == 404 {
			// Issue not found - return nil (not an error for Get operations)
			return nil, nil
		}
		plugin.Logger(ctx).Error("jira_issue.getIssue", "api_error", err)
		return nil, err
	}

	// Get dynamic custom field mappings
	keys, err := getCustomFieldMappings(ctx, d)
	if err != nil {
		plugin.Logger(ctx).Error("jira_issue.getIssue", "custom_field_mapping_error", err)
	}

	// Return the issue info
	return IssueInfo{
		V3Issue: v3Issue,
		Keys:    keys,
	}, nil
}

func getChangelogForIssue(ctx context.Context, d *plugin.QueryData, h *plugin.HydrateData) (interface{}, error) {
	issue := h.Item.(IssueInfo)
	return getChangelog(ctx, d, issue.Key)
}

func getStatusValue(ctx context.Context, d *plugin.QueryData, h *plugin.HydrateData) (interface{}, error) {
	issue := h.Item.(IssueInfo)
	issueStauus := d.EqualsQualString("status")

	if issueStauus != "" {
		return issueStauus, nil
	}
	return issue.Fields.Status.Name, nil
}

//// TRANSFORM FUNCTION

func extractComponentIds(_ context.Context, d *transform.TransformData) (interface{}, error) {
	var componentIds []string
	switch components := d.Value.(type) {
	case []V3Component:
		for _, item := range components {
			componentIds = append(componentIds, item.ID)
		}
	case []*jira.Component:
		for _, item := range components {
			componentIds = append(componentIds, item.ID)
		}
	}
	return componentIds, nil
}

func extractRequiredField(_ context.Context, d *transform.TransformData) (interface{}, error) {
	issueInfo := d.HydrateItem.(IssueInfo)
	param := d.Param.(string)

	// For epic, check if there's a parent that is an Epic
	if param == "epic" {
		if issueInfo.Fields.Parent != nil {
			// Check if parent's issue type is Epic
			if issueInfo.Fields.Parent.Fields.IssueType.Name == "Epic" {
				return issueInfo.Fields.Parent.Key, nil
			}
		}
	}

	// Fallback: try to get the custom field key for the requested field type
	if fieldKey, exists := issueInfo.Keys[param]; exists {
		// Access the custom field from the raw JSON fields
		if len(issueInfo.Fields.RawFields) > 0 {
			var fieldsMap map[string]interface{}
			if err := json.Unmarshal(issueInfo.Fields.RawFields, &fieldsMap); err == nil {
				if value, exists := fieldsMap[fieldKey]; exists {
					return value, nil
				}
			}
		}
	}
	return nil, nil
}

func extractSprintIdsFromDynamicField(ctx context.Context, d *transform.TransformData) (interface{}, error) {
	issueInfo := d.HydrateItem.(IssueInfo)

	// Get the dynamic sprint field ID
	sprintFieldKey, exists := issueInfo.Keys["sprint"]
	if !exists {
		return nil, nil
	}

	// Access the sprint field from the raw JSON fields
	if len(issueInfo.Fields.RawFields) > 0 {
		var fieldsMap map[string]interface{}
		if err := json.Unmarshal(issueInfo.Fields.RawFields, &fieldsMap); err == nil {
			if sprintData, exists := fieldsMap[sprintFieldKey]; exists && sprintData != nil {
				return extractSprintIds(ctx, &transform.TransformData{Value: sprintData})
			}
		}
	}
	return nil, nil
}

func extractSprintNamesFromDynamicField(ctx context.Context, d *transform.TransformData) (interface{}, error) {
	issueInfo := d.HydrateItem.(IssueInfo)

	// Get the dynamic sprint field ID
	sprintFieldKey, exists := issueInfo.Keys["sprint"]
	if !exists {
		return nil, nil
	}

	// Access the sprint field from the raw JSON fields
	if len(issueInfo.Fields.RawFields) > 0 {
		var fieldsMap map[string]interface{}
		if err := json.Unmarshal(issueInfo.Fields.RawFields, &fieldsMap); err == nil {
			if sprintData, exists := fieldsMap[sprintFieldKey]; exists && sprintData != nil {
				return extractSprintNames(ctx, &transform.TransformData{Value: sprintData})
			}
		}
	}
	return nil, nil
}

func extractSprintIds(ctx context.Context, d *transform.TransformData) (interface{}, error) {
	if d.Value == nil {
		return nil, nil
	}

	// Handle both []V3Sprint (from struct) and []interface{} (from raw JSON)
	if sprints, ok := d.Value.([]V3Sprint); ok {
		var sprintIds []int
		for _, sprint := range sprints {
			sprintIds = append(sprintIds, sprint.ID)
		}
		return sprintIds, nil
	}

	// Fallback for []interface{} (raw JSON)
	if items, ok := d.Value.([]interface{}); ok {
		var sprintIds []interface{}
		for _, item := range items {
			if sprint, ok := item.(map[string]interface{}); ok {
				sprintIds = append(sprintIds, sprint["id"])
			}
		}
		return sprintIds, nil
	}

	return nil, nil
}

func extractSprintNames(ctx context.Context, d *transform.TransformData) (interface{}, error) {
	if d.Value == nil {
		return nil, nil
	}

	// Handle both []V3Sprint (from struct) and []interface{} (from raw JSON)
	if sprints, ok := d.Value.([]V3Sprint); ok {
		var sprintNames []string
		for _, sprint := range sprints {
			sprintNames = append(sprintNames, sprint.Name)
		}
		return sprintNames, nil
	}

	// Fallback for []interface{} (raw JSON)
	if items, ok := d.Value.([]interface{}); ok {
		var sprintNames []interface{}
		for _, item := range items {
			if sprint, ok := item.(map[string]interface{}); ok {
				sprintNames = append(sprintNames, sprint["name"])
			}
		}
		return sprintNames, nil
	}

	return nil, nil
}

func getIssueTags(_ context.Context, d *transform.TransformData) (interface{}, error) {
	issue := d.HydrateItem.(IssueInfo)

	tags := make(map[string]bool)
	if len(issue.Fields.Labels) > 0 {
		for _, i := range issue.Fields.Labels {
			tags[i] = true
		}
	}
	return tags, nil
}

func extractText(node interface{}, texts *[]string) {
	switch v := node.(type) {
	case map[string]interface{}:
		// If there's a "text" field, capture it
		if t, ok := v["text"].(string); ok {
			*texts = append(*texts, t)
		}
		// If there's a "content" array, recurse
		if arr, ok := v["content"].([]interface{}); ok {
			for _, item := range arr {
				extractText(item, texts)
			}
		}
	case []interface{}:
		for _, item := range v {
			extractText(item, texts)
		}
	}
}

func extractDescription(_ context.Context, d *transform.TransformData) (interface{}, error) {
	if d.Value == nil {
		return nil, nil
	}

	var data map[string]interface{}
	b, err := json.Marshal(d.Value)
	if err != nil {
		return nil, err
	}
	if err := json.Unmarshal(b, &data); err != nil {
		return nil, err
	}

	texts := []string{}
	extractText(data, &texts)

	// Join with newline
	result := strings.Join(texts, "\n")

	// Fallback to string representation
	return result, nil
}

func getTypeFromFields(_ context.Context, d *transform.TransformData) (interface{}, error) {
	issueInfo := d.HydrateItem.(IssueInfo)

	// Get the V3Issue JSON directly and access the fields
	if issueInfo.Fields.IssueType.Name != "" {
		return issueInfo.Fields.IssueType.Name, nil
	}

	return nil, nil
}

//// Utility Function

// getFieldKey:: get key for unknown expanded fields
func getFieldKey(ctx context.Context, d *plugin.QueryData, names map[string]string, keyName string) string {
	cacheKey := "issue-" + keyName
	if cachedData, ok := d.ConnectionCache.Get(ctx, cacheKey); ok {
		return cachedData.(string)
	}

	for k, v := range names {
		if v == keyName {
			_ = d.ConnectionCache.Set(ctx, cacheKey, k)
			return k
		}
	}
	return ""
}

// getCustomFieldMappings resolves the custom field ids used by the
// sprint/epic columns.
//
// Resolution is layered so the field search endpoint is hit at most twice per
// query and, once it succeeds, not at all for later queries on the same
// connection:
//
//  1. connection cache - a successful mapping is reused by every subsequent
//     query on that connection. This is also consulted before any request is
//     made, so a steady-state query performs zero field searches.
//  2. per-query memo (sync.Once) - sibling list calls for one query share a
//     single in-flight lookup.
//  3. the Jira field search endpoint (at most two requests).
//
// A lookup failure is deliberately NOT cached: the current query degrades
// gracefully (issues are still returned and the custom-field columns are
// empty) and the next query gets another chance to resolve real field ids.
func getCustomFieldMappings(ctx context.Context, d *plugin.QueryData) (map[string]string, error) {
	const cacheKey = "custom_field_mappings"

	// Fast path: a previous query on this connection already resolved the
	// mapping. The wrapper type distinguishes "resolved, but no matching
	// fields exist" from "never resolved".
	if entry, ok := loadCachedFieldMappings(ctx, d); ok {
		return entry.copy(), nil
	}

	state := getAPIQueryState(ctx, d)
	state.mappingsOnce.Do(func() {
		state.mappings, state.mappingsErr = fetchCustomFieldMappings(ctx, d)
		if state.mappingsErr != nil {
			return
		}
		// Only cache a successful resolution so a failure never poisons the
		// cache. An empty-but-successful result is cached too: repeating the
		// field search would not find anything new.
		storeCachedFieldMappings(ctx, d, &customFieldMappingsCache{
			mappings: state.mappings,
			resolved: true,
		})
	})

	// Return a copy so callers cannot mutate the cached map.
	mappings := make(map[string]string, len(state.mappings))
	for k, v := range state.mappings {
		mappings[k] = v
	}
	return mappings, state.mappingsErr
}

// customFieldMappingsCache is the value stored in the connection cache.
type customFieldMappingsCache struct {
	mappings map[string]string
	resolved bool
}

func (c *customFieldMappingsCache) copy() map[string]string {
	mappings := make(map[string]string, len(c.mappings))
	for k, v := range c.mappings {
		mappings[k] = v
	}
	return mappings
}

const customFieldMappingsTTL = time.Hour

// fieldMappingsRegistry is a deterministic, process-local fallback for the
// connection cache. ristretto (backing ConnectionCache) is best-effort and may
// drop a freshly-written value under contention; that would break the
// "no repeat field search once mappings are resolved" guarantee. The
// registry is keyed by connection name and only stores successful results.
var fieldMappingsRegistry = struct {
	sync.Mutex
	entries map[string]*customFieldMappingsCache
}{entries: make(map[string]*customFieldMappingsCache)}

// fieldMappingsCacheKey scopes the process-level fallback cache to both the
// connection name and its configured base URL, so two Jira instances never
// share field ids.
func fieldMappingsCacheKey(d *plugin.QueryData) string {
	if d == nil {
		return "jira_custom_field_mappings"
	}
	name := ""
	if d.Connection != nil {
		name = d.Connection.Name
	}
	baseURL := ""
	if config := GetConfig(d.Connection); config.BaseUrl != nil {
		baseURL = *config.BaseUrl
	}
	return "jira_custom_field_mappings_" + name + "_" + baseURL
}

func loadCachedFieldMappings(ctx context.Context, d *plugin.QueryData) (*customFieldMappingsCache, bool) {
	if d != nil && d.ConnectionCache != nil {
		if cachedData, ok := d.ConnectionCache.Get(ctx, "custom_field_mappings"); ok {
			if entry, ok := cachedData.(*customFieldMappingsCache); ok && entry != nil && entry.resolved {
				return entry, true
			}
		}
	}

	fieldMappingsRegistry.Lock()
	defer fieldMappingsRegistry.Unlock()
	if entry, ok := fieldMappingsRegistry.entries[fieldMappingsCacheKey(d)]; ok && entry.resolved {
		return entry, true
	}
	return nil, false
}

func storeCachedFieldMappings(ctx context.Context, d *plugin.QueryData, entry *customFieldMappingsCache) {
	if d != nil && d.ConnectionCache != nil {
		_ = d.ConnectionCache.SetWithTTL(ctx, "custom_field_mappings", entry, customFieldMappingsTTL)
	}

	fieldMappingsRegistry.Lock()
	defer fieldMappingsRegistry.Unlock()
	fieldMappingsRegistry.entries[fieldMappingsCacheKey(d)] = entry
}

// fetchCustomFieldMappings resolves the field ids for the custom fields used
// by the issue columns.
//
// The field search endpoint filters on a name substring, so two narrowly
// scoped searches are issued ("Sprint" and "Epic Link"). Two requests is the
// documented ceiling for a single query; both feed the same mapping so a
// failure of either one only degrades the columns it supplies.
func fetchCustomFieldMappings(ctx context.Context, d *plugin.QueryData) (map[string]string, error) {
	client, err := connect(ctx, d)
	if err != nil {
		plugin.Logger(ctx).Error("jira_issue.fetchCustomFieldMappings", "connection_error", err)
		return nil, err
	}

	mappings := make(map[string]string)
	var firstErr error

	searches := []struct {
		query string
		apply func(field CustomField)
	}{
		{
			query: "Sprint",
			apply: func(field CustomField) {
				if field.Name == "Sprint" {
					mappings["sprint"] = field.ID
				}
			},
		},
		{
			query: "Epic Link",
			apply: func(field CustomField) {
				switch field.Name {
				case "Epic Link":
					mappings["epic"] = field.ID
				case "Story Points":
					mappings["storypoints"] = field.ID
				}
			},
		},
	}

	for _, search := range searches {
		if ctx.Err() != nil {
			return mappings, ctx.Err()
		}

		var response CustomFieldSearchResponse
		req, reqErr := client.NewRequestWithContext(ctx, "GET",
			"rest/api/3/field/search?maxResults=50&query="+url.QueryEscape(search.query), nil)
		if reqErr != nil {
			plugin.Logger(ctx).Warn("jira_issue.fetchCustomFieldMappings", "request_creation_error", reqErr)
			if firstErr == nil {
				firstErr = reqErr
			}
			continue
		}
		req.Header.Set("Accept", "application/json")

		resp, doErr := client.Do(req, &response)
		if doErr != nil {
			apiErr := newResponseError(responseHTTP(resp), "rest/api/3/field/search", doErr)
			plugin.Logger(ctx).Warn("jira_issue.fetchCustomFieldMappings", "field_search_error", apiErr)
			if firstErr == nil {
				firstErr = apiErr
			}
			continue
		}

		for _, field := range response.Values {
			search.apply(field)
		}
	}

	if firstErr != nil {
		return mappings, fmt.Errorf("failed to resolve custom field mappings: %w", firstErr)
	}

	// A successful response that contains none of the fields we need is still
	// a successful resolution; it simply means the columns stay empty.
	return mappings, nil
}

func responseHTTP(resp *jira.Response) *http.Response {
	if resp == nil {
		return nil
	}
	return resp.Response
}

func searchWithContext(ctx context.Context, d *plugin.QueryData, requestBody map[string]interface{}) (*searchResult, *jira.Response, error) {
	const endpoint = "rest/api/3/search/jql"

	client, err := connect(ctx, d)
	if err != nil {
		plugin.Logger(ctx).Error("jira_issue.listIssues.searchWithContext", "connection_error", err)
		return nil, nil, err
	}

	// Create POST request
	req, err := client.NewRequestWithContext(ctx, "POST", endpoint, requestBody)
	if err != nil {
		plugin.Logger(ctx).Error("jira_issue.searchWithContext", "request_creation_error", err)
		return nil, nil, err
	}

	// Set content type for JSON
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json")

	v := new(searchResult)
	resp, err := client.Do(req, v)
	if err != nil {
		// Avoid log spam for rate limiting (the caller retries it); the
		// underlying transport error is preserved either way.
		jiraErr := newResponseError(responseHTTP(resp), endpoint, err)
		if !jiraErr.isRateLimited() {
			plugin.Logger(ctx).Error("jira_issue.searchWithContext", "api_request_error", err)
		}
		return v, resp, jiraErr
	}
	return v, resp, nil
}

//// Required Structs

type CustomFieldSearchResponse struct {
	MaxResults int           `json:"maxResults"`
	StartAt    int           `json:"startAt"`
	Total      int           `json:"total"`
	IsLast     bool          `json:"isLast"`
	Values     []CustomField `json:"values"`
}

type CustomField struct {
	ID   string `json:"id"`
	Name string `json:"name"`
}

type ListIssuesResult struct {
	Expand     string            `json:"expand"`
	MaxResults int               `json:"maxResults"`
	StartAt    int               `json:"startAt"`
	Total      int               `json:"total"`
	Issues     []jira.Issue      `json:"issues"`
	Names      map[string]string `json:"names,omitempty" structs:"names,omitempty"`
}

type IssueInfo struct {
	V3Issue
	Keys map[string]string
}

// V3 API Response Structures
type searchResult struct {
	Issues        []V3Issue `json:"issues"`
	IsLast        bool      `json:"isLast"`
	NextPageToken string    `json:"nextPageToken,omitempty"`
}

type V3Issue struct {
	Expand string   `json:"expand"`
	ID     string   `json:"id"`
	Self   string   `json:"self"`
	Key    string   `json:"key"`
	Fields V3Fields `json:"fields"`
}

type V3Fields struct {
	Summary               string           `json:"summary"`
	Created               string           `json:"created"`
	Updated               string           `json:"updated"`
	Description           interface{}      `json:"description"` // Can be complex object or string
	IssueType             V3IssueType      `json:"issuetype"`
	Project               V3Project        `json:"project"`
	Reporter              V3User           `json:"reporter"`
	Creator               V3User           `json:"creator"`
	Assignee              *V3User          `json:"assignee"` // Can be null
	Priority              *V3Priority      `json:"priority"` // Can be null
	Status                V3Status         `json:"status"`
	StatusCategory        V3StatusCategory `json:"statusCategory"`
	Resolution            *V3Resolution    `json:"resolution"`     // Can be null
	ResolutionDate        *string          `json:"resolutiondate"` // Can be null
	DueDate               *string          `json:"duedate"`        // Can be null
	Components            []V3Component    `json:"components"`
	Labels                []string         `json:"labels"`
	FixVersions           []V3Version      `json:"fixVersions"`
	Versions              []V3Version      `json:"versions"`
	Attachment            []V3Attachment   `json:"attachment"`
	SubTasks              []V3SubTask      `json:"subtasks"`
	IssueLinks            []V3IssueLink    `json:"issuelinks"`
	Worklog               V3Worklog        `json:"worklog"`
	TimeTracking          V3TimeTracking   `json:"timetracking"`
	TimeSpent             *int             `json:"timespent"`
	TimeOriginalEstimate  *int             `json:"timeoriginalestimate"`
	AggregateTimeSpent    *int             `json:"aggregatetimespent"`
	AggregateTimeEstimate *int             `json:"aggregatetimeestimate"`
	Watches               V3Watches        `json:"watches"`
	LastViewed            *string          `json:"lastViewed"`
	Parent                *V3Parent        `json:"parent"` // Can be null for top-level issues
	// Store the raw JSON for dynamic field access
	RawFields json.RawMessage `json:"-"`
}

// UnmarshalJSON implements custom unmarshaling to capture raw JSON
func (f *V3Fields) UnmarshalJSON(data []byte) error {
	// Store raw JSON for dynamic field access
	f.RawFields = make(json.RawMessage, len(data))
	copy(f.RawFields, data)

	// Create a type alias to avoid recursion
	type Alias V3Fields
	aux := (*Alias)(f)
	return json.Unmarshal(data, aux)
}

type V3Parent struct {
	ID     string         `json:"id"`
	Key    string         `json:"key"`
	Self   string         `json:"self"`
	Fields V3ParentFields `json:"fields"`
}

type V3ParentFields struct {
	Summary   string      `json:"summary"`
	Status    V3Status    `json:"status"`
	Priority  V3Priority  `json:"priority"`
	IssueType V3IssueType `json:"issuetype"`
}

type V3IssueType struct {
	Self           string `json:"self"`
	ID             string `json:"id"`
	Description    string `json:"description"`
	IconURL        string `json:"iconUrl"`
	Name           string `json:"name"`
	SubTask        bool   `json:"subtask"`
	AvatarID       int    `json:"avatarId"`
	EntityID       string `json:"entityId"`
	HierarchyLevel int    `json:"hierarchyLevel"`
}

type V3Project struct {
	Self           string            `json:"self"`
	ID             string            `json:"id"`
	Key            string            `json:"key"`
	Name           string            `json:"name"`
	ProjectTypeKey string            `json:"projectTypeKey"`
	Simplified     bool              `json:"simplified"`
	AvatarUrls     map[string]string `json:"avatarUrls"`
}

type V3User struct {
	Self         string            `json:"self"`
	AccountID    string            `json:"accountId"`
	EmailAddress string            `json:"emailAddress,omitempty"`
	AvatarUrls   map[string]string `json:"avatarUrls"`
	DisplayName  string            `json:"displayName"`
	Active       bool              `json:"active"`
	TimeZone     string            `json:"timeZone,omitempty"`
	AccountType  string            `json:"accountType"`
}

type V3Priority struct {
	Self    string `json:"self"`
	IconURL string `json:"iconUrl"`
	Name    string `json:"name"`
	ID      string `json:"id"`
}

type V3Status struct {
	Self           string           `json:"self"`
	Description    string           `json:"description"`
	IconURL        string           `json:"iconUrl"`
	Name           string           `json:"name"`
	ID             string           `json:"id"`
	StatusCategory V3StatusCategory `json:"statusCategory"`
}

type V3StatusCategory struct {
	Self      string `json:"self"`
	ID        int    `json:"id"`
	Key       string `json:"key"`
	ColorName string `json:"colorName"`
	Name      string `json:"name"`
}

type V3Resolution struct {
	Self        string `json:"self"`
	ID          string `json:"id"`
	Description string `json:"description"`
	Name        string `json:"name"`
}

type V3Component struct {
	Self        string `json:"self"`
	ID          string `json:"id"`
	Name        string `json:"name"`
	Description string `json:"description,omitempty"`
}

type V3Version struct {
	Self            string `json:"self"`
	ID              string `json:"id"`
	Name            string `json:"name"`
	Description     string `json:"description,omitempty"`
	Archived        bool   `json:"archived"`
	Released        bool   `json:"released"`
	StartDate       string `json:"startDate,omitempty"`
	ReleaseDate     string `json:"releaseDate,omitempty"`
	UserStartDate   string `json:"userStartDate,omitempty"`
	UserReleaseDate string `json:"userReleaseDate,omitempty"`
}

type V3Attachment struct {
	Self      string `json:"self"`
	ID        string `json:"id"`
	Filename  string `json:"filename"`
	Author    V3User `json:"author"`
	Created   string `json:"created"`
	Size      int    `json:"size"`
	MimeType  string `json:"mimeType"`
	Content   string `json:"content"`
	Thumbnail string `json:"thumbnail,omitempty"`
}

type V3SubTask struct {
	ID           string `json:"id"`
	Key          string `json:"key"`
	Self         string `json:"self"`
	OutwardIssue struct {
		ID     string `json:"id"`
		Key    string `json:"key"`
		Self   string `json:"self"`
		Fields struct {
			Status V3Status `json:"status"`
		} `json:"fields"`
	} `json:"outwardIssue"`
}

type V3IssueLink struct {
	ID           string          `json:"id"`
	Self         string          `json:"self"`
	Type         V3IssueLinkType `json:"type"`
	InwardIssue  *V3LinkedIssue  `json:"inwardIssue,omitempty"`
	OutwardIssue *V3LinkedIssue  `json:"outwardIssue,omitempty"`
}

type V3IssueLinkType struct {
	ID      string `json:"id"`
	Name    string `json:"name"`
	Inward  string `json:"inward"`
	Outward string `json:"outward"`
	Self    string `json:"self"`
}

type V3LinkedIssue struct {
	ID     string `json:"id"`
	Key    string `json:"key"`
	Self   string `json:"self"`
	Fields struct {
		Status    V3Status    `json:"status"`
		Priority  V3Priority  `json:"priority"`
		IssueType V3IssueType `json:"issuetype"`
		Summary   string      `json:"summary"`
	} `json:"fields"`
}

type V3Worklog struct {
	StartAt    int              `json:"startAt"`
	MaxResults int              `json:"maxResults"`
	Total      int              `json:"total"`
	Worklogs   []V3WorklogEntry `json:"worklogs"`
}

type V3WorklogEntry struct {
	Self             string                 `json:"self"`
	Author           V3User                 `json:"author"`
	Comment          map[string]interface{} `json:"comment,omitempty"`
	Created          string                 `json:"created"`
	Updated          string                 `json:"updated"`
	Started          string                 `json:"started"`
	TimeSpent        string                 `json:"timeSpent"`
	TimeSpentSeconds int                    `json:"timeSpentSeconds"`
	ID               string                 `json:"id"`
	IssueID          string                 `json:"issueId"`
}

type V3TimeTracking struct {
	OriginalEstimate         string `json:"originalEstimate,omitempty"`
	RemainingEstimate        string `json:"remainingEstimate,omitempty"`
	TimeSpent                string `json:"timeSpent,omitempty"`
	OriginalEstimateSeconds  int    `json:"originalEstimateSeconds,omitempty"`
	RemainingEstimateSeconds int    `json:"remainingEstimateSeconds,omitempty"`
	TimeSpentSeconds         int    `json:"timeSpentSeconds,omitempty"`
}

type V3Watches struct {
	Self       string `json:"self"`
	WatchCount int    `json:"watchCount"`
	IsWatching bool   `json:"isWatching"`
}

type V3Sprint struct {
	ID           int    `json:"id"`
	Name         string `json:"name"`
	State        string `json:"state"`
	BoardID      int    `json:"boardId,omitempty"`
	Goal         string `json:"goal,omitempty"`
	StartDate    string `json:"startDate,omitempty"`
	EndDate      string `json:"endDate,omitempty"`
	CompleteDate string `json:"completeDate,omitempty"`
}
