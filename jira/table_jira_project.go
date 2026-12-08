package jira

import (
	"context"
	"fmt"
	"io"
	"strings"

	"github.com/andygrunwald/go-jira"
	"github.com/turbot/steampipe-plugin-sdk/v6/grpc/proto"
	"github.com/turbot/steampipe-plugin-sdk/v6/plugin/transform"

	"github.com/turbot/steampipe-plugin-sdk/v6/plugin"
)

//// TABLE DEFINITION

func tableProject(_ context.Context) *plugin.Table {
	return &plugin.Table{
		Name:        "jira_project",
		Description: "Project is a collection of issues (stories, bugs, tasks, etc).",
		Get: &plugin.GetConfig{
			KeyColumns: plugin.SingleColumn("id"),
			Hydrate:    getProject,
		},
		List: &plugin.ListConfig{
			Hydrate: listProjects,
			KeyColumns: plugin.KeyColumnSlice{
				{Name: "key", Require: plugin.Optional},
				{Name: "project_type_key", Require: plugin.Optional},
			},
		},
		Columns: commonColumns([]*plugin.Column{
			{
				Name:        "id",
				Description: "The ID of the project.",
				Type:        proto.ColumnType_STRING,
				Transform:   transform.FromGo(),
			},
			{
				Name:        "name",
				Description: "The name of the project.",
				Type:        proto.ColumnType_STRING,
			},
			{
				Name:        "key",
				Description: "The key of the project.",
				Type:        proto.ColumnType_STRING,
			},
			{
				Name:        "self",
				Description: "The URL of the project details.",
				Type:        proto.ColumnType_STRING,
			},
			{
				Name:        "description",
				Description: "A brief description of the project.",
				Type:        proto.ColumnType_STRING,
				Hydrate:     getProject,
				Transform:   transform.FromCamel().NullIfZero(),
			},
			{
				Name:        "email",
				Description: "An email address associated with the project.",
				Type:        proto.ColumnType_STRING,
				Hydrate:     getProject,
				Transform:   transform.FromCamel().NullIfZero(),
			},
			{
				Name:        "lead_account_id",
				Description: "The user account id of the project lead.",
				Type:        proto.ColumnType_STRING,
				Hydrate:     getProject,
				Transform:   transform.FromField("Lead.AccountID"),
			},
			{
				Name:        "lead_display_name",
				Description: "The user display name of the project lead.",
				Type:        proto.ColumnType_STRING,
				Hydrate:     getProject,
				Transform:   transform.FromField("Lead.DisplayName"),
			},
			{
				Name:        "project_type_key",
				Description: "The project type of the project. Valid values are software, service_desk and business.",
				Type:        proto.ColumnType_STRING,
			},
			{
				Name:        "url",
				Description: "A link to information about this project, such as project documentation.",
				Type:        proto.ColumnType_STRING,
				Hydrate:     getProject,
				Transform:   transform.FromField("url"),
			},

			// json fields
			{
				Name:        "component_ids",
				Description: "List of the components contained in the project.",
				Type:        proto.ColumnType_JSON,
				Hydrate:     getProject,
				Transform:   transform.FromField("Components").Transform(extractProjectComponentIds),
			},
			{
				Name:        "properties",
				Description: "This resource represents project properties, which provide for storing custom data against a project.",
				Type:        proto.ColumnType_JSON,
				Hydrate:     getProjectProperties,
				Transform:   transform.FromValue(),
			},
			{
				Name:        "issue_types",
				Description: "List of the issue types available in the project.",
				Type:        proto.ColumnType_JSON,
			},
			{
				Name:        "project_category",
				Description: "The category the project belongs to.",
				Type:        proto.ColumnType_JSON,
				Transform:   transform.FromCamel().NullIfZero(),
			},

			// Standard columns
			{
				Name:        "title",
				Description: ColumnDescriptionTitle,
				Type:        proto.ColumnType_STRING,
				Transform:   transform.FromField("Name"),
			},
		}),
	}
}

//// LIST FUNCTION

func listProjects(ctx context.Context, d *plugin.QueryData, _ *plugin.HydrateData) (interface{}, error) {
	client, err := connect(ctx, d)
	if err != nil {
		plugin.Logger(ctx).Error("jira_project.listProjects", "connection_error", err)
		return nil, err
	}

	// If the requested number of items is less than the paging max limit
	// set the limit to that instead
	queryLimit := d.QueryContext.Limit
	maxResults := 1000
	if d.QueryContext.Limit != nil {
		if *queryLimit < 1000 {
			maxResults = int(*queryLimit)
		}
	}

	query := ""
	if d.EqualsQualString("key") != "" {
		query = fmt.Sprintf("&%skeys=%s", query, d.EqualsQualString("key"))
	}
	if d.EqualsQualString("project_type_key") != "" {
		query = fmt.Sprintf("&%stypeKey=%s", query, d.EqualsQualString("project_type_key"))
	}

	// Per-query state provides the shared retry budget and the set of
	// project ids already emitted by this query.
	state := getAPIQueryState(ctx, d)

	// total is the last server-declared total. It caps the number of rows we
	// will emit even if offsets shift while pages are streaming.
	serverTotal := -1
	// totalEmitted counts every project row streamed for this query,
	// including any row with a missing id, so the total cap is exact.
	totalEmitted := 0

	last := 0
	for {
		apiEndpoint := fmt.Sprintf(
			"rest/api/3/project/search?expand=description,lead,issueTypes,url,projectKeys,permissions,insight&startAt=%d&maxResults=%d", last,
			maxResults,
		)

		if query != "" {
			apiEndpoint = fmt.Sprintf("%s%s", apiEndpoint, query)
		}

		// Allocate per attempt so a partially-decoded response from a failed
		// attempt can never leak into the retry.
		var projectList *ProjectListResult
		err := state.withRateLimitRetry(ctx, func() error {
			projectList = new(ProjectListResult)
			req, reqErr := client.NewRequestWithContext(ctx, "GET", apiEndpoint, nil)
			if reqErr != nil {
				plugin.Logger(ctx).Error("jira_project.listProjects", "get_request_error", reqErr)
				return reqErr
			}

			res, doErr := client.Do(req, projectList)
			if doErr != nil {
				plugin.Logger(ctx).Debug("jira_project.listProjects", "api_error", doErr)
				return newResponseError(responseHTTP(res), apiEndpoint, doErr)
			}
			return nil
		})
		if err != nil {
			if ctx.Err() != nil {
				return nil, nil
			}
			return nil, err
		}

		// Keep the largest total the server declares: a page reporting a
		// transiently smaller total must not truncate rows that legitimately
		// exist, while growth from projects created mid-pagination is still
		// bounded by a real server value.
		if projectList.Total > serverTotal {
			serverTotal = projectList.Total
		}

		for _, project := range projectList.Values {
			// Stop once the server's declared total has been reached. Offsets
			// shifting while paging can otherwise over-report rows.
			if serverTotal >= 0 && totalEmitted >= serverTotal {
				plugin.Logger(ctx).Debug("jira_project.listProjects", "total_reached",
					"total", serverTotal, "emitted", totalEmitted)
				return nil, nil
			}

			// De-duplicate by project id: pages may overlap when projects are
			// created mid-pagination.
			if !state.claimProject(project.ID) {
				continue
			}
			totalEmitted++

			d.StreamListItem(ctx, project)
			// Context may get cancelled due to manual cancellation or if the limit has been reached
			if rowsRemaining(ctx, d) == 0 {
				return nil, nil
			}
		}

		// An empty page would otherwise loop forever if IsLast is not set.
		if len(projectList.Values) == 0 {
			return nil, nil
		}

		// Stop before requesting any further pages when cancelled or limited.
		if queryCancelled(ctx, d) {
			return nil, nil
		}

		last = projectList.StartAt + len(projectList.Values)
		if projectList.IsLast {
			return nil, nil
		}
	}
}

//// HYDRATE FUNCTION

func getProject(ctx context.Context, d *plugin.QueryData, h *plugin.HydrateData) (interface{}, error) {
	var projectId string
	if h.Item != nil {
		projectId = h.Item.(Project).ID
	} else {
		projectId = d.EqualsQuals["id"].GetStringValue()
	}

	if projectId == "" {
		return nil, nil
	}

	client, err := connect(ctx, d)
	if err != nil {
		plugin.Logger(ctx).Error("jira_project.getProject", "connection_error", err)
		return nil, err
	}

	apiEndpoint := fmt.Sprintf("/rest/api/2/project/%s", projectId)
	req, err := client.NewRequest("GET", apiEndpoint, nil)
	if err != nil {
		plugin.Logger(ctx).Error("jira_project.getProject", "get_request_error", err)
		return nil, err
	}

	project := new(Project)
	res, err := client.Do(req, project)
	if err != nil {
		if res != nil && res.Body != nil {
			// Drain and close the body so the connection can be reused.
			_, _ = io.Copy(io.Discard, io.LimitReader(res.Body, 64*1024))
			_ = res.Body.Close()
		}
		if isNotFoundError(err) {
			return nil, nil
		}
		plugin.Logger(ctx).Error("jira_project.getProject", "api_error", err)
		return nil, err
	}

	return project, nil
}

func getProjectProperties(ctx context.Context, d *plugin.QueryData, h *plugin.HydrateData) (interface{}, error) {
	project := getProjectInfo(ctx, h.Item)

	client, err := connect(ctx, d)
	if err != nil {
		plugin.Logger(ctx).Error("jira_project.getProjectProperties", "connection_error", err)
		return nil, err
	}

	keys, err := getProjectPropertyKeys(ctx, client, project.ID)
	if err != nil {
		return nil, err
	}

	var properties []KeyPropertyValue
	for _, key := range keys {
		apiEndpoint := fmt.Sprintf("rest/api/3/project/%s/properties/%s", project.ID, key.Key)

		req, err := client.NewRequest("GET", strings.Trim(apiEndpoint, " "), nil)
		if err != nil {
			plugin.Logger(ctx).Error("jira_project.getProjectProperties", "get_request_error", err)
			return nil, err
		}

		property := new(KeyPropertyValue)
		_, err = client.Do(req, property)
		if err != nil {
			plugin.Logger(ctx).Error("jira_project.getProjectProperties", "api_error", err)
			return nil, err
		}
		properties = append(properties, *property)

	}

	return properties, nil
}

func getProjectPropertyKeys(ctx context.Context, client *jira.Client, projectId string) ([]ProjectKey, error) {
	apiEndpoint := fmt.Sprintf("rest/api/3/project/%s/properties", projectId)

	req, err := client.NewRequest("GET", apiEndpoint, nil)
	if err != nil {
		plugin.Logger(ctx).Error("jira_project.getProjectPropertyKeys", "get_request_error", err)
		return nil, err
	}

	keys := new(ProjectKeys)
	_, err = client.Do(req, keys)
	if err != nil {
		plugin.Logger(ctx).Error("jira_project.getProjectPropertyKeys", "api_error", err)
		return nil, err
	}

	return keys.Keys, nil
}

//// TRANSFORM FUNCTION

func getProjectInfo(ctx context.Context, projectInfo interface{}) Project {
	switch item := projectInfo.(type) {
	case *Project:
		return *item
	case Project:
		return item
	}
	return Project{}
}

func extractProjectComponentIds(_ context.Context, d *transform.TransformData) (interface{}, error) {
	var componentIds []string
	for _, item := range d.Value.([]jira.ProjectComponent) {
		componentIds = append(componentIds, item.ID)
	}
	return componentIds, nil
}

//// Custom Structs

// type ProjectListResult []Project
type ProjectListResult struct {
	MaxResults int       `json:"maxResults"`
	StartAt    int       `json:"startAt"`
	Total      int       `json:"total"`
	IsLast     bool      `json:"isLast"`
	Values     []Project `json:"values"`
}

// Project represents a Jira Project.
type Project struct {
	Expand          string                  `json:"expand,omitempty" structs:"expand,omitempty"`
	Self            string                  `json:"self,omitempty" structs:"self,omitempty"`
	ID              string                  `json:"id,omitempty" structs:"id,omitempty"`
	Key             string                  `json:"key,omitempty" structs:"key,omitempty"`
	Description     string                  `json:"description,omitempty" structs:"description,omitempty"`
	Lead            jira.User               `json:"lead,omitempty" structs:"lead,omitempty"`
	Components      []jira.ProjectComponent `json:"components,omitempty" structs:"components,omitempty"`
	IssueTypes      []jira.IssueType        `json:"issueTypes,omitempty" structs:"issueTypes,omitempty"`
	URL             string                  `json:"url,omitempty" structs:"url,omitempty"`
	Email           string                  `json:"email,omitempty" structs:"email,omitempty"`
	AssigneeType    string                  `json:"assigneeType,omitempty" structs:"assigneeType,omitempty"`
	Versions        []jira.Version          `json:"versions,omitempty" structs:"versions,omitempty"`
	Name            string                  `json:"name,omitempty" structs:"name,omitempty"`
	Roles           map[string]string       `json:"roles,omitempty" structs:"roles,omitempty"`
	AvatarUrls      jira.AvatarUrls         `json:"avatarUrls,omitempty" structs:"avatarUrls,omitempty"`
	ProjectCategory jira.ProjectCategory    `json:"projectCategory,omitempty" structs:"projectCategory,omitempty"`
	ProjectTypeKey  string                  `json:"projectTypeKey" structs:"projectTypeKey"`
}

type KeyPropertyValue struct {
	Key   string      `json:"key,omitempty" structs:"key,omitempty"`
	Value interface{} `json:"value,omitempty" structs:"value,omitempty"`
}

type ProjectKeys struct {
	Keys []ProjectKey `json:"keys,omitempty" structs:"keys,omitempty"`
}
type ProjectKey struct {
	Self string `json:"self,omitempty" structs:"self,omitempty"`
	Key  string `json:"key,omitempty" structs:"key,omitempty"`
}
