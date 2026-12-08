package slack

import (
	"context"
	"errors"

	"github.com/slack-go/slack"
	"github.com/turbot/steampipe-plugin-sdk/v6/grpc/proto"
	"github.com/turbot/steampipe-plugin-sdk/v6/memoize"
	"github.com/turbot/steampipe-plugin-sdk/v6/plugin"
	"github.com/turbot/steampipe-plugin-sdk/v6/plugin/transform"
)

// Column definitions for the common columns
func commonColumns() []*plugin.Column {
	return []*plugin.Column{
		{
			Name:        "workspace_domain",
			Type:        proto.ColumnType_STRING,
			Hydrate:     getCommonColumns,
			Description: "The domain name for the workspace.",
			Transform:   transform.FromField("Domain"),
		},
	}
}

func slackCommonColumns(columns []*plugin.Column) []*plugin.Column {
	return append(columns, commonColumns()...)
}

// Struct to store the common column data
// Currently we are only using the domain info, but can add more as columns if
// required
type WorkspaceInfo struct {
	Name        string
	ID          string
	Domain      string
	EmailDomain string
}

// if the caching is required other than per connection, build a cache key for the call and use it in Memoize
// since getTeamInfo is a call, caching should be per connection
var getTeamInfoMemoized = plugin.HydrateFunc(getTeamInfoUncached).Memoize(memoize.WithCacheKeyFunction(getTeamCacheKey))

// Build a cache key for the call to getTeamInfo.
func getTeamCacheKey(ctx context.Context, d *plugin.QueryData, h *plugin.HydrateData) (interface{}, error) {
	key := "getTeamInfo"
	return key, nil
}

func getTeamInfo(ctx context.Context, d *plugin.QueryData, h *plugin.HydrateData) (any, error) {
	teamInfo, err := getTeamInfoMemoized(ctx, d, h)
	if err != nil {
		return nil, err
	}

	return teamInfo, nil
}

func getCommonColumns(ctx context.Context, d *plugin.QueryData, h *plugin.HydrateData) (interface{}, error) {
	var workspaceInfo *WorkspaceInfo
	workspaceData, err := getTeamInfo(ctx, d, h)
	if err != nil {
		return nil, err
	}

	workspace := workspaceData.(*slack.TeamInfo)
	workspaceInfo = &WorkspaceInfo{
		Name:        workspace.Name,
		ID:          workspace.ID,
		Domain:      workspace.Domain,
		EmailDomain: workspace.EmailDomain,
	}

	return workspaceInfo, nil
}

func getWorkspaceDomain(ctx context.Context, d *plugin.QueryData, h *plugin.HydrateData) (interface{}, error) {
	workspaceData, err := getTeamInfo(ctx, d, h)
	if err != nil {
		return nil, err
	}

	workspace := workspaceData.(*slack.TeamInfo)

	return workspace.Name, nil
}

func getTeamInfoUncached(ctx context.Context, d *plugin.QueryData, _ *plugin.HydrateData) (interface{}, error) {
	// have we already created and cached the data?
	cacheKey := "getTeamInfo"
	if cachedData, ok := d.ConnectionCache.Get(ctx, cacheKey); ok {
		return cachedData.(*slack.TeamInfo), nil
	}

	api, err := connect(ctx, d)
	if err != nil {
		loggerFromContext(ctx).Error("getTeamInfo", "connection_error", err)
		return nil, err
	}

	var data *slack.TeamInfo
	// Retry on rate limiting instead of failing the query. If the context is
	// cancelled while backing off, stop without touching the cache.
	err = callWithRetry(ctx, "getTeamInfo", func(callCtx context.Context) error {
		var apiErr error
		data, apiErr = api.GetTeamInfoContext(callCtx)
		return apiErr
	})
	if err != nil {
		// Make sure no partial entry can ever be observed by later queries.
		d.ConnectionCache.Delete(ctx, cacheKey)
		loggerFromContext(ctx).Error("getTeamInfo", "api_error", err)
		return nil, err
	}

	// Only a fully fetched, non-nil result is ever written, so the connection
	// cache either holds complete workspace information or nothing at all.
	if data == nil {
		return nil, errors.New("getTeamInfo returned no workspace information")
	}
	_ = d.ConnectionCache.Set(ctx, cacheKey, data)

	return data, nil
}
