package slack

import (
	"context"

	"github.com/slack-go/slack"

	"github.com/turbot/steampipe-plugin-sdk/v6/grpc/proto"
	"github.com/turbot/steampipe-plugin-sdk/v6/plugin"
	"github.com/turbot/steampipe-plugin-sdk/v6/plugin/transform"
)

func tableSlackSearch() *plugin.Table {
	return &plugin.Table{
		Name:        "slack_search",
		Description: "Search slack for anything using a query.",
		List: &plugin.ListConfig{
			Hydrate:    listSearches,
			KeyColumns: plugin.SingleColumn("query"),
		},
		Columns: slackCommonColumns([]*plugin.Column{
			// Top columns
			{Name: "query", Type: proto.ColumnType_STRING, Hydrate: queryString, Transform: transform.FromValue(), Description: "The search query."},
			{Name: "type", Type: proto.ColumnType_STRING, Description: "Type of the artifact matching the search."},
			{Name: "channel", Type: proto.ColumnType_JSON, Description: "Channel or conversation where the search result was found."},
			{Name: "permalink", Type: proto.ColumnType_STRING, Description: "URL for the search result."},
			{Name: "user_name", Type: proto.ColumnType_STRING, Transform: transform.FromField("Username"), Description: "Name of the user responsible for the matching text."},
			{Name: "text", Type: proto.ColumnType_STRING, Description: "Search result text, including query."},
			// Other columns
			{Name: "blocks", Type: proto.ColumnType_JSON, Description: "Block sections in the matching artifact."},
			{Name: "timestamp", Type: proto.ColumnType_TIMESTAMP, Transform: transform.FromField("Timestamp").Transform(stringFloatToTime), Description: "Timestamp of the matching artifact."},
			{Name: "user_id", Type: proto.ColumnType_STRING, Transform: transform.FromField("User"), Description: "ID of the user responsible for the matching text."},
			{Name: "attachments", Type: proto.ColumnType_JSON, Description: "Attachments matching the query."},
		}),
	}
}

func listSearches(ctx context.Context, d *plugin.QueryData, _ *plugin.HydrateData) (interface{}, error) {
	api, err := connect(ctx, d)
	if err != nil {
		loggerFromContext(ctx).Error("slack_search.listSearches", "connection_error", err)
		return nil, err
	}
	quals := d.EqualsQuals
	q := quals["query"].GetStringValue()
	return nil, listSearchPages(ctx, api, q, d.QueryContext.Limit, d, d.StreamListItem)
}

// listSearchPages contains the pagination logic, decoupled from the SDK's
// QueryData so it can be exercised directly against a mock server.
func listSearchPages(ctx context.Context, api *slack.Client, q string, queryLimit *int64, streamer rowStreamer, streamItem streamFunc) error {
	params := slack.NewSearchParameters()
	params.Count = 1000

	// Reduce the basic request limit down if the user has only requested a small number of rows
	if queryLimit != nil && *queryLimit < int64(params.Count) {
		params.Count = int(*queryLimit)
	}

	err := paginate(ctx, "slack_search.listSearches", streamer, streamItem, func(callCtx context.Context) ([]slack.SearchMessage, bool, error) {
		msgs, _, fetchErr := api.SearchContext(callCtx, q, params)
		if fetchErr != nil {
			return nil, false, fetchErr
		}

		// Advance to the next page only after the current page was fetched
		// successfully, so retries repeat the same page.
		hasMore := msgs.Pages > 0 && msgs.Pages != params.Page
		if hasMore {
			params.Page = params.Page + 1
		}
		return msgs.Matches, hasMore, nil
	})
	if err != nil {
		loggerFromContext(ctx).Error("slack_search.listSearches", "query_error", err)
		return err
	}

	return nil
}

func queryString(ctx context.Context, d *plugin.QueryData, _ *plugin.HydrateData) (interface{}, error) {
	quals := d.EqualsQuals
	q := quals["query"].GetStringValue()
	return q, nil
}
