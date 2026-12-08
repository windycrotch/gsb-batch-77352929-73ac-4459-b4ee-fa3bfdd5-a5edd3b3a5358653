package slack

import (
	"context"

	"github.com/slack-go/slack"

	"github.com/turbot/steampipe-plugin-sdk/v6/grpc/proto"
	"github.com/turbot/steampipe-plugin-sdk/v6/plugin"
	"github.com/turbot/steampipe-plugin-sdk/v6/plugin/transform"
)

func tableSlackConversationMember() *plugin.Table {
	return &plugin.Table{
		Name:        "slack_conversation_member",
		Description: "Retrieve members of a conversation.",
		List: &plugin.ListConfig{
			KeyColumns: plugin.SingleColumn("conversation_id"),
			Hydrate:    listConversationMembers,
		},
		Columns: slackCommonColumns([]*plugin.Column{
			{Name: "conversation_id", Type: proto.ColumnType_STRING, Transform: transform.FromQual("conversation_id"), Description: "ID of the conversation to retrieve members for."},
			{Name: "member_id", Type: proto.ColumnType_STRING, Transform: transform.FromValue(), Description: "Unique identifier for the user."},
		}),
	}
}

func listConversationMembers(ctx context.Context, d *plugin.QueryData, _ *plugin.HydrateData) (interface{}, error) {
	api, err := connect(ctx, d)
	if err != nil {
		loggerFromContext(ctx).Error("slack_conversation_member.listConversationMembers", "connection_error", err)
		return nil, err
	}
	conversationID := d.EqualsQuals["conversation_id"].GetStringValue()
	return nil, listConversationMembersPages(ctx, api, conversationID, d.QueryContext.Limit, d, d.StreamListItem)
}

// listConversationMembersPages contains the pagination logic, decoupled from
// the SDK's QueryData so it can be exercised directly against a mock server.
func listConversationMembersPages(ctx context.Context, api *slack.Client, conversationID string, queryLimit *int64, streamer rowStreamer, streamItem streamFunc) error {
	itemsPerPage := int64(100)
	// Reduce the basic request limit down if the user has only requested a small number of rows
	if queryLimit != nil && *queryLimit < itemsPerPage {
		itemsPerPage = int64(*queryLimit)
	}

	opts := &slack.GetUsersInConversationParameters{ChannelID: conversationID, Cursor: "", Limit: int(itemsPerPage)}

	err := paginate(ctx, "slack_conversation_member.listConversationMembers", streamer, streamItem, func(callCtx context.Context) ([]string, bool, error) {
		members, cursor, fetchErr := api.GetUsersInConversationContext(callCtx, opts)
		if fetchErr != nil {
			return nil, false, fetchErr
		}
		// Advance the cursor only after a successful page so that a retried
		// rate-limited request repeats the exact same page.
		opts.Cursor = cursor
		return members, cursor != "", nil
	})
	if err != nil {
		loggerFromContext(ctx).Error("slack_conversation_member.listConversationMembers", "query_error", err)
		return err
	}

	return nil
}
