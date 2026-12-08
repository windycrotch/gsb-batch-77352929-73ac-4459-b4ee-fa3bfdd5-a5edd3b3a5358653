package hypothesis

import (
	"context"

	"github.com/turbot/steampipe-plugin-sdk/v6/grpc/proto"
	"github.com/turbot/steampipe-plugin-sdk/v6/plugin"
	"github.com/turbot/steampipe-plugin-sdk/v6/plugin/transform"
)

func tableHypothesisProfile(ctx context.Context) *plugin.Table {
	return &plugin.Table{
		Name:        "hypothesis_profile",
		Description: "Profile for logged-in Hypothesis user",
		List: &plugin.ListConfig{
			Hydrate: listProfile,
		},
		Columns: []*plugin.Column{
			{Name: "username", Type: proto.ColumnType_STRING, Transform: transform.FromField("Userid").Transform(userIdToUsername), Description: "The user whose profile to get."},
			{Name: "display_name", Type: proto.ColumnType_STRING, Transform: transform.FromField("UserInfo").Transform(userInfoToDisplayName), Description: "The user's display name (if any)."},
			{Name: "authority", Type: proto.ColumnType_STRING, Description: "Authority of the user's account."},
			{Name: "groups", Type: proto.ColumnType_JSON, Description: "The user's groups."},
		},
	}
}

func listProfile(ctx context.Context, d *plugin.QueryData, h *plugin.HydrateData) (interface{}, error) {
	client := newClientFromConfig(GetConfig(d.Connection))

	profile, err := client.profile(ctx)
	if err != nil {
		// Never panic: surface a classified error for this query and keep
		// the plugin process alive for subsequent queries.
		plugin.Logger(ctx).Error("hypothesis.listProfile", "error", err)
		return nil, err
	}

	d.StreamListItem(ctx, *profile)

	return nil, nil
}
