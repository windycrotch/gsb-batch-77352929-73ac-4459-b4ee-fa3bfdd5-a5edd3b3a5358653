package linode

import (
	"context"

	"github.com/linode/linodego"
	"github.com/turbot/steampipe-plugin-sdk/v6/grpc/proto"
	"github.com/turbot/steampipe-plugin-sdk/v6/plugin"
)

func tableLinodeTag(ctx context.Context) *plugin.Table {
	return &plugin.Table{
		Name:        "linode_tag",
		Description: "Tags in the Linode account.",
		List: &plugin.ListConfig{
			Hydrate: listTag,
		},
		Columns: commonColumns([]*plugin.Column{
			// Top columns
			{Name: "label", Type: proto.ColumnType_STRING, Description: "A Label used for organization of objects on your Account."},
		}),
	}
}

func listTag(ctx context.Context, d *plugin.QueryData, _ *plugin.HydrateData) (interface{}, error) {
	conn, err := connect(ctx, d)
	if err != nil {
		plugin.Logger(ctx).Error("linode_tag.listTag", "connection_error", err)
		return nil, err
	}
	err = streamListPages(ctx, d, conn, listPageRequest{
		Path: "tags",
	}, func(i linodego.Tag) {
		d.StreamListItem(ctx, i)
	})
	if err != nil {
		plugin.Logger(ctx).Error("linode_tag.listTag", "query_error", err)
		return nil, err
	}
	return nil, nil
}
