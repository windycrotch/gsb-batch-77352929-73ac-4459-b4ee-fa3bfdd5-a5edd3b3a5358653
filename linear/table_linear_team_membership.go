package linear

import (
	"context"

	"github.com/turbot/steampipe-plugin-linear/gql"
	"github.com/turbot/steampipe-plugin-sdk/v6/grpc/proto"
	"github.com/turbot/steampipe-plugin-sdk/v6/plugin"
	"github.com/turbot/steampipe-plugin-sdk/v6/plugin/transform"
)

//// TABLE DEFINITION

func tableLinearTeamMembership(ctx context.Context) *plugin.Table {
	return &plugin.Table{
		Name:        "linear_team_membership",
		Description: "Linear Team Membership",
		List: &plugin.ListConfig{
			Hydrate:     listTeamMemberships,
			RetryConfig: resilientListRetryConfig,
		},
		Get: &plugin.GetConfig{
			KeyColumns: plugin.SingleColumn("id"),
			Hydrate:    getTeamMembership,
		},
		Columns: commonColumns([]*plugin.Column{
			{
				Name:        "id",
				Description: "The unique identifier of the entity.",
				Type:        proto.ColumnType_STRING,
			},
			{
				Name:        "archived_at",
				Description: "The time at which the entity was archived. Null if the entity has not been archived.",
				Type:        proto.ColumnType_TIMESTAMP,
			},
			{
				Name:        "created_at",
				Description: "The time at which the entity was created.",
				Type:        proto.ColumnType_TIMESTAMP,
			},
			{
				Name:        "owner",
				Description: "Whether the user is the owner of the team.",
				Type:        proto.ColumnType_BOOL,
			},
			{
				Name:        "sort_order",
				Description: "The order of the item in the user's team list.",
				Type:        proto.ColumnType_DOUBLE,
			},
			{
				Name:        "updated_at",
				Description: "The last time at which the entity was meaningfully updated, i.e., for all changes of syncable properties except those for which updates should not produce an update to updatedAt (see skipUpdatedAtKeys). This is the same as the creation time if the entity hasn't been updated after creation.",
				Type:        proto.ColumnType_TIMESTAMP,
			},
			{
				Name:        "team",
				Description: "The team that the membership is associated with.",
				Type:        proto.ColumnType_JSON,
			},
			// user is a keyword, so here transform function has been used
			{
				Name:        "membership_user",
				Description: "The user that the membership is associated with.",
				Type:        proto.ColumnType_JSON,
				Transform:   transform.FromField("User"),
			},

			// Steampipe standard columns
			{
				Name:        "title",
				Description: "The issue label's title.",
				Type:        proto.ColumnType_STRING,
				Transform:   transform.FromField("Id"),
			},
		}),
	}
}

// LIST FUNCTION

func listTeamMemberships(ctx context.Context, d *plugin.QueryData, _ *plugin.HydrateData) (interface{}, error) {
	conn, err := connect(ctx, d)
	if err != nil {
		plugin.Logger(ctx).Error("linear_team_membership.listTeamMemberships", "connection_error", err)
		return nil, err
	}

	// set page size
	pageSize := int(conn.pageSize)
	if d.QueryContext.Limit != nil {
		if int(*d.QueryContext.Limit) < pageSize {
			pageSize = int(*d.QueryContext.Limit)
		}
	}

	// Cursor and stop state are local to this query; the shared client only
	// provides the retry-aware HTTP stack.
	fetchPage := func(ctx context.Context, cursor string) (ConnectionPage[*gql.ListTeamMembershipItem], error) {
		listTeamMembershipResponse, err := gql.ListTeamMemberships(ctx, conn.client, pageSize, cursor, true)
		if err != nil {
			return ConnectionPage[*gql.ListTeamMembershipItem]{}, err
		}
		if listTeamMembershipResponse.TeamMemberships == nil || listTeamMembershipResponse.TeamMemberships.PageInfo == nil {
			return ConnectionPage[*gql.ListTeamMembershipItem]{}, errMissingPageInfo("linear_team_membership.listTeamMemberships")
		}
		page := ConnectionPage[*gql.ListTeamMembershipItem]{Nodes: listTeamMembershipResponse.TeamMemberships.Nodes}
		if listTeamMembershipResponse.TeamMemberships.PageInfo.HasNextPage != nil {
			page.HasNext = *listTeamMembershipResponse.TeamMemberships.PageInfo.HasNextPage
		}
		if listTeamMembershipResponse.TeamMemberships.PageInfo.EndCursor != nil {
			page.EndCursor = *listTeamMembershipResponse.TeamMemberships.PageInfo.EndCursor
		}
		return page, nil
	}

	result, err := PaginateConnection(ctx, PagerConfig{}, fetchPage, listEmitter[*gql.ListTeamMembershipItem](d))
	return finishList(ctx, "linear_team_membership.listTeamMemberships", result, err)
}

// HYDRATE FUNCTION

func getTeamMembership(ctx context.Context, d *plugin.QueryData, h *plugin.HydrateData) (interface{}, error) {
	id := d.EqualsQualString("id")

	// check if id is empty
	if id == "" {
		return nil, nil
	}

	conn, err := connect(ctx, d)
	if err != nil {
		plugin.Logger(ctx).Error("linear_team_membership.getTeamMembership", "connection_error", err)
		return nil, err
	}

	getTeamMembershipResponse, err := gql.GetTeamMembership(ctx, conn.client, &id)
	if err != nil {
		plugin.Logger(ctx).Error("linear_team_membership.getTeamMembership", "api_error", err)
		return nil, err
	}

	return getTeamMembershipResponse.TeamMembership, nil
}
