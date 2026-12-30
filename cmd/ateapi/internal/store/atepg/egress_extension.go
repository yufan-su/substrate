// Copyright 2026 The Agent Substrate Authors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package atepg

import (
	"context"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"
	"go.ate.dev/substrate/api/ateapi/v1"
	"go.ate.dev/substrate/cmd/ateapi/internal/store"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// CreateEgressExtension registers a global egress extension.
func (p *Persistence) CreateEgressExtension(ctx context.Context, extension *ateapi.EgressExtension) (*ateapi.EgressExtension, error) {
	created := proto.CloneOf(extension)
	md := created.Metadata
	setCreateMetadata(md)
	data, err := proto.Marshal(created)
	if err != nil {
		return nil, fmt.Errorf("marshaling egress extension: %w", err)
	}
	_, err = p.pool.Exec(ctx, `
		INSERT INTO egress_extensions (name, uid, version, proto)
		VALUES ($1, $2, $3, $4)`, md.Name, md.Uid, md.Version, data)
	if isUniqueViolation(err) {
		return nil, store.ErrAlreadyExists
	}
	if err != nil {
		return nil, fmt.Errorf("inserting egress extension %q: %w", md.Name, err)
	}
	return created, nil
}

// GetEgressExtension looks up a registration by name.
func (p *Persistence) GetEgressExtension(ctx context.Context, name string) (*ateapi.EgressExtension, error) {
	return scanEgressExtension(p.pool.QueryRow(ctx, `
		SELECT name, uid, version, proto FROM egress_extensions WHERE name = $1`, name))
}

// ListEgressExtensions returns one page of registrations in name order.
func (p *Persistence) ListEgressExtensions(ctx context.Context, opts store.ListOptions) (store.ListResponse[*ateapi.EgressExtension], error) {
	var page store.ListResponse[*ateapi.EgressExtension]
	opts, err := store.NormalizeListOptions(opts)
	if err != nil {
		return page, err
	}
	token, err := decodePageToken(opts.PageToken, kindEgressExtension, "", 1)
	if err != nil {
		return page, err
	}
	var last *string
	if len(token.Last) > 0 {
		last = &token.Last[0]
	}
	rows, err := p.pool.Query(ctx, `
		SELECT name, uid, version, proto FROM egress_extensions
		WHERE $1::text IS NULL OR name > $1
		ORDER BY name LIMIT $2`, last, int64(opts.PageSize)+1)
	if err != nil {
		return page, fmt.Errorf("listing egress extensions: %w", err)
	}
	items, err := collectEgressExtensions(rows)
	if err != nil {
		return page, fmt.Errorf("listing egress extensions: %w", err)
	}
	if len(items) > int(opts.PageSize) {
		items = items[:opts.PageSize]
		page.NextPageToken = encodePageToken(kindEgressExtension, "", []string{items[len(items)-1].Metadata.Name})
	}
	page.Items = items
	return page, nil
}

// UpdateEgressExtension writes only if the registration still matches both guards.
func (p *Persistence) UpdateEgressExtension(ctx context.Context, name string, precondition store.Precondition, mutate func(*ateapi.EgressExtension) error) (*ateapi.EgressExtension, error) {
	if err := precondition.ValidateRequired(); err != nil {
		return nil, err
	}
	extension, err := p.GetEgressExtension(ctx, name)
	if err != nil {
		return nil, err
	}
	if err := precondition.Check(extension.Metadata); err != nil {
		return nil, err
	}
	md := proto.CloneOf(extension.Metadata)
	if err := mutate(extension); err != nil {
		return nil, err
	}
	extension.Metadata = setUpdateMetadata(md)
	data, err := proto.Marshal(extension)
	if err != nil {
		return nil, fmt.Errorf("marshaling updated egress extension: %w", err)
	}
	tag, err := p.pool.Exec(ctx, `
		UPDATE egress_extensions SET version = $1, proto = $2
		WHERE name = $3 AND uid = $4 AND version = $5`, md.Version, data, name, precondition.UID, precondition.Version)
	if err != nil {
		return nil, fmt.Errorf("updating egress extension %q: %w", name, err)
	}
	if tag.RowsAffected() == 0 {
		return nil, store.ErrVersionConflict
	}
	return extension, nil
}

// DeleteEgressExtension removes an unbound registration.
func (p *Persistence) DeleteEgressExtension(ctx context.Context, name string, precondition store.Precondition) (*ateapi.EgressExtension, error) {
	var deleted *ateapi.EgressExtension
	err := pgx.BeginFunc(ctx, p.pool, func(tx pgx.Tx) error {
		extension, err := scanEgressExtension(tx.QueryRow(ctx, `
			SELECT name, uid, version, proto FROM egress_extensions WHERE name = $1 FOR UPDATE`, name))
		if err != nil {
			return err
		}
		if err := precondition.Check(extension.Metadata); err != nil {
			return err
		}
		_, err = tx.Exec(ctx, `DELETE FROM egress_extensions WHERE name = $1`, name)
		if isForeignKeyViolation(err) {
			return fmt.Errorf("%w: egress extension %q is in use", store.ErrFailedPrecondition, name)
		}
		if err != nil {
			return fmt.Errorf("deleting egress extension %q: %w", name, err)
		}
		deleted = extension
		return nil
	})
	if err != nil {
		return nil, err
	}
	deleted.Metadata.DeleteTime = timestamppb.Now()
	return deleted, nil
}

func collectEgressExtensions(rows pgx.Rows) ([]*ateapi.EgressExtension, error) {
	return pgx.CollectRows(rows, func(row pgx.CollectableRow) (*ateapi.EgressExtension, error) {
		return scanEgressExtension(row)
	})
}

func scanEgressExtension(row pgx.Row) (*ateapi.EgressExtension, error) {
	var name, uid string
	var version int64
	var data []byte
	if err := row.Scan(&name, &uid, &version, &data); err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, store.ErrNotFound
		}
		return nil, fmt.Errorf("reading egress extension: %w", err)
	}
	extension := &ateapi.EgressExtension{}
	if err := unmarshalRow(data, extension, "egress extension", name); err != nil {
		return nil, err
	}
	if err := validateProtoMetadataMatchesColumns("egress extension", extension.Metadata, uid, version); err != nil {
		return nil, err
	}
	if extension.GetMetadata().GetName() != name {
		return nil, fmt.Errorf("egress extension %q has inconsistent metadata name %q", name, extension.GetMetadata().GetName())
	}
	return extension, nil
}
