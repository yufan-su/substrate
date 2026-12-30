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

// CreateAtespaceEgressExtensionPolicy adds the singleton to an existing atespace.
func (p *Persistence) CreateAtespaceEgressExtensionPolicy(ctx context.Context, atespace string, policy *ateapi.EgressExtensionPolicy, validate store.ValidateEgressExtensionBindings) (*ateapi.EgressExtensionPolicy, error) {
	created := proto.CloneOf(policy)
	md := created.Metadata
	setCreateMetadata(md)
	data, err := proto.Marshal(created)
	if err != nil {
		return nil, fmt.Errorf("marshaling egress extension policy: %w", err)
	}
	err = pgx.BeginFunc(ctx, p.pool, func(tx pgx.Tx) error {
		_, err := tx.Exec(ctx, `
			INSERT INTO atespace_egress_extension_policies (atespace, uid, version, proto)
			VALUES ($1, $2, $3, $4)`, atespace, md.Uid, md.Version, data)
		if isUniqueViolation(err) {
			return store.ErrAlreadyExists
		}
		if isForeignKeyViolation(err) {
			return fmt.Errorf("%w: atespace %q does not exist", store.ErrFailedPrecondition, atespace)
		}
		if err != nil {
			return fmt.Errorf("inserting egress extension policy for %q: %w", atespace, err)
		}
		return syncEgressExtensionBindings(ctx, tx, atespace, created, validate)
	})
	if err != nil {
		return nil, err
	}
	return created, nil
}

// GetAtespaceEgressExtensionPolicy reads the atespace's singleton policy.
func (p *Persistence) GetAtespaceEgressExtensionPolicy(ctx context.Context, atespace string) (*ateapi.EgressExtensionPolicy, error) {
	return scanEgressExtensionPolicy(p.pool.QueryRow(ctx, `
		SELECT uid, version, proto FROM atespace_egress_extension_policies WHERE atespace = $1`, atespace))
}

// UpdateAtespaceEgressExtensionPolicy replaces the policy and its bindings atomically.
func (p *Persistence) UpdateAtespaceEgressExtensionPolicy(ctx context.Context, atespace string, precondition store.Precondition, mutate func(*ateapi.EgressExtensionPolicy) error, validate store.ValidateEgressExtensionBindings) (*ateapi.EgressExtensionPolicy, error) {
	if err := precondition.ValidateRequired(); err != nil {
		return nil, err
	}
	policy, err := p.GetAtespaceEgressExtensionPolicy(ctx, atespace)
	if err != nil {
		return nil, err
	}
	if err := precondition.Check(policy.Metadata); err != nil {
		return nil, err
	}
	md := proto.CloneOf(policy.Metadata)
	if err := mutate(policy); err != nil {
		return nil, err
	}
	policy.Metadata = setUpdateMetadata(md)
	data, err := proto.Marshal(policy)
	if err != nil {
		return nil, fmt.Errorf("marshaling updated egress extension policy: %w", err)
	}
	err = pgx.BeginFunc(ctx, p.pool, func(tx pgx.Tx) error {
		tag, err := tx.Exec(ctx, `
			UPDATE atespace_egress_extension_policies SET version = $1, proto = $2
			WHERE atespace = $3 AND uid = $4 AND version = $5`, md.Version, data, atespace, precondition.UID, precondition.Version)
		if err != nil {
			return fmt.Errorf("updating egress extension policy for %q: %w", atespace, err)
		}
		if tag.RowsAffected() == 0 {
			return store.ErrVersionConflict
		}
		return syncEgressExtensionBindings(ctx, tx, atespace, policy, validate)
	})
	if err != nil {
		return nil, err
	}
	return policy, nil
}

// DeleteAtespaceEgressExtensionPolicy deletes the policy and cascades to its bindings.
func (p *Persistence) DeleteAtespaceEgressExtensionPolicy(ctx context.Context, atespace string, precondition store.Precondition) (*ateapi.EgressExtensionPolicy, error) {
	var deleted *ateapi.EgressExtensionPolicy
	err := pgx.BeginFunc(ctx, p.pool, func(tx pgx.Tx) error {
		policy, err := scanEgressExtensionPolicy(tx.QueryRow(ctx, `
			SELECT uid, version, proto FROM atespace_egress_extension_policies WHERE atespace = $1 FOR UPDATE`, atespace))
		if err != nil {
			return err
		}
		if err := precondition.Check(policy.Metadata); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `DELETE FROM atespace_egress_extension_policies WHERE atespace = $1`, atespace); err != nil {
			return fmt.Errorf("deleting egress extension policy for %q: %w", atespace, err)
		}
		deleted = policy
		return nil
	})
	if err != nil {
		return nil, err
	}
	deleted.Metadata.DeleteTime = timestamppb.Now()
	return deleted, nil
}

func scanEgressExtensionPolicy(row pgx.Row) (*ateapi.EgressExtensionPolicy, error) {
	var uid string
	var version int64
	var data []byte
	if err := row.Scan(&uid, &version, &data); err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, store.ErrNotFound
		}
		return nil, fmt.Errorf("reading egress extension policy: %w", err)
	}
	policy := &ateapi.EgressExtensionPolicy{}
	if err := unmarshalStored(data, policy); err != nil {
		return nil, fmt.Errorf("unmarshaling egress extension policy: %w", err)
	}
	if err := validateProtoMetadataMatchesColumns("egress extension policy", policy.Metadata, uid, version); err != nil {
		return nil, err
	}
	return policy, nil
}

// The caller holds the policy row. Lock registrations before touching bindings,
// in the same order as a registration delete. The locks keep the registrations
// used for validation stable until the binding foreign keys take effect.
func syncEgressExtensionBindings(ctx context.Context, tx pgx.Tx, atespace string, policy *ateapi.EgressExtensionPolicy, validate store.ValidateEgressExtensionBindings) error {
	names := make([]string, len(policy.Bindings))
	for i, binding := range policy.Bindings {
		names[i] = binding.Extension.Name
	}
	rows, err := tx.Query(ctx, `
		SELECT name, uid, version, proto FROM egress_extensions
		WHERE name = ANY($1::text[]) ORDER BY name FOR SHARE`, names)
	if err != nil {
		return fmt.Errorf("resolving egress extensions for %q: %w", atespace, err)
	}
	extensions, err := collectEgressExtensions(rows)
	if err != nil {
		return fmt.Errorf("resolving egress extensions for %q: %w", atespace, err)
	}
	byName := make(map[string]*ateapi.EgressExtension, len(extensions))
	for _, extension := range extensions {
		byName[extension.Metadata.Name] = extension
	}
	for _, name := range names {
		if byName[name] == nil {
			return fmt.Errorf("%w: egress extension %q does not exist", store.ErrFailedPrecondition, name)
		}
	}
	if err := validate(policy, byName); err != nil {
		return err
	}

	batch := &pgx.Batch{}
	batch.Queue(`DELETE FROM egress_extension_bindings WHERE atespace = $1`, atespace)
	batch.Queue(`
		INSERT INTO egress_extension_bindings (atespace, extension_name)
		SELECT $1::text, unnest($2::text[])`, atespace, names)
	if err := tx.SendBatch(ctx, batch).Close(); err != nil {
		return fmt.Errorf("writing egress extension bindings for %q: %w", atespace, err)
	}
	return nil
}
