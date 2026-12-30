-- Copyright 2026 The Agent Substrate Authors
--
-- Licensed under the Apache License, Version 2.0 (the "License");
-- you may not use this file except in compliance with the License.
-- You may obtain a copy of the License at
--
--     http://www.apache.org/licenses/LICENSE-2.0
--
-- Unless required by applicable law or agreed to in writing, software
-- distributed under the License is distributed on an "AS IS" BASIS,
-- WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
-- See the License for the specific language governing permissions and
-- limitations under the License.

-- +goose Up

CREATE TABLE egress_extensions (
    name     text PRIMARY KEY,
    uid      text NOT NULL,
    version  bigint NOT NULL,
    proto    bytea NOT NULL
);

CREATE TABLE atespace_egress_extension_policies (
    atespace  text PRIMARY KEY REFERENCES atespaces(name) ON DELETE CASCADE,
    uid       text NOT NULL,
    version   bigint NOT NULL,
    proto     bytea NOT NULL
);

-- Project each policy's references so PostgreSQL can prevent deletion of
-- a bound extension. Destinations stay in the policy proto.
CREATE TABLE egress_extension_bindings (
    atespace        text NOT NULL REFERENCES atespace_egress_extension_policies(atespace) ON DELETE CASCADE,
    extension_name  text NOT NULL REFERENCES egress_extensions(name) ON DELETE RESTRICT,
    PRIMARY KEY (atespace, extension_name)
);

CREATE INDEX egress_extension_bindings_extension_idx
    ON egress_extension_bindings (extension_name);
