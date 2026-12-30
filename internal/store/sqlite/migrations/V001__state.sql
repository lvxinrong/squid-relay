CREATE TABLE workspaces (
    workspace_id TEXT PRIMARY KEY NOT NULL CHECK(workspace_id <> ''),
    generation INTEGER NOT NULL CHECK(generation > 0)
);

CREATE TABLE objects (
    workspace_id TEXT NOT NULL REFERENCES workspaces,
    kind TEXT NOT NULL CHECK(kind IN ('workspace','board','worker','task','round',
        'dispatch','material','receipt','review','event')),
    id TEXT NOT NULL CHECK(id <> ''),
    parent TEXT NOT NULL,
    body TEXT NOT NULL CHECK(json_type(body) = 'object'),
    PRIMARY KEY (workspace_id, kind, id)
);
CREATE INDEX children ON objects(workspace_id, kind, parent);

CREATE TRIGGER fixed_versions BEFORE UPDATE ON objects
WHEN OLD.kind IN ('workspace','material','receipt','review','event')
BEGIN SELECT RAISE(ABORT, 'immutable record'); END;

CREATE TABLE requests (
    workspace_id TEXT NOT NULL REFERENCES workspaces,
    caller TEXT NOT NULL,
    binding_id TEXT NOT NULL,
    request_id TEXT NOT NULL CHECK(request_id <> ''),
    method TEXT NOT NULL,
    digest TEXT NOT NULL,
    result TEXT NOT NULL CHECK(json_type(result) = 'object'),
    committed_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (workspace_id, caller, binding_id, request_id)
);
