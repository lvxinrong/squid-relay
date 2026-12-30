CREATE UNIQUE INDEX manager_project ON objects(json_extract(body,'$.project'))
    WHERE kind='workspace';
CREATE UNIQUE INDEX worker_seat ON objects(workspace_id,parent)
    WHERE kind='worker' AND json_extract(body,'$.status') <> 'unbound';
CREATE UNIQUE INDEX worker_session ON objects(
    json_extract(body,'$.binding.session.terminal_type'),
    json_extract(body,'$.binding.session.session_id'))
    WHERE kind='worker' AND (json_extract(body,'$.status') IN ('bound','closing')
        OR json_extract(body,'$.unresolved') = 1);
CREATE UNIQUE INDEX one_execution ON objects(workspace_id,json_extract(body,'$.board_id'))
    WHERE kind='dispatch' AND json_extract(body,'$.pending') = 1;
CREATE UNIQUE INDEX one_turn ON objects(workspace_id,json_extract(body,'$.binding_id'),
    json_extract(body,'$.turn_id')) WHERE kind='receipt';

CREATE TABLE attachments (
    workspace_id TEXT NOT NULL REFERENCES workspaces,
    version TEXT NOT NULL,
    relative_path TEXT NOT NULL,
    digest TEXT NOT NULL,
    PRIMARY KEY (workspace_id,version,relative_path)
);

CREATE TRIGGER separate_projects BEFORE INSERT ON objects
WHEN NEW.kind IN ('workspace','worker') AND EXISTS (
    SELECT 1 FROM objects
    WHERE json_extract(body,'$.project')=json_extract(NEW.body,'$.project')
      AND ((kind='workspace' AND NEW.kind='worker') OR
           (kind='worker' AND NEW.kind='workspace' AND
            (json_extract(body,'$.status') <> 'unbound' OR json_extract(body,'$.unresolved')=1)))
)
BEGIN SELECT RAISE(ABORT,'project already reserved'); END;
