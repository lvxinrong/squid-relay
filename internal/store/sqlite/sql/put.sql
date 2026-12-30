INSERT INTO objects(workspace_id,kind,id,parent,body) VALUES(?,?,?,?,?)
ON CONFLICT(workspace_id,kind,id) DO UPDATE SET body=excluded.body,parent=excluded.parent
