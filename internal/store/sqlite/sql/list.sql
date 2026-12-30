SELECT json_group_array(json(body) ORDER BY rowid) FROM objects
WHERE workspace_id=? AND kind=? AND (?='' OR parent=?)
