SELECT method,digest,result FROM requests
WHERE workspace_id=? AND caller=? AND binding_id=? AND request_id=?
