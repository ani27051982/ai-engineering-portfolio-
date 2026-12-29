-- A delete used to keep the entity's text and labels in its tombstone, and the
-- title and summary of its earlier versions. New deletes erase them; this does the
-- same for the tombstones that are already there. It takes row locks only (deleted
-- rows and old versions), so the service keeps running. A replica of the previous
-- version that deletes something after this ran leaves the text once more; reads hide
-- it, and running these two statements again after the update erases it.
UPDATE entities SET title = '', body = '', product = '', status = '', priority = '', channel = '', tags = '{}',
    category = '', sentiment = '', summary = '', enrichment = '{}', content_hash = '', embedder = ''
WHERE deleted;

UPDATE entity_versions v SET title = '', summary = ''
FROM (SELECT tenant_id, entity_id, max(version) AS version FROM entity_versions WHERE op = 'd' GROUP BY 1, 2) d
WHERE v.tenant_id = d.tenant_id AND v.entity_id = d.entity_id AND v.version < d.version
    AND (v.title <> '' OR v.summary <> '');
